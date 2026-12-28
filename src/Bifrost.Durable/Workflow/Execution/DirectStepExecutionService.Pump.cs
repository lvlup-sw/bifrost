// =============================================================================
// <copyright file="DirectStepExecutionService.Pump.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Threading.Channels;

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal sealed partial class DirectStepExecutionService
{
    /// <summary>
    /// Owns admission and drain for one pool. A drain stops new claims and handoffs while active visits
    /// keep the host token. Retry wakes end after the last visit has had a chance to schedule one.
    /// </summary>
    [ResourcePrimitive]
    [MustScopeResource]
    internal sealed class PoolPump(
        DirectStepExecutionService owner,
        string pool,
        int maxInFlight,
        TimeSpan leaseDuration,
        TimeSpan pollInterval,
        TimeSpan executionTimeout,
        IStepExecutor stepExecutor,
        NpgsqlDataSource dataSource,
        IPoolWakeNotifier wakeNotifier,
        DirectStepExecutionHub? directHub,
        IServiceProvider services,
        EmbeddedWorkflowKernelService? kernelService,
        TimeProvider clock,
        ILogger<DirectStepExecutionService> logger,
        CancellationToken activeToken) : IAsyncDisposable, IHandoffTarget
    {
        private readonly TrackedLoopOwner handoffs = new();
        private readonly TrackedLoopOwner visits = new();
        private readonly TrackedLoopOwner scheduledWakes = new();
        private readonly DurableDispatcher dispatcher = services.GetRequiredService<DurableDispatcher>();
        private readonly DurableOutcomeWriter writer = services.GetRequiredService<DurableOutcomeWriter>();
        private readonly DirectPoolSlotTracker slots = directHub?.GetOrCreateSlotTracker(pool, maxInFlight) ?? new(maxInFlight);
        private readonly int refillFloor = Math.Clamp(maxInFlight / 4, 1, 32);
        private readonly long reclaimTicks = Math.Clamp(leaseDuration.Ticks / Math.Max(1L, pollInterval.Ticks * 2), 16L, 100L);
        private readonly TimeSpan kernelSweepInterval = TimeSpan.FromSeconds(Math.Clamp(leaseDuration.TotalSeconds * 0.25, 0.05, 2.0));
        private long? lastKernelSweep;
        private long idleSweeps;
        private long attempts;
        private long lastIdleEpoch = -1;
        private int completedSinceProbe;

        internal async Task RunAsync(CancellationToken stoppingToken)
        {
            if (directHub is not null)
            {
                var reader = directHub.RegisterPool(pool, leaseDuration);
                _ = this.handoffs.StartLoop((pump: this, reader),
                    static (args, token) => args.pump.RunHandoffsAsync(args.reader, token), stoppingToken);
            }

            try
            {
                await this.PollAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
            }
        }

        public async ValueTask DisposeAsync()
        {
            await using var drainWakes = this.scheduledWakes;
            await using var drainVisits = this.visits;
            await using var stopHandoffs = this.handoffs;
            directHub?.UnregisterPool(pool);
        }

        internal void CompleteVisit()
        {
            this.slots.Release(1);
            Interlocked.Exchange(ref this.completedSinceProbe, 1);
        }

        internal void ScheduleRetryWake(TimeSpan delay) =>
            _ = this.scheduledWakes.StartLoop((pump: this, delay),
                static (args, token) => args.pump.PulseAfterAsync(args.delay, token), activeToken);

        private async Task PulseAfterAsync(TimeSpan delay, CancellationToken token)
        {
            try
            {
                await Task.Delay(delay, clock, token);
                wakeNotifier.PulseLocal(pool);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
            }
        }

        private async Task RunHandoffsAsync(ChannelReader<ClaimedStepVisit> reader, CancellationToken token)
        {
            await using var handoff = new HandoffReader(owner, this, reader, this.slots, dataSource, leaseDuration, pollInterval, clock, logger, token);
            await handoff.RunAsync();
        }

        public void Spawn(ClaimedStepVisit item, SlotReservation reservation)
        {
            reservation.Transfer();
            this.visits.TrackPending(owner.ExecuteAndCompleteVisitAsync(
                pool, item, leaseDuration, executionTimeout, stepExecutor, this.writer, dataSource, wakeNotifier, activeToken, this));
        }

        private async Task PollAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                var room = await this.AvailableSlotsAsync(token);
                if (room == 0)
                {
                    continue;
                }

                var epoch = wakeNotifier.ReadEpoch(pool);
                if (this.CanWaitForWake(epoch))
                {
                    if (await this.StillIdleAsync(epoch, token))
                    {
                        continue;
                    }

                    epoch = wakeNotifier.ReadEpoch(pool);
                }

                await this.ProbeAsync(room, epoch, token);
            }
        }

        private async ValueTask<int> AvailableSlotsAsync(CancellationToken token)
        {
            int room = this.slots.AvailableSlots;
            if (room == 0)
            {
                await this.slots.WaitForReleaseAsync(pollInterval, token);
                Interlocked.Exchange(ref this.completedSinceProbe, 0);
                return 0;
            }

            if (this.slots.InFlight == 0 || room >= this.refillFloor)
            {
                return room;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(1), token);
            Interlocked.Exchange(ref this.completedSinceProbe, 0);
            return this.slots.AvailableSlots;
        }

        private bool CanWaitForWake(long epoch) =>
            kernelService is not null && this.idleSweeps > 0 && epoch == this.lastIdleEpoch &&
            wakeNotifier is not PostgresWakeNotifier { IsListening: false };

        private async ValueTask<bool> StillIdleAsync(long epoch, CancellationToken token)
        {
            if (await this.WaitForWakeAsync(epoch, token))
            {
                return false;
            }

            await this.SweepIdleKernelAsync(token);
            if (this.idleSweeps % this.reclaimTicks == 0 && await this.ReclaimIdleVisitAsync(token))
            {
                this.idleSweeps = 0;
                return true;
            }

            this.idleSweeps++;
            return true;
        }

        private async ValueTask<bool> WaitForWakeAsync(long epoch, CancellationToken token)
        {
            var woken = await wakeNotifier.WaitForWakeAsync(pool, epoch, pollInterval, token);
            Interlocked.Exchange(ref this.completedSinceProbe, 0);
            if (woken && kernelService is not null)
            {
                await kernelService.SweepPoolAsync(pool, reclaimExpired: false, token, checkTimedHorizon: true);
            }

            return woken;
        }

        private async ValueTask SweepIdleKernelAsync(CancellationToken token)
        {
            if (kernelService is null)
            {
                return;
            }

            var now = System.Diagnostics.Stopwatch.GetTimestamp();
            if (this.lastKernelSweep is { } last && System.Diagnostics.Stopwatch.GetElapsedTime(last, now) < this.kernelSweepInterval)
            {
                return;
            }

            this.lastKernelSweep = now;
            await kernelService.SweepPoolAsync(pool, reclaimExpired: true, token);
        }

        private async ValueTask<bool> ReclaimIdleVisitAsync(CancellationToken token)
        {
            using var reserved = this.slots.Reserve(1);
            if (reserved.IsEmpty)
            {
                return false;
            }

            ClaimedStepVisit? reclaimed;
            try
            {
                reclaimed = await owner.TryReclaimExpiredVisitAsync(pool, dataSource, services, leaseDuration, token);
            }
            catch (Exception error) when (!token.IsCancellationRequested)
            {
                LogPoolPumpFailure(logger, pool, error);
                return false;
            }

            if (reclaimed is null)
            {
                return false;
            }

            this.Spawn(reclaimed, reserved);
            return true;
        }

        internal async ValueTask ProbeAsync(int room, long epoch, CancellationToken token)
        {
            int wanted = directHub is not null && this.idleSweeps > 0 ? (room + 1) / 2 : room;
            if (!await this.FoundEmptyQueueAsync(Math.Min(wanted, 128), token))
            {
                return;
            }

            this.lastIdleEpoch = epoch;
            await this.SweepIdleKernelAsync(token);
            this.idleSweeps++;
            if (this.slots.InFlight > 0 && Interlocked.Exchange(ref this.completedSinceProbe, 0) != 0)
            {
                return;
            }

            await this.WaitForWakeAsync(epoch, token);
        }

        private async ValueTask<bool> FoundEmptyQueueAsync(int wanted, CancellationToken token)
        {
            int? started = await this.ClaimAndSpawnAsync(wanted, token);
            if (started is not > 0)
            {
                return started == 0;
            }

            this.idleSweeps = 0;
            if (kernelService is not null && this.attempts % ReclaimShareUnderLoad == 0)
            {
                await kernelService.SweepPoolAsync(pool, reclaimExpired: true, token);
            }

            return false;
        }

        /// <summary>
        /// Starts the claimed visits and gives back the places that the claim did not use. The kernel sweep shares these
        /// places, so it must run after this method and not inside the reservation.
        /// </summary>
        /// <returns>The number of started visits, or null when no place was free or the claim failed.</returns>
        private async ValueTask<int?> ClaimAndSpawnAsync(int wanted, CancellationToken token)
        {
            using var reserved = this.slots.Reserve(wanted);
            if (reserved.IsEmpty)
            {
                return null;
            }

            IReadOnlyList<ClaimedStepVisit> claimed;
            try
            {
                claimed = await owner.ClaimVisitsAsync(pool, dataSource, this.dispatcher, services, leaseDuration,
                    reserved.Count, this.idleSweeps, ++this.attempts, token);
            }
            catch (Exception error) when (!token.IsCancellationRequested)
            {
                LogPoolPumpFailure(logger, pool, error);
                await Task.Delay(pollInterval, token);
                return null;
            }

            foreach (var item in claimed)
            {
                this.Spawn(item, reserved);
            }

            return claimed.Count;
        }
    }

    [ResourcePrimitive]
    [MustScopeResource]
    private readonly struct VisitSlot(PoolPump pump) : IDisposable
    {
        public void Dispose() => pump.CompleteVisit();
    }
}
