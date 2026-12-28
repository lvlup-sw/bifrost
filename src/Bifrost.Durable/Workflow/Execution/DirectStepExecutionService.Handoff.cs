// =============================================================================
// <copyright file="DirectStepExecutionService.Handoff.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Threading.Channels;

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal sealed partial class DirectStepExecutionService
{
    /// <summary>Starts an admitted visit and takes responsibility for returning its slot on completion.</summary>
    internal interface IHandoffTarget
    {
        void Spawn(ClaimedStepVisit item, SlotReservation reservation);
    }

    /// <summary>
    /// Registers queued handoffs with the batched renewal loop even when no slot is free. A waiting lease
    /// stays registered until the executing visit replaces it or the reader gives it back during shutdown.
    /// </summary>
    [ResourcePrimitive]
    [MustScopeResource]
    internal sealed class HandoffReader(
        DirectStepExecutionService owner,
        IHandoffTarget pump,
        ChannelReader<ClaimedStepVisit> reader,
        DirectPoolSlotTracker slots,
        NpgsqlDataSource dataSource,
        TimeSpan leaseDuration,
        TimeSpan pollInterval,
        TimeProvider clock,
        ILogger<DirectStepExecutionService> logger,
        CancellationToken stoppingToken) : IAsyncDisposable
    {
        private const int HandoffsPerTurn = 128;
        private readonly Queue<(ClaimedStepVisit Item, ActiveLease Lease)> waiting = new();

        internal async Task RunAsync()
        {
            using var changes = new AsyncMonotonicWakeSignal();
            using var subscription = new DirectPoolSlotTracker.HandoffSubscription(slots, changes);
            try
            {
                await this.ReadAsync(changes, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
            }
        }

        public async ValueTask DisposeAsync()
        {
            while (this.waiting.TryDequeue(out var current))
            {
                using var lease = current.Lease;
                await this.ExpireAsync(current.Item);
            }

            while (reader.TryRead(out var item))
            {
                await this.ExpireAsync(item);
            }
        }

        private async ValueTask ExpireAsync(ClaimedStepVisit item)
        {
            try
            {
                await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [item.AllocatorClaim], CancellationToken.None);
            }
            catch (Exception error)
            {
                LogShutdownLeaseExpiryFailure(logger, item.Claim.WorkId, error);
            }
        }

        private async Task ReadAsync(AsyncMonotonicWakeSignal changes, CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                long observed = changes.Observe();
                bool checkBacklog = this.ReadAvailable(token);
                this.StartWaiting(token);
                if (checkBacklog)
                {
                    continue;
                }

                if (this.waiting.Count > 0)
                {
                    await changes.WaitForNextBoundedAsync(observed, pollInterval, token, clock);
                    continue;
                }

                if (!await reader.WaitToReadAsync(token))
                {
                    break;
                }
            }
        }

        /// <summary>Give waiting visits a chance at every released slot even if producers continuously refill the channel.</summary>
        private bool ReadAvailable(CancellationToken token)
        {
            int read = 0;
            while (read < HandoffsPerTurn && !token.IsCancellationRequested && reader.TryRead(out var incoming))
            {
                read++;
                using var reserved = this.waiting.Count == 0 ? slots.Reserve(1) : default;
                if (!reserved.IsEmpty)
                {
                    pump.Spawn(incoming, reserved);
                    continue;
                }

                var expiry = incoming.LeaseExpiresAt ?? clock.GetUtcNow() + leaseDuration;
                using var setup = ResourceAcquisition.Own(new ActiveLease(owner, incoming.AllocatorClaim, token, expiry.UtcTicks));
                this.waiting.Enqueue((incoming, setup.Value));
                setup.TransferTo(this.waiting);
            }

            return read == HandoffsPerTurn;
        }

        private void StartWaiting(CancellationToken token)
        {
            while (this.waiting.TryPeek(out var head))
            {
                token.ThrowIfCancellationRequested();
                if (head.Lease.IsCancellationRequested)
                {
                    this.waiting.Dequeue();
                    head.Lease.Dispose();
                    continue;
                }

                using var reserved = slots.Reserve(1);
                if (reserved.IsEmpty)
                {
                    break;
                }

                token.ThrowIfCancellationRequested();
                this.waiting.Dequeue();
                using var waitingLease = head.Lease;
                if (waitingLease.IsCancellationRequested)
                {
                    continue;
                }

                var expiry = new DateTimeOffset(waitingLease.ConfirmedExpiresUtcTicks, TimeSpan.Zero);
                var item = head.Item.LeaseExpiresAt == expiry ? head.Item : head.Item with { LeaseExpiresAt = expiry };
                pump.Spawn(item, reserved);
            }
        }
    }
}
