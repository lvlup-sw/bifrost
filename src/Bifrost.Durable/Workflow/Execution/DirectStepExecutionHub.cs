// =============================================================================
// <copyright file="DirectStepExecutionHub.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Threading.Channels;
using Bifrost.Concurrency;
using Bifrost.Conventions;

namespace Bifrost.Durable.Workflow;

internal sealed class DirectPoolSlotTracker : ISlotReservationOwner
{
    private readonly Lock signalGate = new();
    private AsyncMonotonicWakeSignal? handoff;
    private int maxInFlight;
    private int inFlight;
    private TaskCompletionSource<bool>? completedSignal;

    public DirectPoolSlotTracker(int maxInFlight)
    {
        this.maxInFlight = Math.Max(1, maxInFlight);
    }

    public int MaxInFlight => Volatile.Read(ref this.maxInFlight);

    public int InFlight => Volatile.Read(ref this.inFlight);

    public int AvailableSlots => Math.Max(0, Volatile.Read(ref this.maxInFlight) - Volatile.Read(ref this.inFlight));

    public void ConfigureMaxInFlight(int configuredMaxInFlight) =>
        Volatile.Write(ref this.maxInFlight, Math.Max(1, configuredMaxInFlight));

    internal SlotReservation Reserve(int wanted)
    {
        int count = this.TryReserve(wanted);
        return count > 0 ? new SlotReservation(this, this, count) : default;
    }

    void ISlotReservationOwner.ReleaseReservedDirectSlots(object runToken, int count) => this.Release(count);

    public int TryReserve(int wanted)
    {
        if (wanted <= 0)
        {
            return 0;
        }

        while (true)
        {
            int current = Volatile.Read(ref this.inFlight);
            int limit = Volatile.Read(ref this.maxInFlight);
            int granted = Math.Min(wanted, limit - current);
            if (granted <= 0)
            {
                return 0;
            }

            if (Interlocked.CompareExchange(ref this.inFlight, current + granted, current) == current)
            {
                return granted;
            }
        }
    }

    public void ForceAcquireOne() => Interlocked.Increment(ref this.inFlight);

    public void Release(int count)
    {
        if (count <= 0)
        {
            return;
        }

        Interlocked.Add(ref this.inFlight, -count);
        TaskCompletionSource<bool>? waiter;
        lock (this.signalGate)
        {
            waiter = this.completedSignal;
            this.completedSignal = null;
        }

        waiter?.TrySetResult(true);
        this.NotifyHandoff();
    }

    internal void NotifyHandoff() => Volatile.Read(ref this.handoff)?.Notify();

    /// <summary>
    /// An admission reader must observe both a committed claim and a slot return, without leaving
    /// the losing wait alive. The subscription belongs to one reader generation for the pool.
    /// </summary>
    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct HandoffSubscription : IDisposable
    {
        private readonly DirectPoolSlotTracker owner;
        private readonly AsyncMonotonicWakeSignal changes;

        internal HandoffSubscription(DirectPoolSlotTracker owner, AsyncMonotonicWakeSignal changes)
        {
            this.owner = owner;
            this.changes = changes;
            if (Interlocked.CompareExchange(ref owner.handoff, changes, null) is not null)
            {
                throw new InvalidOperationException("A direct pool already has an active handoff reader.");
            }
        }

        public void Dispose() => Interlocked.CompareExchange(ref this.owner.handoff, null, this.changes);
    }

    public async Task WaitForReleaseAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (this.AvailableSlots > 0 || timeout <= TimeSpan.Zero)
        {
            return;
        }

        Task waitTask;
        lock (this.signalGate)
        {
            if (this.AvailableSlots > 0)
            {
                return;
            }

            if (this.completedSignal is null || this.completedSignal.Task.IsCompleted)
            {
                this.completedSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            waitTask = this.completedSignal.Task;
        }

        try
        {
            await waitTask.WaitAsync(timeout, cancellationToken);
        }
        catch (TimeoutException)
        {
            cancellationToken.ThrowIfCancellationRequested();
        }
    }
}

/// <summary>
/// Coordinates in-memory handoff of already-leased workflow step claims from committed start and fused outcome
/// transactions directly into <see cref="DirectStepExecutionService"/>.
/// </summary>
internal sealed class DirectStepExecutionHub
{
    private readonly ConcurrentDictionary<string, PoolRegistration> pools = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DirectPoolSlotTracker> slotTrackers = new(StringComparer.Ordinal);

    public DirectPoolSlotTracker GetOrCreateSlotTracker(string pool, int maxInFlight)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var tracker = this.slotTrackers.GetOrAdd(
            pool,
            static (_, limit) => new DirectPoolSlotTracker(limit),
            maxInFlight);
        tracker.ConfigureMaxInFlight(maxInFlight);
        return tracker;
    }

    public bool TryGetSlotTracker(string pool, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out DirectPoolSlotTracker? tracker) =>
        this.slotTrackers.TryGetValue(pool, out tracker);

    public ChannelReader<ClaimedStepVisit> RegisterPool(string pool, TimeSpan leaseDuration)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var registration = this.pools.GetOrAdd(
            pool,
            static (_, duration) =>
            {
                var channel = Channel.CreateUnbounded<ClaimedStepVisit>(new UnboundedChannelOptions
                {
                    SingleReader = true,
                    SingleWriter = false,
                    AllowSynchronousContinuations = false,
                });
                return new PoolRegistration(duration, channel);
            },
            leaseDuration);
        return registration.Channel.Reader;
    }

    public void UnregisterPool(string pool)
    {
        if (this.pools.TryRemove(pool, out var registration))
        {
            registration.Channel.Writer.TryComplete();
        }
    }

    public bool IsDirectPool(string pool) =>
        this.pools.ContainsKey(pool);

    public bool TryGetDirectLeaseDuration(WorkflowVisitDocument visit, out TimeSpan leaseDuration)
    {
        leaseDuration = default;
        if (visit.Visit.Intent.ExecutionDeadline is not null || visit.Origin?.Schedule is not null ||
            visit.ExternalWork is not null ||
            visit.Submission?.NotBefore is not null)
        {
            return false;
        }

        var limits = visit.Route.Limits;
        if (limits.Capacity is not null || limits.RelaxedPriority is not null ||
            limits.FairnessKey is not null ||
            limits.VirtualPriority is not null ||
            limits.MaximumAdmissionWindow is not null)
        {
            return false;
        }

        if (!this.pools.TryGetValue(visit.Route.Pool, out var registration))
        {
            return false;
        }

        leaseDuration = registration.LeaseDuration;
        return true;
    }

    public void EnqueueCommitted(string pool, ClaimedStepVisit claim)
    {
        if (this.pools.TryGetValue(pool, out var registration) &&
            registration.Channel.Writer.TryWrite(claim) &&
            this.slotTrackers.TryGetValue(pool, out var tracker))
        {
            tracker.NotifyHandoff();
        }
    }

    private sealed record PoolRegistration(TimeSpan LeaseDuration, Channel<ClaimedStepVisit> Channel);
}
