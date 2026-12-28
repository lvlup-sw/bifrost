using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

using Bifrost.Conventions;

namespace Bifrost.Execution;

internal sealed partial class LocalPool
{
    private const int CallerSlotCount = 4;
    private const int FastCallerProbeCount = 16;
    private CallerSlot[]? callerSlots;
    private int callerSlotHand;
    private Lock? fastCallerLock;
    private CallerSlot[]? fastCallerSlots;
    private int fastCallerHand;
    private FastCallerProbe[]? fastCallerProbes;
    private FastSharedCaller? fastSharedCaller;

    private CallerRelay? RentCallerRelayFast(CancellationToken caller, long sequence, out byte relayShard)
    {
        if (!caller.CanBeCanceled)
        {
            relayShard = 0;
            return null;
        }

        byte candidateShard = (byte)(sequence & (CallerRelay.ShardCount - 1));
        if (Volatile.Read(ref this.fastSharedCaller) is { } published && published.Caller == caller &&
            published.Relay.TryRetainShared(candidateShard))
        {
            relayShard = candidateShard;
            return published.Relay;
        }

        var probes = this.EnsureFastCallerProbes();
        int probeIndex = (int)((uint)(Environment.CurrentManagedThreadId * -1640531527) >> 28);
        if (!ProbeSeenCallerTwice(ref probes[probeIndex], caller))
        {
            relayShard = 0;
            return null;
        }

        var relayGate = this.EnsureFastCallerLock();
        if (this.TryRetainExistingFastRelay(relayGate, caller, candidateShard, out var existing, out var toRelease))
        {
            relayShard = candidateShard;
            return existing;
        }

        if (toRelease is not null)
        {
            toRelease.ReleaseTableReference();
            relayShard = 0;
            return null;
        }

        var created = new CallerRelay(this);
        created.Retain(candidateShard);
        created.BindUpstream(caller);
        if (created.IsCallerCancelled)
        {
            created.Release(candidateShard);
            created.ReleaseTableReference();
            relayShard = 0;
            return null;
        }

        this.PublishOrJoinFastRelay(relayGate, caller, candidateShard, created, out var winner, out bool staleWinner, out toRelease);
        toRelease?.ReleaseTableReference();
        if (winner is not null)
        {
            created.Release(candidateShard);
            created.ReleaseTableReference();
            Volatile.Write(ref this.fastSharedCaller, new(caller, winner));
            relayShard = candidateShard;
            return winner;
        }

        if (staleWinner)
        {
            created.Release(candidateShard);
            created.ReleaseTableReference();
            relayShard = 0;
            return null;
        }

        if (!created.IsCallerCancelled)
        {
            Volatile.Write(ref this.fastSharedCaller, new(caller, created));
        }

        relayShard = candidateShard;
        return created;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool ProbeSeenCallerTwice(ref FastCallerProbe probe, CancellationToken caller)
    {
        using var scope = probe.Gate.EnterScope();
        if (probe.LastCaller == caller)
        {
            return true;
        }

        probe.LastCaller = caller;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryRetainExistingFastRelay(
        Lock relayGate,
        CancellationToken caller,
        byte candidateShard,
        out CallerRelay? retained,
        out CallerRelay? toRelease)
    {
        using var scope = relayGate.EnterScope();
        retained = null;
        toRelease = null;
        var slots = this.fastCallerSlots;
        if (slots is null)
        {
            return false;
        }

        for (int i = 0; i < slots.Length; i++)
        {
            ref var slot = ref slots[i];
            if (slot.Caller != caller || slot.Relay is not { } existing)
            {
                continue;
            }

            if (existing.TryRetainShared(candidateShard))
            {
                Volatile.Write(ref this.fastSharedCaller, new(caller, existing));
                retained = existing;
                return true;
            }

            toRelease = existing;
            slot = default;
            return false;
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void PublishOrJoinFastRelay(
        Lock relayGate,
        CancellationToken caller,
        byte candidateShard,
        CallerRelay created,
        out CallerRelay? winner,
        out bool staleWinner,
        out CallerRelay? toRelease)
    {
        using var scope = relayGate.EnterScope();
        winner = null;
        staleWinner = false;
        toRelease = null;
        var slots = this.fastCallerSlots ??= new CallerSlot[CallerSlotCount];
        int freeIndex = -1;
        for (int i = 0; i < slots.Length; i++)
        {
            ref var slot = ref slots[i];
            if (slot.Caller == caller && slot.Relay is { } existing)
            {
                ResolveExistingFastSlot(ref slot, existing, candidateShard, out winner, out staleWinner, out toRelease);
                break;
            }

            if (freeIndex < 0 && slot.Relay is null)
            {
                freeIndex = i;
            }
        }

        if (winner is not null || staleWinner)
        {
            return;
        }

        int target = freeIndex >= 0 ? freeIndex : (this.fastCallerHand++ & (CallerSlotCount - 1));
        toRelease = slots[target].Relay;
        slots[target] = new() { Caller = caller, Relay = created };
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ResolveExistingFastSlot(
        ref CallerSlot slot,
        CallerRelay existing,
        byte candidateShard,
        out CallerRelay? winner,
        out bool staleWinner,
        out CallerRelay? toRelease)
    {
        if (existing.TryRetainShared(candidateShard))
        {
            winner = existing;
            staleWinner = false;
            toRelease = null;
            return;
        }

        winner = null;
        toRelease = existing;
        slot = default;
        staleWinner = true;
    }

    private FastCallerProbe[] EnsureFastCallerProbes()
    {
        if (Volatile.Read(ref this.fastCallerProbes) is { } existing)
        {
            return existing;
        }

        var created = new FastCallerProbe[FastCallerProbeCount];
        for (int i = 0; i < created.Length; i++)
        {
            created[i].Gate = new Lock();
        }

        return Interlocked.CompareExchange(ref this.fastCallerProbes, created, null) ?? created;
    }

    private Lock EnsureFastCallerLock()
    {
        if (Volatile.Read(ref this.fastCallerLock) is { } existing)
        {
            return existing;
        }

        var created = new Lock();
        return Interlocked.CompareExchange(ref this.fastCallerLock, created, null) ?? created;
    }

    private CallerRelay? RentCallerRelay(CancellationToken caller, long sequence, out byte relayShard)
    {
        if (!caller.CanBeCanceled)
        {
            relayShard = 0;
            return null;
        }

        var slots = this.callerSlots ??= new CallerSlot[CallerSlotCount];
        int freeIndex = -1;
        for (int i = 0; i < slots.Length; i++)
        {
            ref var slot = ref slots[i];
            if (slot.Caller == caller)
            {
                return this.AcquireMatchedCallerSlot(ref slot, caller, sequence, out relayShard);
            }

            if (freeIndex < 0 && !slot.Caller.CanBeCanceled && slot.Relay is null)
            {
                freeIndex = i;
            }
        }

        int target = freeIndex >= 0 ? freeIndex : (this.callerSlotHand++ & (CallerSlotCount - 1));
        slots[target].Relay?.ReleaseTableReference();
        slots[target] = new() { Caller = caller, Relay = null };
        relayShard = 0;
        return null;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private CallerRelay? AcquireMatchedCallerSlot(
        ref CallerSlot slot,
        CancellationToken caller,
        long sequence,
        out byte relayShard)
    {
        if (slot.Relay is { } existing)
        {
            if (existing.IsCallerCancelled)
            {
                existing.ReleaseTableReference();
                slot = default;
                relayShard = 0;
                return null;
            }

            relayShard = (byte)(sequence & (CallerRelay.ShardCount - 1));
            existing.Retain(relayShard);
            return existing;
        }

        var created = new CallerRelay(this, caller);
        slot.Relay = created;
        relayShard = (byte)(sequence & (CallerRelay.ShardCount - 1));
        created.Retain(relayShard);
        return created;
    }

    private void ClearCallerRelays()
    {
        Volatile.Write(ref this.fastSharedCaller, null);
        if (this.fastCallerProbes is { } probes)
        {
            for (int i = 0; i < probes.Length; i++)
            {
                ClearFastProbe(ref probes[i]);
            }
        }

        var fastSlots = this.DetachFastCallerSlots();
        if (fastSlots is not null)
        {
            for (int i = 0; i < fastSlots.Length; i++)
            {
                fastSlots[i].Relay?.ReleaseTableReference();
            }
        }

        if (this.callerSlots is not { } slots)
        {
            return;
        }

        this.callerSlots = null;
        for (int i = 0; i < slots.Length; i++)
        {
            slots[i].Relay?.ReleaseTableReference();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ClearFastProbe(ref FastCallerProbe probe)
    {
        using var scope = probe.Gate.EnterScope();
        probe.LastCaller = default;
    }

    private CallerSlot[]? DetachFastCallerSlots()
    {
        if (Volatile.Read(ref this.fastCallerLock) is not { } fastLock)
        {
            return null;
        }

        using var scope = fastLock.EnterScope();
        var fastSlots = this.fastCallerSlots;
        this.fastCallerSlots = null;
        return fastSlots;
    }

    private void CancelMatchingQueued(CallerRelay? relay)
    {
        using var poolScope = this.EnterPool();
        int fastCancelled = this.fastEngine?.CancelMatchingQuiesced(relay) ?? 0;
        if (fastCancelled > 0)
        {
            ExecutionTelemetry.ChangePending(-fastCancelled);
            for (int i = 0; i < fastCancelled && this.waiterHead is not null; i++)
            {
                this.SignalCapacity();
            }
        }

        if (this.pending == 0)
        {
            if (fastCancelled > 0)
            {
                this.SignalDrained();
            }

            return;
        }

        int totalCancelled = 0;
        List<string>? emptyTenants = null;
        List<string>? emptyKeys = null;
        foreach (var tenant in this.tenants.Values)
        {
            totalCancelled += this.CancelTenantMatchingLocked(tenant, relay, ref emptyKeys);
            PruneEmptyTenantKeysLocked(tenant, emptyKeys);
            if (tenant.Active == 0 && tenant.Pending == 0)
            {
                (emptyTenants ??= []).Add(tenant.Name);
            }
        }

        this.PruneEmptyTenantsLocked(emptyTenants);
        if (totalCancelled == 0)
        {
            return;
        }

        ExecutionTelemetry.ChangePending(-totalCancelled);
        for (int i = 0; i < totalCancelled && this.waiterHead is not null; i++)
        {
            this.SignalCapacity();
        }

        this.SignalDrained();
    }

    private int CancelTenantMatchingLocked(TenantQueue tenant, CallerRelay? relay, ref List<string>? emptyKeys)
    {
        emptyKeys?.Clear();
        int tenantCancelled = 0;
        foreach (var key in tenant.Keys.Values)
        {
            int keyCancelled = key.CancelMatching(relay, this);
            if (keyCancelled == 0)
            {
                continue;
            }

            tenant.Pending -= keyCancelled;
            this.pending -= keyCancelled;
            tenantCancelled += keyCancelled;
            this.UpdateTurnCore(tenant, key, removeEmpty: false);
            if (key.Active == 0 && key.Count == 0 && key.Parked == 0)
            {
                (emptyKeys ??= []).Add(key.Name);
            }
        }

        return tenantCancelled;
    }

    private static void PruneEmptyTenantKeysLocked(TenantQueue tenant, List<string>? emptyKeys)
    {
        if (emptyKeys is not { Count: > 0 })
        {
            return;
        }

        foreach (var keyName in emptyKeys)
        {
            if (tenant.Keys.Remove(keyName, out var removedKey))
            {
                removedKey.Attached = false;
            }
        }
    }

    private void PruneEmptyTenantsLocked(List<string>? emptyTenants)
    {
        if (emptyTenants is not { Count: > 0 })
        {
            return;
        }

        foreach (var tenantName in emptyTenants)
        {
            if (this.tenants.Remove(tenantName, out var removedTenant))
            {
                removedTenant.Attached = false;
            }
        }
    }

    private sealed record FastSharedCaller(CancellationToken Caller, CallerRelay Relay);

    [StructLayout(LayoutKind.Sequential)]
    private struct FastCallerProbe
    {
        internal Lock Gate;
        internal CancellationToken LastCaller;
        private readonly long pad0;
        private readonly long pad1;
        private readonly long pad2;
        private readonly long pad3;
        private readonly long pad4;
        private readonly long pad5;
    }

    private struct CallerSlot
    {
        internal CancellationToken Caller;
        internal CallerRelay? Relay;
    }

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedRelayShard
    {
        [FieldOffset(0)]
        internal int LocalReferences;
    }

    private sealed class CallerRelay
    {
        internal const int ShardCount = 16;

        private readonly LocalPool pool;
        private readonly CancellationTokenSource signal = new();
        private readonly CancellationTokenRegistration abortUpstream;
        private CancellationTokenRegistration upstream;
        private readonly PaddedRelayShard[] shards = new PaddedRelayShard[ShardCount];
        private int rootReferences;
        private int callerCancelled;

        internal CallerRelay(LocalPool pool)
        {
            this.pool = pool;
            this.rootReferences = 2;
            this.abortUpstream = pool.abortSignal.Token.UnsafeRegister(
                static s =>
                {
                    if (s is CallerRelay relay)
                    {
                        relay.CancelFromAbort();
                    }
                },
                this);
        }

        internal CallerRelay(LocalPool pool, CancellationToken caller)
        {
            this.pool = pool;
            this.rootReferences = 1;
            this.abortUpstream = pool.abortSignal.Token.UnsafeRegister(
                static s =>
                {
                    if (s is CallerRelay relay)
                    {
                        relay.CancelFromAbort();
                    }
                },
                this);
            this.upstream = caller.UnsafeRegister(
                static s =>
                {
                    if (s is CallerRelay relay)
                    {
                        relay.CancelFromCaller();
                    }
                },
                this);
        }

        internal void BindUpstream(CancellationToken caller)
        {
            this.upstream = caller.UnsafeRegister(
                static s =>
                {
                    if (s is CallerRelay relay)
                    {
                        relay.CancelFromCaller();
                    }
                },
                this);
            this.ReleaseRoot();
        }

        internal CancellationToken Token => this.signal.Token;

        internal bool IsCallerCancelled => Volatile.Read(ref this.callerCancelled) != 0;

        internal void Retain(byte shard)
        {
            if (Interlocked.Increment(ref this.shards[shard].LocalReferences) == 1)
            {
                Interlocked.Increment(ref this.rootReferences);
            }
        }

        internal bool TryRetainShared(byte shard)
        {
            if (this.IsCallerCancelled || !this.TryRetainForCallback())
            {
                return false;
            }

            if (this.IsCallerCancelled)
            {
                this.ReleaseRoot();
                return false;
            }

            if (Interlocked.Increment(ref this.shards[shard].LocalReferences) != 1)
            {
                this.ReleaseRoot();
            }

            return true;
        }

        /// <summary>
        /// Releases a shard reference; when the last shard drains, unregistering upstream registrations
        /// does not block waiting for a callback that may need the pool gate.
        /// </summary>
        internal void Release(byte shard)
        {
            if (Interlocked.Decrement(ref this.shards[shard].LocalReferences) == 0)
            {
                this.ReleaseRoot();
            }
        }

        internal void ReleaseTableReference() => this.ReleaseRoot();

        private void ReleaseRoot()
        {
            if (Interlocked.Decrement(ref this.rootReferences) != 0)
            {
                return;
            }

            this.upstream.Unregister();
            this.abortUpstream.Unregister();
            this.signal.Dispose();
        }

        private bool TryRetainForCallback()
        {
            int count = Volatile.Read(ref this.rootReferences);
            while (count != 0)
            {
                int previous = Interlocked.CompareExchange(ref this.rootReferences, count + 1, count);
                if (previous == count)
                {
                    return true;
                }

                count = previous;
            }

            return false;
        }

        /// <summary>
        /// Keeps the source alive during synchronous propagation. A callback that has lost its last consumer returns immediately.
        /// </summary>
        private void CancelFromCaller()
        {
            if (!this.TryRetainForCallback())
            {
                return;
            }

            using var rootScope = new CallbackRootScope(this);
            Volatile.Write(ref this.callerCancelled, 1);
            using var cancelScope = new SignalCancelScope(this.signal);
            this.pool.CancelMatchingQueued(this);
        }

        private void CancelFromAbort()
        {
            if (!this.TryRetainForCallback())
            {
                return;
            }

            using var rootScope = new CallbackRootScope(this);
            this.signal.Cancel();
        }

        [MustScopeResource]
        [ResourcePrimitive]
        private readonly struct CallbackRootScope(CallerRelay relay) : IDisposable
        {
            public void Dispose() => relay.ReleaseRoot();
        }

        [MustScopeResource]
        [ResourcePrimitive]
        private readonly struct SignalCancelScope(CancellationTokenSource signal) : IDisposable
        {
            public void Dispose() => signal.Cancel();
        }
    }
}
