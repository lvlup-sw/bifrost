using System.Runtime.InteropServices;

namespace Bifrost.Execution;

internal sealed partial class LocalPool
{
    // Only admission and idle cleanup touch the slot table, under the pool gate. A caller
    // with many pending jobs shares one relay with sharded reference counts and no per-ticket unwatch locks.
    // Unique tokens continue to use their own sources directly.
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
        bool seenTwice;
        using (probes[probeIndex].Gate.EnterScope())
        {
            seenTwice = probes[probeIndex].LastCaller == caller;
            if (!seenTwice)
            {
                probes[probeIndex].LastCaller = caller;
            }
        }

        if (!seenTwice)
        {
            relayShard = 0;
            return null;
        }

        var relayGate = this.EnsureFastCallerLock();
        CallerRelay? toRelease = null;
        using (relayGate.EnterScope())
        {
            var slots = this.fastCallerSlots;
            if (slots is not null)
            {
                for (int i = 0; i < slots.Length; i++)
                {
                    ref var slot = ref slots[i];
                    if (slot.Caller == caller && slot.Relay is { } existing)
                    {
                        if (existing.TryRetainShared(candidateShard))
                        {
                            Volatile.Write(ref this.fastSharedCaller, new(caller, existing));
                            relayShard = candidateShard;
                            return existing;
                        }

                        toRelease = existing;
                        slot = default;
                        break;
                    }
                }
            }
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

        CallerRelay? winner = null;
        bool staleWinner = false;
        using (relayGate.EnterScope())
        {
            var slots = this.fastCallerSlots ??= new CallerSlot[CallerSlotCount];
            int freeIndex = -1;
            for (int i = 0; i < slots.Length; i++)
            {
                ref var slot = ref slots[i];
                if (slot.Caller == caller && slot.Relay is { } existing)
                {
                    if (existing.TryRetainShared(candidateShard))
                    {
                        winner = existing;
                    }
                    else
                    {
                        toRelease = existing;
                        slot = default;
                        staleWinner = true;
                    }

                    break;
                }

                if (freeIndex < 0 && slot.Relay is null)
                {
                    freeIndex = i;
                }
            }

            if (winner is null && !staleWinner)
            {
                int target = freeIndex >= 0 ? freeIndex : (this.fastCallerHand++ & (CallerSlotCount - 1));
                toRelease = slots[target].Relay;
                slots[target] = new() { Caller = caller, Relay = created };
            }
        }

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

    private void ClearCallerRelays()
    {
        Volatile.Write(ref this.fastSharedCaller, null);
        if (this.fastCallerProbes is { } probes)
        {
            for (int i = 0; i < probes.Length; i++)
            {
                using (probes[i].Gate.EnterScope())
                {
                    probes[i].LastCaller = default;
                }
            }
        }

        CallerSlot[]? fastSlots = null;
        if (Volatile.Read(ref this.fastCallerLock) is { } fastLock)
        {
            using (fastLock.EnterScope())
            {
                fastSlots = this.fastCallerSlots;
                this.fastCallerSlots = null;
            }
        }

        if (fastSlots is not null)
        {
            for (int i = 0; i < fastSlots.Length; i++)
            {
                fastSlots[i].Relay?.ReleaseTableReference();
            }
        }

        if (this.callerSlots is not { } slots) return;
        this.callerSlots = null;
        for (int i = 0; i < slots.Length; i++)
        {
            slots[i].Relay?.ReleaseTableReference();
        }
    }

    private void CancelMatchingQueued(CallerRelay? relay)
    {
        using (this.EnterPool())
        {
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
                emptyKeys?.Clear();
                foreach (var key in tenant.Keys.Values)
                {
                    int keyCancelled = key.CancelMatching(relay, this);
                    if (keyCancelled == 0) continue;
                    tenant.Pending -= keyCancelled;
                    this.pending -= keyCancelled;
                    totalCancelled += keyCancelled;
                    this.UpdateTurnCore(tenant, key, removeEmpty: false);
                    if (key.Active == 0 && key.Count == 0 && key.Parked == 0)
                    {
                        (emptyKeys ??= []).Add(key.Name);
                    }
                }

                if (emptyKeys is { Count: > 0 })
                {
                    foreach (var keyName in emptyKeys)
                    {
                        if (tenant.Keys.Remove(keyName, out var removedKey))
                        {
                            removedKey.Attached = false;
                        }
                    }
                }

                if (tenant.Active == 0 && tenant.Pending == 0)
                {
                    (emptyTenants ??= []).Add(tenant.Name);
                }
            }

            if (emptyTenants is { Count: > 0 })
            {
                foreach (var tenantName in emptyTenants)
                {
                    if (this.tenants.Remove(tenantName, out var removedTenant))
                    {
                        removedTenant.Attached = false;
                    }
                }
            }

            if (totalCancelled == 0) return;
            ExecutionTelemetry.ChangePending(-totalCancelled);
            for (int i = 0; i < totalCancelled && this.waiterHead is not null; i++)
            {
                this.SignalCapacity();
            }

            this.SignalDrained();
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

        // Unregister releases the upstream registrations without waiting for a callback that may need the
        // pool gate.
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
            if (Interlocked.Decrement(ref this.rootReferences) != 0) return;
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
                if (previous == count) return true;
                count = previous;
            }

            return false;
        }

        // Keep the source alive during synchronous propagation. A callback that has lost its last
        // consumer can return immediately.
        private void CancelFromCaller()
        {
            if (!this.TryRetainForCallback()) return;
            try
            {
                Volatile.Write(ref this.callerCancelled, 1);
                try
                {
                    this.pool.CancelMatchingQueued(this);
                }
                finally
                {
                    this.signal.Cancel();
                }
            }
            finally
            {
                this.ReleaseRoot();
            }
        }

        private void CancelFromAbort()
        {
            if (!this.TryRetainForCallback()) return;
            try
            {
                this.signal.Cancel();
            }
            finally
            {
                this.ReleaseRoot();
            }
        }
    }
}
