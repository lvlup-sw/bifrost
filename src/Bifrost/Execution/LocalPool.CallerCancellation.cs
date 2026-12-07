using System.Runtime.InteropServices;

namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    // Only admission and idle cleanup touch the slot table, under the pool gate. A caller
    // with many pending jobs shares one relay with sharded reference counts and no per-ticket unwatch locks.
    // Unique tokens continue to use their own sources directly.
    private const int CallerSlotCount = 4;
    private CallerSlot[]? callerSlots;
    private int callerSlotHand;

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
            if (this.pending == 0) return;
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
                    if (key.Active == 0 && key.Count == 0)
                    {
                        (emptyKeys ??= []).Add(key.Name);
                    }
                }

                if (emptyKeys is { Count: > 0 })
                {
                    foreach (var keyName in emptyKeys) tenant.Keys.Remove(keyName);
                }

                if (tenant.Active == 0 && tenant.Pending == 0)
                {
                    (emptyTenants ??= []).Add(tenant.Name);
                }
            }

            if (emptyTenants is { Count: > 0 })
            {
                foreach (var tenantName in emptyTenants) this.tenants.Remove(tenantName);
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
        private readonly CancellationTokenRegistration upstream;
        private readonly PaddedRelayShard[] shards = new PaddedRelayShard[ShardCount];
        private int rootReferences = 1;
        private int callerCancelled;

        internal CallerRelay(LocalPool pool, CancellationToken caller)
        {
            this.pool = pool;
            this.abortUpstream = pool.abortSignal.Token.UnsafeRegister(static s => ((CallerRelay)s!).CancelFromAbort(), this);
            this.upstream = caller.UnsafeRegister(static s => ((CallerRelay)s!).CancelFromCaller(), this);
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
