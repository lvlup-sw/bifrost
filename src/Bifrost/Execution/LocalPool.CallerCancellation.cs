using System.Runtime.InteropServices;

namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    // Only admission and idle cleanup touch the array, under the pool gate. A caller
    // with many pending jobs shares sharded relays without per-ticket unwatch locks.
    // Unique tokens continue to use their own sources directly.
    private const int CallerShardCount = 16;
    private CallerShard[]? callerShards;

    private CallerRelay? RentCallerRelay(CancellationToken caller, long sequence)
    {
        if (this.workerReuse is null || (!caller.CanBeCanceled && this.callerShards is null)) return null;

        this.callerShards ??= new CallerShard[CallerShardCount];
        ref var shard = ref this.callerShards[(int)(sequence & (CallerShardCount - 1))];
        if (shard.Caller != caller)
        {
            shard.Relay?.Release();
            shard = new() { Caller = caller };
            return null;
        }

        if (!caller.CanBeCanceled) return null;
        shard.Relay ??= new CallerRelay(this, caller);
        shard.Relay.Retain();
        return shard.Relay;
    }

    private void ClearCallerRelays()
    {
        if (this.callerShards is not { } shards) return;
        this.callerShards = null;
        foreach (var shard in shards) shard.Relay?.Release();
    }

    private void CancelRelayQueued(CallerRelay relay)
    {
        using (this.EnterPool())
        {
            if (this.pending == 0) return;
            List<(TenantQueue Tenant, KeyQueue Key, QueuedAttempt Attempt)>? matches = null;
            foreach (var tenant in this.tenants.Values)
            {
                foreach (var key in tenant.Keys.Values)
                {
                    key.CollectRelayAttempts(relay, tenant, ref matches);
                }
            }

            if (matches is null) return;
            foreach (var (tenant, key, attempt) in matches)
            {
                this.CancelQueued(tenant, key, attempt);
            }
        }
    }

    private struct CallerShard
    {
        internal CancellationToken Caller;
        internal CallerRelay? Relay;
    }

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct PaddedRelayState
    {
        [FieldOffset(0)]
        internal int References;

        [FieldOffset(4)]
        internal int CallerCancelled;
    }

    private sealed class CallerRelay
    {
        private readonly LocalPool pool;
        private readonly CancellationTokenSource signal = new();
        private readonly CancellationTokenRegistration abortUpstream;
        private readonly CancellationTokenRegistration upstream;
        private PaddedRelayState state;

        internal CallerRelay(LocalPool pool, CancellationToken caller)
        {
            this.pool = pool;
            this.state.References = 1;
            this.abortUpstream = pool.abortSignal.Token.UnsafeRegister(static s => ((CallerRelay)s!).CancelFromAbort(), this);
            this.upstream = caller.UnsafeRegister(static s => ((CallerRelay)s!).CancelFromCaller(), this);
        }

        internal CancellationToken Token => this.signal.Token;

        internal bool IsCallerCancelled => Volatile.Read(ref this.state.CallerCancelled) != 0;

        internal void Retain() => Interlocked.Increment(ref this.state.References);

        // Unregister releases the upstream registrations without waiting for a callback that may need the
        // pool gate.
        internal void Release()
        {
            if (Interlocked.Decrement(ref this.state.References) != 0) return;
            this.upstream.Unregister();
            this.abortUpstream.Unregister();
            this.signal.Dispose();
        }

        private bool TryRetainForCallback()
        {
            int count = Volatile.Read(ref this.state.References);
            while (count != 0)
            {
                int previous = Interlocked.CompareExchange(ref this.state.References, count + 1, count);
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
                Volatile.Write(ref this.state.CallerCancelled, 1);
                try
                {
                    this.pool.CancelRelayQueued(this);
                }
                finally
                {
                    this.signal.Cancel();
                }
            }
            finally
            {
                this.Release();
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
                this.Release();
            }
        }
    }
}
