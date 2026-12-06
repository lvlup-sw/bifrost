namespace Strategos.Execution;

internal sealed partial class LocalPool
{
    // Only admission and idle cleanup touch the array, under the pool gate. A caller
    // with many pending jobs gets several independent callback lists. Unique tokens
    // continue to use their own sources directly.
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
        shard.Relay ??= new CallerRelay(caller);
        shard.Relay.Retain();
        return shard.Relay;
    }

    private void ClearCallerRelays()
    {
        if (this.callerShards is not { } shards) return;
        this.callerShards = null;
        foreach (var shard in shards) shard.Relay?.Release();
    }

    private struct CallerShard
    {
        internal CancellationToken Caller;
        internal CallerRelay? Relay;
    }

    private sealed class CallerRelay
    {
        private readonly CancellationTokenSource signal = new();
        private readonly CancellationTokenRegistration upstream;
        private int references = 1; // Owned by the shard until eviction or drain.

        internal CallerRelay(CancellationToken caller) =>
            this.upstream = caller.UnsafeRegister(static state => ((CallerRelay)state!).Cancel(), this);

        internal CancellationToken Token => this.signal.Token;

        internal void Retain() => Interlocked.Increment(ref this.references);

        internal void Release()
        {
            if (Interlocked.Decrement(ref this.references) != 0) return;
            // A callback racing eviction may need the pool gate to cancel a queued
            // job. Unregister never waits for that callback while holding the gate.
            this.upstream.Unregister();
            this.signal.Dispose();
        }

        private void Cancel()
        {
            // Hold the source alive throughout synchronous propagation. A callback
            // which lost its last consumer before it entered has nothing to notify.
            int count = Volatile.Read(ref this.references);
            while (count != 0)
            {
                int previous = Interlocked.CompareExchange(ref this.references, count + 1, count);
                if (previous == count)
                {
                    try
                    {
                        this.signal.Cancel();
                    }
                    finally
                    {
                        this.Release();
                    }

                    return;
                }

                count = previous;
            }
        }
    }
}
