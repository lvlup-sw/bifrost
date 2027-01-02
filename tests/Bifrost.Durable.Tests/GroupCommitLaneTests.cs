// =============================================================================
// <copyright file="GroupCommitLaneTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Tests.Shared;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Unit tests for <see cref="GroupCommitLane{TIn, TOut}"/> verifying O(1/B) batch coalescing,
/// deterministic reusable-timer adaptive linger pacing, fault isolation, pre-dispatch cancellation,
/// and clean async disposal.
/// </summary>
public sealed class GroupCommitLaneTests
{
    [Test]
    public async Task CoalescesBurstCallersIntoMinimalBatchesWithExactPerItemResults()
    {
        var firstBatchEntered = new DeterministicLatch();
        var releaseFirstBatch = new DeterministicLatch();
        int batchInvocation = 0;

        await using var lane = new GroupCommitLane<int, int>(
            async (inputs, outputs, ct) =>
            {
                int call = Interlocked.Increment(ref batchInvocation);
                if (call == 1)
                {
                    firstBatchEntered.Release();
                    await releaseFirstBatch.WaitAsync(TimeSpan.FromSeconds(10), ct);
                }

                var src = inputs.Span;
                var dst = outputs.Span;
                for (int i = 0; i < src.Length; i++)
                {
                    dst[i] = src[i] * 10 + 1;
                }
            },
            maxBatchSize: 64,
            maxConcurrency: 1);

        ValueTask<int> leader = lane.EnqueueAsync(0);
        await firstBatchEntered.WaitAsync(TimeSpan.FromSeconds(10));

        const int followers = 64;
        var tasks = new Task<int>[followers];
        for (int i = 0; i < followers; i++)
        {
            tasks[i] = lane.EnqueueAsync(i + 1).AsTask();
        }

        releaseFirstBatch.Release();

        await Assert.That(await leader).IsEqualTo(1);
        int[] results = await Task.WhenAll(tasks);
        for (int i = 0; i < followers; i++)
        {
            await Assert.That(results[i]).IsEqualTo((i + 1) * 10 + 1);
        }

        await Assert.That(lane.SubmittedCount).IsEqualTo(followers + 1L);
        await Assert.That(lane.CompletedCount).IsEqualTo(followers + 1L);
        await Assert.That(lane.BatchCount).IsEqualTo(2L);
    }

    [Test]
    public async Task ColdBurstDispatchesFirstLeaderImmediatelyWithoutWaitingForLinger()
    {
        var clock = new ManualTimeProvider();
        var entered = new DeterministicLatch();
        var release = new DeterministicLatch();
        await using var lane = new GroupCommitLane<int, int>(
            async (inputs, outputs, token) =>
            {
                entered.Release();
                await release.WaitAsync(TimeSpan.FromSeconds(10), token);
                inputs.Span.CopyTo(outputs.Span);
            },
            clock: clock,
            maxBatchSize: 3,
            maxConcurrency: 2,
            maxLinger: TimeSpan.FromMilliseconds(1));

        Task<int> leader = lane.EnqueueAsync(0).AsTask();
        try
        {
            await entered.WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(lane.BatchCount).IsEqualTo(1L);
        }
        finally
        {
            release.Release();
        }

        await Assert.That(await leader).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PositiveMinLingerQueuesFollowersUntilFullBatchOrLingerElapses(bool fillBatch)
    {
        var clock = new ManualTimeProvider();
        var entered = new DeterministicLatch();
        var release = new DeterministicLatch();
        await using var lane = new GroupCommitLane<int, int>(
            async (inputs, outputs, token) =>
            {
                if (inputs.Span[0] == 0)
                {
                    entered.Release();
                    await release.WaitAsync(TimeSpan.FromSeconds(10), token);
                }

                inputs.Span.CopyTo(outputs.Span);
            },
            clock: clock,
            maxBatchSize: 3,
            maxConcurrency: 2,
            minLinger: TimeSpan.FromMilliseconds(1),
            maxLinger: TimeSpan.FromMilliseconds(1));

        Task<int> leader = lane.EnqueueAsync(0).AsTask();
        try
        {
            clock.Advance(TimeSpan.FromMilliseconds(1));
            await entered.WaitAsync(TimeSpan.FromSeconds(10));
            Task<int> first = lane.EnqueueAsync(1).AsTask();
            Task<int> second = lane.EnqueueAsync(2).AsTask();
            await Assert.That(lane.BatchCount).IsEqualTo(1L);
            if (fillBatch)
            {
                Task<int> last = lane.EnqueueAsync(3).AsTask();
                await Assert.That(await last.WaitAsync(TimeSpan.FromSeconds(5))).IsEqualTo(3);
            }
            else
            {
                clock.Advance(TimeSpan.FromMilliseconds(1));
            }

            await Assert.That(await first.WaitAsync(TimeSpan.FromSeconds(5))).IsEqualTo(1);
            await Assert.That(await second.WaitAsync(TimeSpan.FromSeconds(5))).IsEqualTo(2);
            await Assert.That(lane.BatchCount).IsEqualTo(2L);
        }
        finally
        {
            release.Release();
        }

        await Assert.That(await leader).IsEqualTo(0);
    }

    [Test]
    public async Task AdaptiveLingerPacesWithReusableTimerAndFlushesOnFullBatch()
    {
        var clock = new ManualTimeProvider();
        int batches = 0;
        var batchSizes = new List<int>();

        await using var lane = new GroupCommitLane<int, int>(
            (inputs, outputs, _) =>
            {
                Interlocked.Increment(ref batches);
                lock (batchSizes)
                {
                    batchSizes.Add(inputs.Length);
                }

                var src = inputs.Span;
                var dst = outputs.Span;
                for (int i = 0; i < src.Length; i++)
                {
                    dst[i] = src[i] + 100;
                }

                return ValueTask.CompletedTask;
            },
            clock: clock,
            maxBatchSize: 4,
            maxConcurrency: 1,
            minLinger: TimeSpan.FromMilliseconds(5),
            maxLinger: TimeSpan.FromMilliseconds(20));

        Task<int> t1 = lane.EnqueueAsync(1).AsTask();
        Task<int> t2 = lane.EnqueueAsync(2).AsTask();
        await Assert.That(Volatile.Read(ref batches)).IsEqualTo(0);

        clock.Advance(TimeSpan.FromMilliseconds(5));
        await Assert.That(await t1).IsEqualTo(101);
        await Assert.That(await t2).IsEqualTo(102);
        await Assert.That(Volatile.Read(ref batches)).IsEqualTo(1);

        Task<int> b1 = lane.EnqueueAsync(10).AsTask();
        Task<int> b2 = lane.EnqueueAsync(20).AsTask();
        Task<int> b3 = lane.EnqueueAsync(30).AsTask();
        Task<int> b4 = lane.EnqueueAsync(40).AsTask();

        int[] full = await Task.WhenAll(b1, b2, b3, b4);
        await Assert.That(full).IsEquivalentTo([110, 120, 130, 140]);
        await Assert.That(Volatile.Read(ref batches)).IsEqualTo(2);
        await Assert.That(batchSizes).IsEquivalentTo([2, 4]);
    }

    [Test]
    public async Task PropagatesBatchExceptionWithoutWedgingSubsequentBatchesAndHonorsCancellation()
    {
        var clock = new ManualTimeProvider();
        int attempt = 0;

        await using var lane = new GroupCommitLane<string, string>(
            (inputs, outputs, _) =>
            {
                if (Interlocked.Increment(ref attempt) == 1)
                {
                    throw new InvalidOperationException("transient-boom");
                }

                var src = inputs.Span;
                var dst = outputs.Span;
                for (int i = 0; i < src.Length; i++)
                {
                    dst[i] = src[i].ToUpperInvariant();
                }

                return ValueTask.CompletedTask;
            },
            clock: clock,
            maxBatchSize: 8,
            maxConcurrency: 1,
            minLinger: TimeSpan.FromMilliseconds(5),
            maxLinger: TimeSpan.FromMilliseconds(5));

        Task<string> failing = lane.EnqueueAsync("bad").AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(5));
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => failing.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.That(error!.Message).IsEqualTo("transient-boom");

        using var cts = new CancellationTokenSource();
        Task<string> cancelled = lane.EnqueueAsync("skip", cts.Token).AsTask();
        Task<string> kept = lane.EnqueueAsync("ok").AsTask();
        cts.Cancel();

        await Assert.ThrowsAsync<OperationCanceledException>(() => cancelled.WaitAsync(TimeSpan.FromSeconds(5)));
        clock.Advance(TimeSpan.FromMilliseconds(5));
        await Assert.That(await kept).IsEqualTo("OK");
        await Assert.That(lane.CompletedCount).IsEqualTo(2L);
    }

    [Test]
    public async Task DisposeAsyncFailsQueuedWaitersWithObjectDisposedException()
    {
        var clock = new ManualTimeProvider();
        var lane = new GroupCommitLane<int, int>(
            static (_, _, _) => ValueTask.CompletedTask,
            clock: clock,
            maxBatchSize: 8,
            maxConcurrency: 1,
            minLinger: TimeSpan.FromSeconds(10),
            maxLinger: TimeSpan.FromSeconds(10));

        Task<int> queued = lane.EnqueueAsync(42).AsTask();
        await lane.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => queued.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await lane.EnqueueAsync(43));
    }

    [Test]
    public async Task PerItemFaultIsolationFaultsOnlyPoisonedCallerWhileSiblingsSucceed()
    {
        var clock = new ManualTimeProvider();
        await using var lane = new GroupCommitLane<string, string>(
            executeBatchAsync: static (inputs, outputs, _) =>
            {
                for (int i = 0; i < inputs.Length; i++)
                {
                    if (inputs.Span[i] == "poison")
                    {
                        throw new FormatException("bad-payload");
                    }

                    outputs.Span[i] = inputs.Span[i].ToUpperInvariant();
                }

                return ValueTask.CompletedTask;
            },
            clock: clock,
            maxBatchSize: 8,
            maxConcurrency: 1,
            minLinger: TimeSpan.FromMilliseconds(5),
            maxLinger: TimeSpan.FromMilliseconds(5),
            isolateItemAsync: static (item, _) => item == "poison"
                ? ValueTask.FromException<string>(new FormatException("bad-payload"))
                : ValueTask.FromResult(item.ToUpperInvariant()),
            isItemFault: static ex => ex is FormatException);

        Task<string> first = lane.EnqueueAsync("alpha").AsTask();
        Task<string> bad = lane.EnqueueAsync("poison").AsTask();
        Task<string> second = lane.EnqueueAsync("beta").AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(5));

        await Assert.That(await first).IsEqualTo("ALPHA");
        await Assert.That(await second).IsEqualTo("BETA");
        var error = await Assert.ThrowsAsync<FormatException>(() => bad.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.That(error!.Message).IsEqualTo("bad-payload");
        await Assert.That(lane.CompletedCount).IsEqualTo(3L);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task LaterStatementFailurePreservesCommittedOutputs(bool isolatable)
    {
        var clock = new ManualTimeProvider();
        await using var lane = new GroupCommitLane<int, int>(
            executeBatchAsync: static (_, outputs, _) =>
            {
                outputs.Span[0] = 10;
                outputs.Span[2] = 30;
                throw new PartialBatchException(0b101, new FormatException("second group failed"));
            },
            clock: clock,
            maxBatchSize: 8,
            maxConcurrency: 1,
            minLinger: TimeSpan.FromMilliseconds(5),
            maxLinger: TimeSpan.FromMilliseconds(5),
            isolateItemAsync: static (item, _) => ValueTask.FromResult(-item),
            isItemFault: error => isolatable && error is FormatException);

        var first = lane.EnqueueAsync(1).AsTask();
        var failedGroup = lane.EnqueueAsync(2).AsTask();
        var third = lane.EnqueueAsync(3).AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(5));

        await Assert.That(await first).IsEqualTo(10);
        await Assert.That(await third).IsEqualTo(30);
        if (isolatable)
        {
            await Assert.That(await failedGroup).IsEqualTo(-2);
            return;
        }

        await Assert.ThrowsAsync<FormatException>(() => failedGroup.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    internal sealed class ManualTimeProvider : TimeProvider
    {
        private readonly Lock gate = new();
        private readonly List<ManualTimer> timers = [];
        private DateTimeOffset now = new(2026, 12, 30, 0, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow()
        {
            lock (this.gate)
            {
                return this.now;
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(this, callback, state);
            timer.Change(dueTime, period);
            lock (this.gate)
            {
                this.timers.Add(timer);
            }

            return timer;
        }

        internal void Advance(TimeSpan delta)
        {
            List<ManualTimer> due = this.CollectDueTimers(delta);
            foreach (var timer in due)
            {
                timer.Fire();
            }
        }

        private List<ManualTimer> CollectDueTimers(TimeSpan delta)
        {
            lock (this.gate)
            {
                this.now += delta;
                return CollectDueLocked(this.timers, this.now);
            }
        }

        private static List<ManualTimer> CollectDueLocked(List<ManualTimer> timers, DateTimeOffset current)
        {
            List<ManualTimer> due = [];
            foreach (var timer in timers)
            {
                if (timer.TakeIfDue(current))
                {
                    due.Add(timer);
                }
            }

            return due;
        }

        private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
        {
            private DateTimeOffset? dueAt;
            private bool disposed;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                _ = period;
                lock (owner.gate)
                {
                    if (this.disposed)
                    {
                        return false;
                    }

                    this.dueAt = dueTime == Timeout.InfiniteTimeSpan ? null : owner.now + dueTime;
                    return true;
                }
            }

            public void Dispose()
            {
                lock (owner.gate)
                {
                    this.disposed = true;
                    this.dueAt = null;
                }
            }

            public ValueTask DisposeAsync()
            {
                this.Dispose();
                return ValueTask.CompletedTask;
            }

            internal bool TakeIfDue(DateTimeOffset current)
            {
                if (this.disposed || this.dueAt is not { } target || current < target)
                {
                    return false;
                }

                this.dueAt = null;
                return true;
            }

            internal void Fire() => callback(state);
        }
    }
}
