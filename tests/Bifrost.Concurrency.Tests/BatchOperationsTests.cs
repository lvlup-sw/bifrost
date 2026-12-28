// =============================================================================
// <copyright file="BatchOperationsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Verifies lock-amortized batch operations (<c>EnqueueRange</c>, <c>TryEnqueueRange</c>, and
/// <c>TryDequeueRange</c>) across unbounded, bounded, buffered, unbuffered, indirect-payload, and
/// throwing-comparer configurations.
/// </summary>
public sealed class BatchOperationsTests
{
    [Test]
    public async Task FailedDequeueReportsRemovedPrefix()
    {
        ConcurrentPriorityQueue<int, int>? queue = null;
        bool draining = false;
        var comparer = Comparer<int>.Create((a, b) =>
            draining && queue?.Count == 7 ? throw new InvalidOperationException() : a.CompareTo(b));
        queue = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 1, BufferCapacity = 0, Comparer = comparer });
        queue.EnqueueRange(Enumerable.Range(1, 8).Select(i => (i, i)).ToArray());
        draining = true;
        var destination = new (int, int)[8];
        var error = await Assert.That(() => queue.TryDequeueRange(destination)).Throws<InvalidOperationException>();
        await Assert.That(error?.Data["Bifrost.DequeuedCount"]).IsEqualTo(1);
        await Assert.That(destination[0]).IsEqualTo((1, 1));
        await Assert.That(queue.Count).IsEqualTo(7);
    }

    [Test]
    public async Task BatchEnqueueAndDequeue_PreserveMultisetConservationAcrossModes()
    {
        foreach (int buffer in new[] { 0, 16 })
        {
            var q = ConcurrentPriorityQueue<int, int>.Create(new()
            {
                StripeCount = 16,
                BufferCapacity = buffer,
            });

            const int total = 4096;
            var all = new (int Element, int Priority)[total];
            for (int i = 0; i < total; i++)
            {
                int key = ((i * 7919) + 104729) & 0xFFFF;
                all[i] = (i, key);
            }

            Parallel.For(0, total / 32, chunkIdx =>
            {
                q.EnqueueRange(all.AsSpan(chunkIdx * 32, 32));
            });

            await Assert.That(q.Count).IsEqualTo(total);

            var seen = new int[total];
            int drained = 0;
            var outBuf = new (int Element, int Priority)[24];
            ProcessBuffer(q, seen, ref drained, outBuf);

            await Assert.That(drained).IsEqualTo(total);
            await Assert.That(q.IsEmpty).IsTrue();
            await Assert.That(seen.All(c => c == 1)).IsTrue();
        }

        static void ProcessBuffer(
            ConcurrentPriorityQueue<int, int> q,
            int[] seen,
            ref int drained,
            (int Element, int Priority)[] outBuf)
        {
            while (true)
            {
                int got = q.TryDequeueRange(outBuf);
                if (got == 0)
                {
                    break;
                }

                for (int i = 0; i < got; i++)
                {
                    Interlocked.Increment(ref seen[outBuf[i].Element]);
                }

                drained += got;
            }
        }
    }

    [Test]
    public async Task BoundedBatchOperations_EnforceAtomicAndPrefixAdmissionAndRefundOnThrow()
    {
        int throwAt = -1;
        int calls = 0;
        var comparer = Comparer<int>.Create((a, b) =>
        {
            if (++calls == throwAt)
            {
                throw new InvalidOperationException("batch comparer fault");
            }

            return a.CompareTo(b);
        });

        var q = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            Capacity = 100,
            StripeCount = 4,
            BufferCapacity = 8,
            Comparer = comparer,
        });

        var batch60 = Enumerable.Range(0, 60).Select(i => (i, i)).ToArray();
        q.EnqueueRange(batch60);
        await Assert.That(q.Count).IsEqualTo(60);

        await Assert.That(() => q.EnqueueRange(batch60)).Throws<InvalidOperationException>();
        await Assert.That(q.Count).IsEqualTo(60);

        int partial = q.TryEnqueueRange(batch60);
        await Assert.That(partial).IsEqualTo(40);
        await Assert.That(q.Count).IsEqualTo(100);

        var drainBuf = new (int Element, int Priority)[50];
        int popped = q.TryDequeueRange(drainBuf);
        await Assert.That(popped).IsEqualTo(50);
        await Assert.That(q.Count).IsEqualTo(50);

        calls = 0;
        throwAt = 4;
        await Assert.That(() => q.TryEnqueueRange(batch60.AsSpan(0, 20))).Throws<InvalidOperationException>();
        throwAt = -1;

        int remainingRoom = 100 - q.Count;
        int fillRest = q.TryEnqueueRange(batch60.AsSpan(0, remainingRoom));
        await Assert.That(fillRest).IsEqualTo(remainingRoom);
        await Assert.That(q.Count).IsEqualTo(100);
        await Assert.That(q.TryEnqueue(-1, -1)).IsFalse();
    }
}
