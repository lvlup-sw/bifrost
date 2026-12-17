// =============================================================================
// <copyright file="LocalityAndSessionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Verifies processor-locality-biased two-choice routing (<c>LocalityBias = true</c>) and caller-owned
/// <c>WorkerSession</c> operations for multiset conservation, bounded rank error, and uninitialized guards.
/// </summary>
public sealed class LocalityAndSessionTests
{
    [Test]
    public async Task LocalityBiasAndWorkerSession_PreserveConservationAndBoundedRankQuality()
    {
        var q = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            SubQueueCount = 64,
            BufferCapacity = 16,
            LocalityBias = true,
        });

        await Assert.That(q.LocalityBias).IsTrue();

        const int total = 4096;
        Parallel.For(0, 8, workerId =>
        {
            var session = q.CreateSession();
            int start = workerId * (total / 8);
            int end = start + (total / 8);
            for (int i = start; i < end; i++)
            {
                session.Enqueue(i, i);
            }
        });

        await Assert.That(q.Count).IsEqualTo(total);

        var sessionDrain = q.CreateSession();
        var seen = new bool[total];
        int count = 0;
        long inversions = 0;
        int prev = -1;
        while (sessionDrain.TryDequeue(out int elem, out int prio))
        {
            await Assert.That(elem).IsEqualTo(prio);
            await Assert.That(seen[elem]).IsFalse();
            seen[elem] = true;
            if (prio < prev)
            {
                inversions++;
            }

            prev = prio;
            count++;
        }

        await Assert.That(count).IsEqualTo(total);
        await Assert.That(q.IsEmpty).IsTrue();
        await Assert.That(inversions).IsLessThan(total);
    }

    [Test]
    public async Task DefaultUninitializedWorkerSession_ThrowsInvalidOperationException()
    {
        ConcurrentPriorityQueue<int, int>.WorkerSession uninit = default;
        await Assert.That(() => uninit.Enqueue(1, 1)).Throws<InvalidOperationException>();
        await Assert.That(() => uninit.TryDequeue(out _, out _)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task NonThrowingComparableAttribute_UnlocksZeroAllocationBufferedFastPath()
    {
        var q = ConcurrentPriorityQueue<int, SampleTrustedRank>.Create(new()
        {
            SubQueueCount = 4,
            BufferCapacity = 16,
        });

        for (int i = 0; i < 256; i++)
        {
            q.Enqueue(i, new SampleTrustedRank(i * 3L, i));
        }

        for (int w = 0; w < 512; w++)
        {
            q.Enqueue(w, new SampleTrustedRank(w, w));
            q.TryDequeue(out _, out _);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 2048; i++)
        {
            q.Enqueue(i, new SampleTrustedRank(i & 63, i));
            q.TryDequeue(out _, out _);
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        await Assert.That(after - before).IsEqualTo(0L);
    }

    [NonThrowingComparable]
    private readonly record struct SampleTrustedRank(long Deadline, int Sequence) : IComparable<SampleTrustedRank>
    {
        public int CompareTo(SampleTrustedRank other)
        {
            int c = Deadline.CompareTo(other.Deadline);
            return c != 0 ? c : Sequence.CompareTo(other.Sequence);
        }
    }
}
