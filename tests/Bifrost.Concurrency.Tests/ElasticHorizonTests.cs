// =============================================================================
// <copyright file="ElasticHorizonTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Numerics;
using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Verifies the Elastic Active-Stripe Horizon: default sizing bounds, contention-driven doubling,
/// calm-window contraction without stranding upper-stripe items, tight low-load rank quality,
/// lazy/bounded compatibility, and high-concurrency multiset conservation.
/// </summary>
public sealed class ElasticHorizonTests
{
    [Test]
    public async Task DefaultAndFixedSizing_ExposeExpectedStripeAndMaxStripeCounts()
    {
        var defaultQueue = new ConcurrentPriorityQueue<int, int>();
        int expectedMax = Math.Clamp(
            (int)BitOperations.RoundUpToPowerOf2((uint)(4 * Math.Max(1, Environment.ProcessorCount))),
            4,
            1024);
        int expectedInitial = Math.Min(16, expectedMax);

        await Assert.That(defaultQueue.MaxStripeCount).IsEqualTo(expectedMax);
        await Assert.That(defaultQueue.StripeCount).IsEqualTo(expectedInitial);
        await Assert.That(defaultQueue.HasTopArena).IsTrue();
        await Assert.That(defaultQueue.IsElasticForTest).IsEqualTo(expectedMax > expectedInitial);

        var fixedByConcurrency = ConcurrentPriorityQueue<int, int>.Create(new() { ConcurrencyLevel = 6 });
        await Assert.That(fixedByConcurrency.StripeCount).IsEqualTo(32);
        await Assert.That(fixedByConcurrency.MaxStripeCount).IsEqualTo(32);
        await Assert.That(fixedByConcurrency.IsElasticForTest).IsFalse();

        var fixedByStripe = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 16 });
        await Assert.That(fixedByStripe.StripeCount).IsEqualTo(16);
        await Assert.That(fixedByStripe.MaxStripeCount).IsEqualTo(16);
        await Assert.That(fixedByStripe.IsElasticForTest).IsFalse();

        var elastic = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(4, 256);
        await Assert.That(elastic.IsElasticForTest).IsTrue();
        await Assert.That(elastic.StripeCount).IsEqualTo(4);
        await Assert.That(elastic.DequeueStripeCountForTest).IsEqualTo(4);
        await Assert.That(elastic.MaterializedStripeCountForTest).IsEqualTo(4);
        await Assert.That(elastic.MaxStripeCount).IsEqualTo(256);
        await Assert.That(elastic.HasTopArena).IsTrue();
        for (int i = 0; i < 4; i++)
        {
            await Assert.That(elastic.SubQueuesForTest[i]).IsNotNull();
        }

        for (int i = 4; i < 256; i++)
        {
            await Assert.That(elastic.SubQueuesForTest[i]).IsNull();
        }
    }

    [Test]
    public async Task ElasticExpansion_DoublesHorizonOnContentionUpToMaxAndMaterializesStripesWithArena()
    {
        var q = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(4, 512);

        await Assert.That(q.TryDequeue(out _, out _)).IsFalse();
        await Assert.That(q.DebugLastFalseScanEmptyObservationsForTest).IsEqualTo(4);

        int expected = 4;
        while (expected < 512)
        {
            q.RecordElasticContentionForTest(32);
            expected <<= 1;
            await Assert.That(q.StripeCount).IsEqualTo(expected);
            await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(expected);
            await Assert.That(q.MaterializedStripeCountForTest).IsEqualTo(expected);
        }

        q.RecordElasticContentionForTest(128);
        await Assert.That(q.StripeCount).IsEqualTo(512);
        await Assert.That(q.MaxStripeCount).IsEqualTo(512);

        for (int i = 0; i < 512; i++)
        {
            await Assert.That(q.SubQueuesForTest[i]).IsNotNull();
        }

        const int itemCount = 1024;
        for (int i = 0; i < itemCount; i++)
        {
            q.Enqueue(i, itemCount - i);
        }

        await Assert.That(q.Count).IsEqualTo(itemCount);
        var seen = new bool[itemCount];
        int popped = 0;
        while (q.TryDequeue(out int elem, out int prio))
        {
            await Assert.That(prio).IsEqualTo(itemCount - elem);
            await Assert.That(seen[elem]).IsFalse();
            seen[elem] = true;
            popped++;
        }

        await Assert.That(popped).IsEqualTo(itemCount);
        await Assert.That(q.DebugLastFalseScanEmptyObservationsForTest).IsEqualTo(512);
    }

    [Test]
    public async Task ElasticContraction_HalvesEnqueueHorizonAfterCalmWindowsAndNeverStrandsUpperItems()
    {
        var q = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(4, 64);
        q.RecordElasticContentionForTest(32 * 4);
        await Assert.That(q.StripeCount).IsEqualTo(64);
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(64);

        const int total = 512;
        for (int i = 0; i < total; i++)
        {
            q.Enqueue(i, i);
        }

        bool anyUpperOccupied = false;
        for (int i = 32; i < 64; i++)
        {
            if (!(q.SubQueuesForTest[i].VolatileCount > 0))
            {
                continue;
            }

            anyUpperOccupied = true;
            break;
        }

        await Assert.That(anyUpperOccupied).IsTrue();

        for (int w = 0; w < 4; w++)
        {
            q.TickElasticWindowForTest();
        }

        await Assert.That(q.StripeCount).IsEqualTo(32);
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(64);

        for (int w = 0; w < 4; w++)
        {
            q.TickElasticWindowForTest();
        }

        await Assert.That(q.StripeCount).IsEqualTo(16);
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(64);

        var seen = new bool[total];
        int drained = 0;
        while (q.TryDequeue(out int elem, out int prio))
        {
            await Assert.That(elem).IsEqualTo(prio);
            await Assert.That(seen[elem]).IsFalse();
            seen[elem] = true;
            drained++;
        }

        await Assert.That(drained).IsEqualTo(total);
        await Assert.That(q.IsEmpty).IsTrue();
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(16);

        for (int w = 0; w < 12; w++)
        {
            q.TickElasticWindowForTest();
        }

        await Assert.That(q.StripeCount).IsEqualTo(4);
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(4);
    }

    [Test]
    public async Task ElasticContraction_UpperStripeItemAfterHorizonNarrowed_RemainsVisibleAndDequeuable()
    {
        var q = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(4, 64);
        q.RecordElasticContentionForTest(32 * 4);
        await Assert.That(q.StripeCount).IsEqualTo(64);

        for (int w = 0; w < 16; w++)
        {
            q.TickElasticWindowForTest();
        }

        await Assert.That(q.StripeCount).IsEqualTo(4);
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(4);

        bool pushed = q.SubQueuesForTest[55].TryLockedPush(777, 1);
        await Assert.That(pushed).IsTrue();

        await Assert.That(q.IsEmpty).IsFalse();
        await Assert.That(q.Count).IsEqualTo(1);
        await Assert.That(q.ToArray()).Contains((777, 1));
        await Assert.That(q.TryPeekBestObserved(out int peekElem, out int peekPrio)).IsTrue();
        await Assert.That(peekElem).IsEqualTo(777);
        await Assert.That(peekPrio).IsEqualTo(1);

        await Assert.That(q.TryDequeue(out int deqElem, out int deqPrio)).IsTrue();
        await Assert.That(deqElem).IsEqualTo(777);
        await Assert.That(deqPrio).IsEqualTo(1);
        await Assert.That(q.IsEmpty).IsTrue();
    }

    [Test]
    public async Task ElasticClear_ResetsActiveHorizonToInitialWhilePreservingMaterializedStripes()
    {
        var q = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(4, 128);
        q.RecordElasticContentionForTest(32 * 5);
        await Assert.That(q.StripeCount).IsEqualTo(128);
        await Assert.That(q.MaterializedStripeCountForTest).IsEqualTo(128);

        for (int i = 0; i < 200; i++)
        {
            q.Enqueue(i, i);
        }

        q.Clear();

        await Assert.That(q.IsEmpty).IsTrue();
        await Assert.That(q.Count).IsEqualTo(0);
        await Assert.That(q.StripeCount).IsEqualTo(4);
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(4);
        await Assert.That(q.MaterializedStripeCountForTest).IsEqualTo(128);
    }

    [Test]
    public async Task ElasticLightLoad_PreservesTightInitialRankErrorBoundInsteadOfMaxStripeRankError()
    {
        const int population = 10_000;
        var q = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(4, 256);

        int[] shuffled = new int[population];
        for (int i = 0; i < population; i++)
        {
            shuffled[i] = i;
        }

        var rng = new Random(0xC0FFEE);
        for (int i = population - 1; i > 0; i--)
        {
            int j = rng.Next(i + 1);
            (shuffled[i], shuffled[j]) = (shuffled[j], shuffled[i]);
        }

        for (int i = 0; i < population; i++)
        {
            q.Enqueue(shuffled[i], shuffled[i]);
        }

        await Assert.That(q.StripeCount).IsEqualTo(4);
        await Assert.That(q.MaterializedStripeCountForTest).IsEqualTo(4);

        var bit = new FenwickTree(population);
        for (int p = 0; p < population; p++)
        {
            bit.Add(p, 1);
        }

        long rankSum = 0;
        int popped = 0;
        while (q.TryDequeue(out _, out int prio))
        {
            rankSum += bit.PrefixSum(prio - 1);
            bit.Add(prio, -1);
            popped++;
        }

        double meanRank = (double)rankSum / popped;
        double initialBound = 2.0 * (5.0 / 6.0) * 4.0;

        await Assert.That(popped).IsEqualTo(population);
        await Assert.That(meanRank).IsLessThanOrEqualTo(initialBound);
    }

    [Test]
    public async Task ElasticLazyBoundedSticky_ExpandsContractsAndConservesElements()
    {
        var q = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(
            4,
            64,
            new ConcurrentPriorityQueueOptions<int>
            {
                Capacity = 400,
                Stickiness = 2,
                StripeAllocation = PriorityQueueStripeAllocation.Lazy,
                LocalityMode = PriorityQueueLocalityMode.Enabled,
            });

        await Assert.That(q.StripeAllocation).IsEqualTo(PriorityQueueStripeAllocation.Lazy);
        await Assert.That(q.HasTopArena).IsFalse();
        await Assert.That(q.StripeCount).IsEqualTo(4);

        var session = q.CreateSession();
        for (int i = 0; i < 100; i++)
        {
            await Assert.That(session.TryEnqueue(i, i)).IsTrue();
        }

        q.RecordElasticContentionForTest(32 * 3);
        await Assert.That(q.StripeCount).IsEqualTo(32);

        for (int i = 100; i < 400; i++)
        {
            await Assert.That(session.TryEnqueue(i, i)).IsTrue();
        }

        await Assert.That(session.TryEnqueue(999, 999)).IsFalse();
        await Assert.That(q.Count).IsEqualTo(400);

        for (int w = 0; w < 8; w++)
        {
            q.TickElasticWindowForTest();
        }

        await Assert.That(q.StripeCount).IsEqualTo(8);

        var seen = new bool[400];
        int popped = 0;
        while (session.TryDequeue(out int elem, out int prio))
        {
            await Assert.That(elem).IsEqualTo(prio);
            await Assert.That(seen[elem]).IsFalse();
            seen[elem] = true;
            popped++;
        }

        await Assert.That(popped).IsEqualTo(400);
        await Assert.That(q.IsEmpty).IsTrue();
        await Assert.That(q.DequeueStripeCountForTest).IsEqualTo(8);
    }

    [Test]
    public async Task ElasticHighConcurrencyStress_ExpandsUnderContentionAndConservesAllItems()
    {
        var q = ConcurrentPriorityQueue<int, int>.CreateElasticForTest(
            4,
            256,
            new ConcurrentPriorityQueueOptions<int>
            {
                LocalityMode = PriorityQueueLocalityMode.Enabled,
            });

        const int producerCount = 12;
        const int consumerCount = 4;
        const int itemsPerProducer = 2000;
        const int totalItems = producerCount * itemsPerProducer;

        var seen = new int[totalItems];
        int consumed = 0;
        using var startGate = new ManualResetEventSlim(false);
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        Task[] producers = new Task[producerCount];
        for (int p = 0; p < producerCount; p++)
        {
            int workerId = p;
            producers[p] = Task.Run(() =>
            {
                HandleWait(q, startGate, workerId);
            });
        }

        Task[] consumers = new Task[consumerCount];
        for (int c = 0; c < consumerCount; c++)
        {
            int consumerId = c;
            consumers[c] = Task.Run(() =>
            {
                startGate.Wait();
                var session = q.CreateSession();
                var batch = new (int Element, int Priority)[8];
                while (Volatile.Read(ref consumed) < totalItems && !watchdog.IsCancellationRequested)
                {
                    if ((consumerId & 1) == 0)
                    {
                        int got = session.TryDequeueRange(batch);
                        for (int i = 0; i < got; i++)
                        {
                            Interlocked.Increment(ref seen[batch[i].Element]);
                        }

                        if (got > 0)
                        {
                            Interlocked.Add(ref consumed, got);
                        }
                        else
                        {
                            Thread.Yield();
                        }
                    }
                    else if (q.TryDequeue(out int elem, out _))
                    {
                        Interlocked.Increment(ref seen[elem]);
                        Interlocked.Increment(ref consumed);
                    }
                    else
                    {
                        Thread.Yield();
                    }
                }
            });
        }

        startGate.Set();
        await Task.WhenAll(producers);
        await Task.WhenAll(consumers);

        await Assert.That(watchdog.IsCancellationRequested).IsFalse();
        await Assert.That(q.IsEmpty).IsTrue();
        await Assert.That(q.Count).IsEqualTo(0);
        for (int i = 0; i < totalItems; i++)
        {
            await Assert.That(seen[i]).IsEqualTo(1);
        }

        static void HandleWait(ConcurrentPriorityQueue<int, int> q, ManualResetEventSlim startGate, int workerId)
        {
            startGate.Wait();
            int baseId = workerId * itemsPerProducer;
            if ((workerId & 1) == 0)
            {
                HandleCreateSession(q, baseId);
            }
            else
            {
                for (int i = 0; i < itemsPerProducer; i++)
                {
                    int id = baseId + i;
                    q.Enqueue(id, id ^ 0x5A5);
                }
            }

            static void HandleCreateSession(ConcurrentPriorityQueue<int, int> q, int baseId)
            {
                var session = q.CreateSession();
                var batch = new (int Element, int Priority)[8];
                int offset = 0;
                while (offset < itemsPerProducer)
                {
                    if ((offset & 31) == 0 && offset + batch.Length <= itemsPerProducer)
                    {
                        ProcessSession(baseId, ref session, batch, ref offset);
                    }
                    else
                    {
                        int id = baseId + offset;
                        session.Enqueue(id, id ^ 0x5A5);
                        offset++;
                    }
                }

                static void ProcessSession(
                    int baseId,
                    ref ConcurrentPriorityQueue<int, int>.WorkerSession session,
                    (int Element, int Priority)[] batch,
                    ref int offset)
                {
                    for (int b = 0; b < batch.Length; b++)
                    {
                        int id = baseId + offset + b;
                        batch[b] = (id, id ^ 0x5A5);
                    }

                    session.EnqueueRange(batch);
                    offset += batch.Length;
                }
            }
        }
    }

    private sealed class FenwickTree(int size)
    {
        private readonly int[] _tree = new int[size + 1];

        public void Add(int index, int delta)
        {
            for (int i = index + 1; i < _tree.Length; i += i & -i)
            {
                _tree[i] += delta;
            }
        }

        public int PrefixSum(int index)
        {
            if (index < 0)
            {
                return 0;
            }

            int sum = 0;
            for (int i = index + 1; i > 0; i -= i & -i)
            {
                sum += _tree[i];
            }

            return sum;
        }
    }
}
