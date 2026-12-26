// =============================================================================
// <copyright file="LocalityAndSessionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;
using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Verifies processor-locality-biased two-choice routing (<c>LocalityBias = true</c>) and caller-owned
/// <c>WorkerSession</c> operations for multiset conservation, bounded rank error, and uninitialized guards.
/// </summary>
public sealed class LocalityAndSessionTests
{
    [Test]
    public async Task LocalityModeEnabledAndWorkerSession_PreserveConservationAndBoundedRankQuality()
    {
        var q = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            StripeCount = 64,
            BufferCapacity = 16,
            LocalityMode = PriorityQueueLocalityMode.Enabled,
        });

        await Assert.That(q.LocalityMode).IsEqualTo(PriorityQueueLocalityMode.Enabled);
        await Assert.That(q.IsLocalityActive).IsTrue();
        await Assert.That(q.HasTopArena).IsTrue();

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
    public async Task ConcurrencyLevelSizing_ComputesFourXPowerOfTwoAndRejectsConflictWithStripeCount()
    {
        var q4 = ConcurrentPriorityQueue<int, int>.Create(new() { ConcurrencyLevel = 4 });
        await Assert.That(q4.StripeCount).IsEqualTo(16);
        await Assert.That(q4.BufferCapacity).IsEqualTo(8);
        await Assert.That(q4.LocalityMode).IsEqualTo(PriorityQueueLocalityMode.Auto);
        await Assert.That(q4.StripeAllocation).IsEqualTo(PriorityQueueStripeAllocation.Eager);

        var q6 = ConcurrentPriorityQueue<int, int>.Create(new() { ConcurrencyLevel = 6 });
        await Assert.That(q6.StripeCount).IsEqualTo(32);

        await Assert.That(() => ConcurrentPriorityQueue<int, int>.Create(new()
        {
            ConcurrencyLevel = 4,
            StripeCount = 16,
        })).Throws<ArgumentException>();

        await Assert.That(() => ConcurrentPriorityQueue<int, int>.Create(new() { ConcurrencyLevel = 0 }))
            .Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task LocalityModeAuto_ActivatesForMultiClusterAndDecaysForSingleClusterAndClear()
    {
        var q = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            StripeCount = 32,
            LocalityMode = PriorityQueueLocalityMode.Auto,
        });

        await Assert.That(q.IsLocalityActive).IsFalse();

        q.ObserveProducerClusterForTest(clusterIndex: 0, opCounter: 1);
        await Assert.That(q.IsLocalityActive).IsFalse();

        q.ObserveProducerClusterForTest(clusterIndex: 1, opCounter: 2);
        await Assert.That(q.IsLocalityActive).IsTrue();

        q.ObserveProducerClusterForTest(clusterIndex: 0, opCounter: 4096);
        await Assert.That(q.IsLocalityActive).IsTrue();

        q.ObserveProducerClusterForTest(clusterIndex: 0, opCounter: 8192);
        await Assert.That(q.IsLocalityActive).IsFalse();

        q.ObserveProducerClusterForTest(clusterIndex: 2, opCounter: 8193);
        await Assert.That(q.IsLocalityActive).IsTrue();

        q.Clear();
        await Assert.That(q.IsLocalityActive).IsFalse();
    }

    [Test]
    public async Task ReferenceTypePayload_UsesIndirectStorageAndReleasesReferencesOnPop()
    {
        var q = ConcurrentPriorityQueue<object, long>.Create(new() { StripeCount = 4 });
        await Assert.That(q.UsesIndirectPayload).IsTrue();

        var intQueue = ConcurrentPriorityQueue<int, long>.Create(new() { StripeCount = 4 });
        await Assert.That(intQueue.UsesIndirectPayload).IsFalse();

        WeakReference weak = EnqueueAndPopObject(q);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        await Assert.That(weak.IsAlive).IsFalse();
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference EnqueueAndPopObject(ConcurrentPriorityQueue<object, long> q)
    {
        var obj = new object();
        var weak = new WeakReference(obj);
        q.Enqueue(obj, 1L);
        q.TryDequeue(out _, out _);
        return weak;
    }

    [Test]
    public async Task WorkerSession_BatchStickyBoundedAndLazyPaths_ConserveAllItems()
    {
        var stickyLocal = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            StripeCount = 16,
            Stickiness = 4,
            LocalityMode = PriorityQueueLocalityMode.Enabled,
            Capacity = 128,
        });
        var session = stickyLocal.CreateSession();
        var batch = new (int, int)[64];
        for (int i = 0; i < batch.Length; i++)
        {
            batch[i] = (i, 64 - i);
        }

        session.EnqueueRange(batch);
        await Assert.That(stickyLocal.Count).IsEqualTo(64);
        var drained = new (int, int)[64];
        int totalPopped = 0;
        while (totalPopped < 64)
        {
            int n = session.TryDequeueRange(drained.AsSpan(totalPopped));
            await Assert.That(n).IsGreaterThan(0);
            totalPopped += n;
        }

        await Assert.That(stickyLocal.IsEmpty).IsTrue();
        Array.Sort(drained);
        Array.Sort(batch);
        await Assert.That(drained.SequenceEqual(batch)).IsTrue();

        var lazy = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            StripeCount = 16,
            StripeAllocation = PriorityQueueStripeAllocation.Lazy,
        });
        await Assert.That(lazy.HasTopArena).IsFalse();
        var lazySession = lazy.CreateSession();
        for (int i = 0; i < 100; i++)
        {
            lazySession.Enqueue(i, i);
        }

        var lazySeen = new int[100];
        int lazyCount = 0;
        while (lazySession.TryDequeue(out int elem, out int prio))
        {
            await Assert.That(elem).IsGreaterThanOrEqualTo(0);
            await Assert.That(elem).IsLessThan(100);
            await Assert.That(prio).IsEqualTo(elem);
            lazySeen[elem]++;
            lazyCount++;
        }

        await Assert.That(lazyCount).IsEqualTo(100);
        for (int i = 0; i < 100; i++)
        {
            await Assert.That(lazySeen[i]).IsEqualTo(1);
        }
    }

    [Test]
    public async Task DefaultUninitializedWorkerSession_ThrowsInvalidOperationException()
    {
        ConcurrentPriorityQueue<int, int>.WorkerSession uninit = default;
        await Assert.That(() => uninit.Enqueue(1, 1)).Throws<InvalidOperationException>();
        await Assert.That(() => uninit.TryDequeue(out _, out _)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task InternalTrustedRankKeepsZeroAllocationBufferedFastPath()
    {
        var queue = ConcurrentPriorityQueue<int, TrustedRank>.Create(new() { StripeCount = 1, BufferCapacity = 16 });
        for (int i = 0; i < 256; i++)
        {
            queue.Enqueue(i, new TrustedRank(i));
        }

        for (int i = 0; i < 512; i++)
        {
            queue.Enqueue(i, new TrustedRank(i));
            queue.TryDequeue(out _, out _);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 2048; i++)
        {
            queue.Enqueue(i, new TrustedRank(i & 63));
            queue.TryDequeue(out _, out _);
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
    }

    [Test]
    public async Task MarkedComparerFailureLeavesHeapIntact()
    {
        var q = ConcurrentPriorityQueue<int, MarkedRank>.Create(new() { StripeCount = 1, BufferCapacity = 0 });
        for (int i = 0; i < 21; i++)
        {
            q.Enqueue(i, new MarkedRank(i, i));
        }

        await Assert.That(() => q.Enqueue(-1, new MarkedRank(-1, -1))).Throws<ArithmeticException>();
        await Assert.That(q.ToArray().Select(pair => pair.Element).Order().SequenceEqual(Enumerable.Range(0, 21))).IsTrue();
    }

    [Test]
    public async Task ComparerCanSnapshotItsOwnStripe()
    {
        int seen = 0;
        ConcurrentPriorityQueue<int, int>? queue = null;
        var comparer = Comparer<int>.Create((a, b) =>
        {
            seen = queue?.ToArray().Length ?? 0;
            return a.CompareTo(b);
        });
        queue = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 1, Comparer = comparer });
        queue.Enqueue(1, 1);
        await Task.Run(() => queue.Enqueue(2, 2)).WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(seen).IsEqualTo(1);
    }

    [Test]
    public async Task TopologyTable_GroupsInterleavedDualSocketNumaAndHybridL2ClustersContiguously()
    {
        var dualSocketInterleaved = new ThreadHandle.CpuDescriptor[32];
        for (int c = 0; c < 32; c++)
        {
            int node = c & 1;
            int physCore = (c >> 1) & 7;
            int l3 = node * 10;
            int l2 = (node * 100) + physCore;
            dualSocketInterleaved[c] = new ThreadHandle.CpuDescriptor(c, node, node, l3, l2, physCore);
        }

        (ushort[] map, byte[] clusterMap, int logicalCount, int clusterCount) = ThreadHandle.BuildTopologyTableWithClusters(dualSocketInterleaved);
        await Assert.That(logicalCount).IsEqualTo(32);
        await Assert.That(clusterCount).IsEqualTo(2);

        const int stripeMask = 255;
        const int localMask = 3;
        const int cpuShift = 2;

        for (int c = 0; c < 32; c++)
        {
            await Assert.That((int)clusterMap[c]).IsEqualTo(c & 1);
            int clusterBase = ThreadHandle.ComputeClusterBase(map[c], stripeMask, localMask, cpuShift);
            if ((c & 1) == 0)
            {
                await Assert.That(clusterBase).IsLessThan(64);
            }
            else
            {
                await Assert.That(clusterBase).IsGreaterThanOrEqualTo(64);
                await Assert.That(clusterBase).IsLessThan(128);
            }
        }

        for (int core = 0; core < 8; core++)
        {
            int smt0 = core * 2;
            int smt1 = smt0 + 16;
            int base0 = ThreadHandle.ComputeClusterBase(map[smt0], stripeMask, localMask, cpuShift);
            int base1 = ThreadHandle.ComputeClusterBase(map[smt1], stripeMask, localMask, cpuShift);
            await Assert.That(Math.Abs(base1 - base0)).IsEqualTo(4);
        }

        var nonPow2 = new ThreadHandle.CpuDescriptor[48];
        for (int c = 0; c < 48; c++)
        {
            nonPow2[c] = new ThreadHandle.CpuDescriptor(c, c / 24, c / 24, c / 12, c / 2, c / 2);
        }

        (ushort[] map48, byte[] clustersMap48, int count48, int clusters48) = ThreadHandle.BuildTopologyTableWithClusters(nonPow2);
        await Assert.That(count48).IsEqualTo(48);
        await Assert.That(clusters48).IsEqualTo(4);
        await Assert.That((int)clustersMap48[0]).IsEqualTo(0);
        await Assert.That((int)clustersMap48[11]).IsEqualTo(0);
        await Assert.That((int)clustersMap48[12]).IsEqualTo(1);
        await Assert.That((int)clustersMap48[36]).IsEqualTo(3);
        int maxBase48 = ThreadHandle.ComputeClusterBase(map48[47], 255, 3, 2);
        await Assert.That(maxBase48).IsEqualTo(47 * 4);

        var singleSharedL3WithMultipleL2s = new ThreadHandle.CpuDescriptor[8];
        for (int c = 0; c < 8; c++)
        {
            singleSharedL3WithMultipleL2s[c] = new ThreadHandle.CpuDescriptor(
                CpuId: c,
                NumaNode: 0,
                SocketId: 0,
                L3ClusterId: 0,
                L2ClusterId: c >> 1,
                CoreId: c >> 1);
        }

        (_, byte[] singleL3Clusters, int singleL3Count, int singleL3ClusterCount) =
            ThreadHandle.BuildTopologyTableWithClusters(singleSharedL3WithMultipleL2s);
        await Assert.That(singleL3Count).IsEqualTo(8);
        await Assert.That(singleL3ClusterCount).IsEqualTo(1);
        for (int c = 0; c < 8; c++)
        {
            await Assert.That((int)singleL3Clusters[c]).IsEqualTo(0);
        }

        int config4Clusters64 = ThreadHandle.PackLocalityConfig(stripeCount: 64, clusterCount: 4, logicalCpuCount: 32);
        for (int cl = 0; cl < 4; cl++)
        {
            int resolvedBase = ThreadHandle.ResolveLocalBase(topoRank: cl << 7, clusterIndex: cl, mask: 63, config4Clusters64, out int resolvedMask);
            await Assert.That(resolvedMask).IsEqualTo(15);
            await Assert.That(resolvedBase).IsEqualTo(cl * 16);
        }

        await Assert.That(ThreadHandle.TopologicalLogicalCpuCount).IsGreaterThanOrEqualTo(1);
        await Assert.That(ThreadHandle.TopologicalClusterCount).IsGreaterThanOrEqualTo(1);
        await Assert.That(ThreadHandle.MapProcessorToTopologicalRank(0)).IsGreaterThanOrEqualTo(0);
        await Assert.That(ThreadHandle.MapProcessorToTopologicalRank(-5)).IsGreaterThanOrEqualTo(0);
        await Assert.That(ThreadHandle.MapProcessorToTopologicalRank(99999)).IsLessThan(ThreadHandle.TopologicalLogicalCpuCount << 4);
    }

    [Test]
    public async Task TargetedHotClusterLocality_DiscoversAndDrainsCrossClusterPrioritySkewPromptly()
    {
        const int stripeCount = 64;
        const int mask = stripeCount - 1;
        const int localMask = 15;
        var stripePriorities = new int[stripeCount];
        for (int s = 0; s < 16; s++)
        {
            stripePriorities[s] = 10 + s;
        }

        for (int s = 16; s < stripeCount; s++)
        {
            stripePriorities[s] = 10_000 + (s & 15);
        }

        ulong seed = 0x1234_5678_9ABC_DEF1UL;
        int hotClusterBase = -1;
        int stealBudget = 0;
        const int consumerLocalBase = 32;
        int remoteWins = 0;

        for (int op = 0; op < 128; op++)
        {
            ThreadHandle.SampleTargetedLocalityPair(
                ref seed,
                op,
                consumerLocalBase,
                mask,
                localMask,
                ref hotClusterBase,
                ref stealBudget,
                out int i,
                out int j,
                out bool probedRemote);
            int chosen = stripePriorities[i] <= stripePriorities[j] ? i : j;
            ThreadHandle.ObserveTargetedLocalityOutcome(
                chosen,
                j,
                consumerLocalBase,
                mask,
                localMask,
                probedRemote,
                ref hotClusterBase,
                ref stealBudget);
            if (chosen < 16)
            {
                remoteWins++;
                stripePriorities[chosen] += 20;
            }
        }

        await Assert.That(remoteWins).IsGreaterThan(40);
        await Assert.That(hotClusterBase).IsEqualTo(0);
        await Assert.That(stealBudget).IsGreaterThan(0);

        for (int s = 0; s < 16; s++)
        {
            stripePriorities[s] = 50_000 + s;
        }

        for (int op = 128; op < 160; op++)
        {
            ThreadHandle.SampleTargetedLocalityPair(
                ref seed,
                op,
                consumerLocalBase,
                mask,
                localMask,
                ref hotClusterBase,
                ref stealBudget,
                out int i,
                out int j,
                out bool probedRemote);
            int chosen = stripePriorities[i] <= stripePriorities[j] ? i : j;
            ThreadHandle.ObserveTargetedLocalityOutcome(
                chosen,
                j,
                consumerLocalBase,
                mask,
                localMask,
                probedRemote,
                ref hotClusterBase,
                ref stealBudget);
        }

        await Assert.That(stealBudget).IsEqualTo(0);
        await Assert.That(hotClusterBase).IsEqualTo(-1);
    }

    [Test]
    public async Task SplitIndirectStorage_HasZeroManagedPayloadReferencesInStripeEngineAndSupportsBatchRollbackAndClear()
    {
        await Assert.That(System.Runtime.CompilerServices.RuntimeHelpers.IsReferenceOrContainsReferences<(int Element, long Priority)>()).IsFalse();
        await Assert.That(System.Runtime.CompilerServices.RuntimeHelpers.IsReferenceOrContainsReferences<SubQueueBuffer<int, long>>()).IsFalse();

        var q = ConcurrentPriorityQueue<object, int>.Create(new()
        {
            StripeCount = 4,
            BufferCapacity = 8,
            Capacity = 512,
        });
        await Assert.That(q.UsesIndirectPayload).IsTrue();

        WeakReference[] clearRefs = EnqueueBatchAcrossMultipleChunksAndClear(q);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        for (int i = 0; i < clearRefs.Length; i++)
        {
            await Assert.That(clearRefs[i].IsAlive).IsFalse();
        }

        var items = new (string Element, int Priority)[200];
        for (int i = 0; i < items.Length; i++)
        {
            items[i] = ($"item-{i}", 200 - i);
        }

        var strQueue = ConcurrentPriorityQueue<string, int>.Create(new()
        {
            StripeCount = 8,
            BufferCapacity = 8,
        });
        strQueue.EnqueueRange(items);
        await Assert.That(strQueue.Count).IsEqualTo(200);

        var popped = new (string Element, int Priority)[200];
        int totalPopped = 0;
        while (totalPopped < items.Length)
        {
            int got = strQueue.TryDequeueRange(popped.AsSpan(totalPopped, Math.Min(24, items.Length - totalPopped)));
            await Assert.That(got).IsGreaterThan(0);
            totalPopped += got;
        }

        await Assert.That(strQueue.IsEmpty).IsTrue();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int i = 0; i < popped.Length; i++)
        {
            await Assert.That(seen.Add(popped[i].Element)).IsTrue();
        }

        bool failComparison = false;
        var throwingIndirect = ConcurrentPriorityQueue<string, int>.Create(new()
        {
            StripeCount = 1,
            BufferCapacity = 0,
            Capacity = 16,
            Comparer = Comparer<int>.Create((a, b) =>
            {
                if (failComparison)
                {
                    throw new InvalidOperationException("comparer boom");
                }

                return a.CompareTo(b);
            }),
        });

        throwingIndirect.EnqueueRange([("a", 10), ("b", 20), ("c", 30), ("d", 40)]);
        await Assert.That(throwingIndirect.Count).IsEqualTo(4);

        failComparison = true;
        await Assert.That(() => throwingIndirect.EnqueueRange([("e", 5), ("f", 6)])).Throws<InvalidOperationException>();
        await Assert.That(throwingIndirect.Count).IsEqualTo(4);
        await Assert.That(throwingIndirect.DebugBoundedCountForTest).IsEqualTo(4);

        int compareCalls = 0;
        var throwingBatchPop = ConcurrentPriorityQueue<string, int>.Create(new()
        {
            StripeCount = 1,
            BufferCapacity = 0,
            Comparer = Comparer<int>.Create((a, b) =>
            {
                if (++compareCalls > 12)
                {
                    throw new InvalidOperationException("pop boom");
                }

                return a.CompareTo(b);
            }),
        });

        for (int i = 0; i < 6; i++)
        {
            throwingBatchPop.Enqueue($"p-{i}", i);
        }

        var partialDest = new (string Element, int Priority)[6];
        InvalidOperationException? caught = null;
        try
        {
            throwingBatchPop.TryDequeueRange(partialDest);
        }
        catch (InvalidOperationException ex)
        {
            caught = ex;
        }

        await Assert.That(caught).IsNotNull();
        int prefixCount = (int)caught!.Data["Bifrost.DequeuedCount"]!;
        await Assert.That(prefixCount).IsGreaterThan(0);
        await Assert.That(prefixCount + throwingBatchPop.Count).IsEqualTo(6);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference[] EnqueueBatchAcrossMultipleChunksAndClear(ConcurrentPriorityQueue<object, int> q)
    {
        var batch = new (object Element, int Priority)[160];
        var refs = new WeakReference[160];
        for (int i = 0; i < batch.Length; i++)
        {
            var obj = new object();
            refs[i] = new WeakReference(obj);
            batch[i] = (obj, i);
        }

        q.EnqueueRange(batch);
        q.Clear();
        return refs;
    }

    [Test]
    public async Task UnrolledBranchlessDeletionSearch_MatchesOracleExactSequenceAndTieOrderAcrossPrimitiveTypes()
    {
        for (int cap = 1; cap <= 16; cap++)
        {
            VerifyDeletionSearchAgainstOracle(
                cap,
                [int.MaxValue, int.MinValue, 0, -1, 1, -1, 0, 42, 42, 42, -100, 7, 7, int.MinValue, int.MaxValue, 3, 3, 2, 5, 1],
                static i => i,
                Comparer<int>.Create(static (a, b) => a.CompareTo(b)));

            VerifyDeletionSearchAgainstOracle(
                cap,
                [0u, uint.MaxValue, 0x8000_0000u, 0x7FFF_FFFFu, 0x8000_0000u, 1u, 1u, 0xFFFF_FFFEu, 5u, 5u, 2u, 9u, 0u, 0x8000_0001u],
                static i => (uint)i,
                Comparer<uint>.Create(static (a, b) => a.CompareTo(b)));

            VerifyDeletionSearchAgainstOracle(
                cap,
                [0u, uint.MaxValue, 0x8000_0000u, 0x7FFF_FFFFu, 0x8000_0000u, 1u, 1u, 0xFFFF_FFFEu, 5u, 5u, 2u, 9u, 0u, 0x8000_0001u],
                static i => new FatPayload(i, i + 1, i + 2, i + 3),
                Comparer<uint>.Create(static (a, b) => a.CompareTo(b)));

            VerifyDeletionSearchAgainstOracle(
                cap,
                [long.MaxValue, long.MinValue, 0L, -1L, 1L, -1L, 0L, 99L, 99L, -99L, long.MinValue, 5L, 5L, 4L, 6L, 5L],
                static i => $"ref-{i}",
                Comparer<long>.Create(static (a, b) => a.CompareTo(b)));

            VerifyDeletionSearchAgainstOracle(
                cap,
                [0UL, ulong.MaxValue, 0x8000_0000_0000_0000UL, 0x7FFF_FFFF_FFFF_FFFFUL, 0x8000_0000_0000_0000UL, 7UL, 7UL, 3UL, 9UL, 0UL],
                static i => new FatPayload(i, i + 1, i + 2, i + 3),
                Comparer<ulong>.Create(static (a, b) => a.CompareTo(b)));
        }

        await Assert.That(ThreadHandle.TopologicalLogicalCpuCount).IsGreaterThanOrEqualTo(1);
    }

    private static void VerifyDeletionSearchAgainstOracle<TElement, TPriority>(
        int bufferCapacity,
        ReadOnlySpan<TPriority> priorities,
        Func<int, TElement> makeElement,
        IComparer<TPriority> nonSimdOracleComparer)
    {
        var simdStripe = new SubQueue<TElement, TPriority>(comparer: null, index: 0, occupancy: new ulong[16], bufferCapacity: bufferCapacity);
        var oracleStripe = new SubQueue<TElement, TPriority>(comparer: nonSimdOracleComparer, index: 0, occupancy: new ulong[16], bufferCapacity: bufferCapacity);

        int seq = 0;
        for (int r = 0; r < 3; r++)
        {
            for (int i = 0; i < priorities.Length; i++)
            {
                TElement el = makeElement(seq++);
                TPriority pr = priorities[i];
                if (!simdStripe.TryLockedPush(el, pr) || !oracleStripe.TryLockedPush(el, pr))
                {
                    throw new InvalidOperationException("Uncontended stripe push failed.");
                }

                if ((i & 3) == 2)
                {
                    SubQueuePopStatus s1 = simdStripe.TryLockedPop(out TElement? e1, out TPriority? p1);
                    SubQueuePopStatus s2 = oracleStripe.TryLockedPop(out TElement? e2, out TPriority? p2);
                    if (s1 != s2 || !EqualityComparer<TPriority>.Default.Equals(p1!, p2!) || !EqualityComparer<TElement>.Default.Equals(e1!, e2!))
                    {
                        throw new InvalidOperationException($"Mismatch during interleaved pop at cap={bufferCapacity}: ({e1}, {p1}) vs ({e2}, {p2}).");
                    }
                }
            }
        }

        while (true)
        {
            SubQueuePopStatus s1 = simdStripe.TryLockedPop(out TElement? e1, out TPriority? p1);
            SubQueuePopStatus s2 = oracleStripe.TryLockedPop(out TElement? e2, out TPriority? p2);
            if (s1 != s2)
            {
                throw new InvalidOperationException($"Drain status mismatch at cap={bufferCapacity}: {s1} vs {s2}.");
            }

            if (s1 == SubQueuePopStatus.Empty)
            {
                break;
            }

            if (!EqualityComparer<TPriority>.Default.Equals(p1!, p2!) || !EqualityComparer<TElement>.Default.Equals(e1!, e2!))
            {
                throw new InvalidOperationException($"Drain entry mismatch at cap={bufferCapacity}: ({e1}, {p1}) vs ({e2}, {p2}).");
            }
        }
    }

    [Test]
    public async Task OpportunisticDeletionFill_AndJointRefill_AvoidHeapAllocationOnMonotoneBursts()
    {
        var direct = new SubQueue<int, long>(
            comparer: null,
            index: 0,
            occupancy: new ulong[1],
            bufferCapacity: 8,
            enableJointRefill: true);

        for (int i = 0; i < 8; i++)
        {
            await Assert.That(direct.TryLockedPush(i, (i + 1) * 10L)).IsTrue();
        }

        await Assert.That(direct.DeletionCountForTest).IsEqualTo(8);
        await Assert.That(direct.InsertionCountForTest).IsEqualTo(0);
        await Assert.That(direct.HeapSize).IsEqualTo(0);
        await Assert.That(direct.IsHeapAllocatedForTest).IsFalse();
        await Assert.That(direct.DebugBufferFlushCountForTest).IsEqualTo(0L);

        for (int i = 8; i < 16; i++)
        {
            await Assert.That(direct.TryLockedPush(i, (i + 1) * 10L)).IsTrue();
        }

        await Assert.That(direct.DeletionCountForTest).IsEqualTo(8);
        await Assert.That(direct.InsertionCountForTest).IsEqualTo(8);
        await Assert.That(direct.IsHeapAllocatedForTest).IsFalse();

        for (int i = 0; i < 16; i++)
        {
            SubQueuePopStatus status = direct.TryLockedPop(out int elem, out long prio);
            await Assert.That(status).IsEqualTo(SubQueuePopStatus.Success);
            await Assert.That(elem).IsEqualTo(i);
            await Assert.That(prio).IsEqualTo((i + 1) * 10L);
        }

        await Assert.That(direct.DebugBufferFlushCountForTest).IsEqualTo(0L);
        await Assert.That(direct.DebugBufferRefillCountForTest).IsEqualTo(1L);
        await Assert.That(direct.IsHeapAllocatedForTest).IsFalse();

        var indirect = new SubQueue<string, long>(
            comparer: null,
            index: 0,
            occupancy: new ulong[1],
            bufferCapacity: 8,
            enableJointRefill: true);

        var batch = new (string Element, long Priority)[16];
        for (int i = 0; i < 16; i++)
        {
            batch[i] = ($"job-{i}", i >> 1);
        }

        await Assert.That(indirect.TryLockedPushBatch(batch, out int pushed)).IsTrue();
        await Assert.That(pushed).IsEqualTo(16);
        await Assert.That(indirect.DeletionCountForTest).IsEqualTo(8);
        await Assert.That(indirect.InsertionCountForTest).IsEqualTo(8);
        await Assert.That(indirect.IsHeapAllocatedForTest).IsFalse();

        var poppedBatch = new (string Element, long Priority)[16];
        int totalPopped = 0;
        SubQueuePopStatus batchStatus = indirect.TryLockedPopBatch(poppedBatch, hasUpperBound: false, upperBound: 0L, ref totalPopped);
        await Assert.That(batchStatus).IsEqualTo(SubQueuePopStatus.Success);
        await Assert.That(totalPopped).IsEqualTo(16);
        await Assert.That(indirect.IsHeapAllocatedForTest).IsFalse();
        await Assert.That(indirect.DebugBufferFlushCountForTest).IsEqualTo(0L);

        for (int i = 0; i < 16; i++)
        {
            await Assert.That(poppedBatch[i].Element).IsEqualTo($"job-{i}");
            await Assert.That(poppedBatch[i].Priority).IsEqualTo(i >> 1);
        }
    }

    [Test]
    public async Task Surrogate64TopSlot_EliminatesSeqlockSpinsAndZeroBoxesOnCompositePriority()
    {
        await Assert.That(TopSlot<SurrogateRank16>.UsesInline).IsTrue();
        await Assert.That(TopSlot<SurrogateRank16>.UsesAtomic64).IsFalse();
        await Assert.That(TopSlot<SurrogateRank16>.UsesSurrogate64).IsTrue();

        var twoStripe = ConcurrentPriorityQueue<int, SurrogateRank16>.Create(new()
        {
            StripeCount = 2,
            BufferCapacity = 8,
            LocalityMode = PriorityQueueLocalityMode.Disabled,
        });
        SubQueue<int, SurrogateRank16>[] stripes = twoStripe.SubQueuesForTest;
        await Assert.That(stripes[0].TryLockedPush(100, new SurrogateRank16(10L, 1L))).IsTrue();
        await Assert.That(stripes[1].TryLockedPush(200, new SurrogateRank16(50L, 2L))).IsTrue();
        stripes[0].DebugForceOddVersionForTest();

        bool popped = twoStripe.TryDequeue(out int chosenElem, out SurrogateRank16 chosenRank);
        await Assert.That(popped).IsTrue();
        await Assert.That(chosenElem).IsEqualTo(200);
        await Assert.That(chosenRank).IsEqualTo(new SurrogateRank16(50L, 2L));

        var benchQueue = ConcurrentPriorityQueue<int, SurrogateRank16>.Create(new()
        {
            StripeCount = 4,
            LocalityMode = PriorityQueueLocalityMode.Disabled,
        });
        for (int i = 0; i < 1400; i++)
        {
            benchQueue.Enqueue(i, new SurrogateRank16(i, i));
        }

        for (int i = 0; i < 700; i++)
        {
            benchQueue.TryDequeue(out _, out _);
        }

        for (int i = 0; i < 2048; i++)
        {
            benchQueue.Enqueue(i, new SurrogateRank16(1_400L + i, 1_400L + i));
            benchQueue.TryDequeue(out _, out _);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 2048; i++)
        {
            benchQueue.Enqueue(i, new SurrogateRank16(4_096L + i, 4_096L + i));
            benchQueue.TryDequeue(out _, out _);
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
    }

    [Test]
    public async Task JointRefillAndDepthAdaptiveBuffering_PreserveExactOrderAndWidenAtDeepHeapThreshold()
    {
        var adaptiveStripe = new SubQueue<string, int>(
            comparer: null,
            index: 0,
            occupancy: new ulong[1],
            bufferCapacity: 8,
            adaptiveBufferCapacity: true,
            enableJointRefill: true);
        await Assert.That(adaptiveStripe.EffectiveBufferCapacityForTest).IsEqualTo(8);

        WeakReference[] weakRefs = PopulateAdaptiveStripeWithDuplicates(adaptiveStripe, count: 2120);
        await Assert.That(adaptiveStripe.HeapSize).IsGreaterThanOrEqualTo(StripeStorage<int, int>.AdaptiveBufferHeapThreshold);
        await Assert.That(adaptiveStripe.EffectiveBufferCapacityForTest).IsEqualTo(16);

        var drained = new List<int>(2136);
        while (adaptiveStripe.DeletionCountForTest > 1)
        {
            await Assert.That(adaptiveStripe.TryLockedPop(out _, out int pr)).IsEqualTo(SubQueuePopStatus.Success);
            drained.Add(pr);
        }

        await Assert.That(adaptiveStripe.TryLockedPop(out _, out int triggerPrio)).IsEqualTo(SubQueuePopStatus.Success);
        drained.Add(triggerPrio);
        await Assert.That(adaptiveStripe.DeletionCountForTest).IsEqualTo(16);

        while (adaptiveStripe.HeapSize >= StripeStorage<int, int>.AdaptiveBufferHeapThreshold)
        {
            await Assert.That(adaptiveStripe.TryLockedPop(out _, out int pr)).IsEqualTo(SubQueuePopStatus.Success);
            drained.Add(pr);
        }

        await Assert.That(adaptiveStripe.EffectiveBufferCapacityForTest).IsEqualTo(8);
        for (int extra = 0; extra < 16; extra++)
        {
            int p = (extra & 1) == 0 ? -100 + extra : 1_000 + extra;
            await Assert.That(adaptiveStripe.TryLockedPush($"late-{extra}", p)).IsTrue();
        }

        var tailPriorities = new List<int>();
        while (adaptiveStripe.TryLockedPop(out _, out int remPrio) == SubQueuePopStatus.Success)
        {
            tailPriorities.Add(remPrio);
        }

        await Assert.That(drained.Count + tailPriorities.Count).IsEqualTo(2136);
        for (int i = 1; i < tailPriorities.Count; i++)
        {
            await Assert.That(tailPriorities[i]).IsGreaterThanOrEqualTo(tailPriorities[i - 1]);
        }

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        for (int i = 0; i < weakRefs.Length; i++)
        {
            await Assert.That(weakRefs[i].IsAlive).IsFalse();
        }

        var defaultQueue = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 4 });
        var pinnedQueue = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 4, BufferCapacity = 8 });
        await Assert.That(defaultQueue.BufferCapacity).IsEqualTo(8);
        await Assert.That(pinnedQueue.BufferCapacity).IsEqualTo(8);

        SubQueue<int, int> defaultStripe0 = defaultQueue.SubQueuesForTest[0];
        SubQueue<int, int> pinnedStripe0 = pinnedQueue.SubQueuesForTest[0];
        for (int i = 0; i < 2120; i++)
        {
            await Assert.That(defaultStripe0.TryLockedPush(i, i)).IsTrue();
            await Assert.That(pinnedStripe0.TryLockedPush(i, i)).IsTrue();
        }

        await Assert.That(defaultStripe0.EffectiveBufferCapacityForTest).IsEqualTo(16);
        await Assert.That(pinnedStripe0.EffectiveBufferCapacityForTest).IsEqualTo(8);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference[] PopulateAdaptiveStripeWithDuplicates(SubQueue<string, int> stripe, int count)
    {
        var rng = new Random(0xA11CE);
        var refs = new WeakReference[count];
        for (int i = 0; i < count; i++)
        {
            string payload = "item-" + i.ToString();
            refs[i] = new WeakReference(payload);
            int prio = rng.Next(0, 32);
            stripe.TryLockedPush(payload, prio);
        }

        return refs;
    }

    [StructLayout(LayoutKind.Sequential)]
    private readonly record struct FatPayload(long A, long B, long C, long D);

    private readonly record struct SurrogateRank16(long Deadline, long Tie)
        : IComparable<SurrogateRank16>,
          ITrustedNonThrowingComparable,
          ITopSurrogateEncoder<SurrogateRank16>
    {
        TopSurrogateFunc<SurrogateRank16> ITopSurrogateEncoder<SurrogateRank16>.SurrogateEncoder
            => EncodeStatic;

        public int CompareTo(SurrogateRank16 other)
        {
            int c = this.Deadline.CompareTo(other.Deadline);
            return c != 0 ? c : this.Tie.CompareTo(other.Tie);
        }

        private static ulong EncodeStatic(in SurrogateRank16 value)
        {
            ulong hi = ((ulong)value.Deadline ^ 0x8000_0000_0000_0000UL) >> 12;
            ulong lo = value.Tie <= 0L ? 0UL : value.Tie >= 0xFFFL ? 0xFFFUL : (ulong)value.Tie;
            return (hi << 12) | lo;
        }
    }

    private readonly record struct TrustedRank(int Value) : IComparable<TrustedRank>, ITrustedNonThrowingComparable
    {
        public int CompareTo(TrustedRank other) => this.Value.CompareTo(other.Value);
    }

    [NonThrowingComparable]
    private readonly record struct MarkedRank(long Deadline, int Sequence) : IComparable<MarkedRank>
    {
        public int CompareTo(MarkedRank other)
        {
            if (Deadline == -1 && other.Deadline == 1)
            {
                return Math.Sign(double.NaN);
            }

            int c = Deadline.CompareTo(other.Deadline);
            return c != 0 ? c : Sequence.CompareTo(other.Sequence);
        }
    }
}
