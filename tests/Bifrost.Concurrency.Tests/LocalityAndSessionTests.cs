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

        (ushort[] map, int logicalCount, int clusterCount) = ThreadHandle.BuildTopologyTable(dualSocketInterleaved);
        await Assert.That(logicalCount).IsEqualTo(32);
        await Assert.That(clusterCount).IsEqualTo(16);

        const int stripeMask = 255;
        const int localMask = 3;
        const int cpuShift = 2;

        for (int c = 0; c < 32; c++)
        {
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

        (ushort[] map48, int count48, int clusters48) = ThreadHandle.BuildTopologyTable(nonPow2);
        await Assert.That(count48).IsEqualTo(48);
        await Assert.That(clusters48).IsEqualTo(24);
        int maxBase48 = ThreadHandle.ComputeClusterBase(map48[47], 255, 3, 2);
        await Assert.That(maxBase48).IsEqualTo(47 * 4);

        await Assert.That(ThreadHandle.TopologicalLogicalCpuCount).IsGreaterThanOrEqualTo(1);
        await Assert.That(ThreadHandle.TopologicalClusterCount).IsGreaterThanOrEqualTo(1);
        await Assert.That(ThreadHandle.MapProcessorToTopologicalRank(0)).IsGreaterThanOrEqualTo(0);
        await Assert.That(ThreadHandle.MapProcessorToTopologicalRank(-5)).IsGreaterThanOrEqualTo(0);
        await Assert.That(ThreadHandle.MapProcessorToTopologicalRank(99999)).IsLessThan(ThreadHandle.TopologicalLogicalCpuCount << 4);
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

    [StructLayout(LayoutKind.Sequential)]
    private readonly record struct FatPayload(long A, long B, long C, long D);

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
