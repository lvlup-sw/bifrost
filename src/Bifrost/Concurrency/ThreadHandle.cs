// =============================================================================
// <copyright file="ThreadHandle.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Per-thread state object used by the MultiQueue priority queue for random
/// sub-queue selection. Carries an inline <c>SplitMix64</c> random number
/// generator, hardware LLC/NUMA topology mapping, targeted cross-cluster
/// stealing hints, and contention-adaptive stickiness state.
/// </summary>
internal sealed class ThreadHandle
{
    private const int LocalityUseClusterBit = 1 << 24;
    private const int MaxAdaptiveShift = 2;
    private const int AdaptiveRampStreakThreshold = 2;
    private const int AdaptiveCalmPeriodsToDecay = 4;

    internal readonly record struct CpuDescriptor(
        int CpuId,
        int NumaNode,
        int SocketId,
        int L3ClusterId,
        int L2ClusterId,
        int CoreId);

    internal struct AdaptiveStickinessState
    {
        internal byte EnqShift;
        internal byte EnqStreak;
        internal byte EnqCalmPeriods;
        internal byte DeqShift;
        internal byte DeqStreak;
        internal byte DeqCalmPeriods;
    }

    private static readonly TopologyTable s_topology = DiscoverHardwareTopology();

    [ThreadStatic]
    private static ThreadHandle? t_current;

    private ulong _seed;
    private int _topoRank;
    private int _clusterIndex;
    private int _ops;
    private int _windowOps;

    private int _stuckEnqIndex;
    private int _stuckEnqMask;
    private int _stuckEnqRemaining;
    private int _stuckDeqI;
    private int _stuckDeqJ;
    private int _stuckDeqMask;
    private int _stuckDeqRemaining;

    private int _hotClusterBase = -1;
    private int _stealBudget;
    private AdaptiveStickinessState _adaptive;

    private ThreadHandle()
    {
        _seed = unchecked((ulong)Random.Shared.NextInt64()) | 1UL;
        int cpu = Thread.GetCurrentProcessorId();
        _topoRank = MapProcessorToTopologicalRank(cpu);
        _clusterIndex = MapProcessorToClusterIndex(cpu);
    }

    private ThreadHandle(ulong s0, ulong s1, ulong s2, ulong s3)
    {
        _seed = (s0 ^ BitOperations.RotateLeft(s1, 17) ^ BitOperations.RotateLeft(s2, 33) ^ BitOperations.RotateLeft(s3, 49)) | 1UL;
        int cpu = Thread.GetCurrentProcessorId();
        _topoRank = MapProcessorToTopologicalRank(cpu);
        _clusterIndex = MapProcessorToClusterIndex(cpu);
    }

    internal static int TopologicalLogicalCpuCount => s_topology.LogicalCpuCount;

    internal static int TopologicalClusterCount => s_topology.ClusterCount;

    /// <summary>Gets the calling thread's handle, lazily creating one on first access.</summary>
    internal static ThreadHandle Current
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => t_current ?? CreateCurrent();
    }

    internal ref ulong SeedRef => ref _seed;

    internal ref int HotClusterBaseRef => ref _hotClusterBase;

    internal ref int StealBudgetRef => ref _stealBudget;

    internal bool HasActiveAdaptiveEnqueue
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => (_adaptive.EnqShift | _adaptive.EnqStreak) != 0;
    }

    internal bool HasActiveAdaptiveDequeue
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => (_adaptive.DeqShift | _adaptive.DeqStreak) != 0;
    }

    internal int CurrentAdaptiveEnqueueStickinessForTest => 1 << _adaptive.EnqShift;

    internal int CurrentAdaptiveDequeueStickinessForTest => 1 << _adaptive.DeqShift;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ThreadHandle CreateCurrent() => t_current = new ThreadHandle();

    /// <summary>Creates a handle with explicit seed state for deterministic testing.</summary>
    internal static ThreadHandle CreateForTesting(ulong s0, ulong s1, ulong s2, ulong s3)
        => new ThreadHandle(s0, s1, s2, s3);

    /// <summary>Advances the SplitMix64 generator and returns the next 64-bit output.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong AdvanceSeed(ref ulong seed)
    {
        ulong z = unchecked(seed += 0x9E3779B97F4A7C15UL);
        z = unchecked((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL);
        z = unchecked((z ^ (z >> 27)) * 0x94D049BB133111EBUL);
        return z ^ (z >> 31);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ulong NextUInt64() => AdvanceSeed(ref _seed);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int NextThirdDistinct(ref ulong seed, int mask, int excludedA, int excludedB)
    {
        ulong raw = AdvanceSeed(ref seed);
        int u = (int)(((raw >> 16) * (ulong)(uint)(mask - 1)) >> 48);
        int lo = Math.Min(excludedA, excludedB);
        int hi = Math.Max(excludedA, excludedB);
        int k = u + (u >= lo ? 1 : 0);
        if (k >= hi)
        {
            k++;
        }

        return k;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int MapProcessorToTopologicalRank(int processorId)
    {
        ushort[] map = s_topology.CpuToTopologicalRank;
        if ((uint)processorId < (uint)map.Length)
        {
            return map[processorId];
        }

        int len = map.Length;
        int wrapped = ((processorId % len) + len) % len;
        return map[wrapped];
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int MapProcessorToClusterIndex(int processorId)
    {
        byte[] map = s_topology.CpuToClusterIndex;
        if ((uint)processorId < (uint)map.Length)
        {
            return map[processorId];
        }

        int len = map.Length;
        int wrapped = ((processorId % len) + len) % len;
        return map[wrapped];
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int ComputeClusterBase(int preScaledRank, int mask, int localMask, int cpuRightShift)
        => (preScaledRank >> cpuRightShift) & mask & ~localMask;

    /// <summary>
    /// Packs the LLC-cluster stripe mask, shift, and addressing mode into one atomic 32-bit configuration word
    /// so elastic horizon transitions update locality geometry without torn reads.
    /// </summary>
    internal static int PackLocalityConfig(int stripeCount) => PackLocalityConfig(stripeCount, TopologicalClusterCount, TopologicalLogicalCpuCount);

    internal static int PackLocalityConfig(int stripeCount, int clusterCount, int logicalCpuCount)
    {
        if (stripeCount < 4)
        {
            return 0;
        }

        int maxHalfSpan = Math.Max(2, stripeCount >> 1);
        if (clusterCount >= 2)
        {
            int clusterPow2 = (int)BitOperations.RoundUpToPowerOf2((uint)clusterCount);
            int rawSpan = stripeCount / clusterPow2;
            int span = rawSpan <= 2
                ? 2
                : Math.Min((int)BitOperations.RoundUpToPowerOf2((uint)rawSpan), maxHalfSpan);
            int localMask = span - 1;
            int clusterShift = BitOperations.Log2((uint)span);
            return localMask | (clusterShift << 16) | LocalityUseClusterBit;
        }

        int syntheticSpan = maxHalfSpan;
        int syntheticMask = syntheticSpan - 1;
        int logicalPow2 = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(2, logicalCpuCount));
        int shift = Math.Clamp((BitOperations.Log2((uint)logicalPow2) + 4) - BitOperations.Log2((uint)stripeCount), 2, 15);
        return syntheticMask | (shift << 16);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int ResolveLocalBase(int topoRank, int clusterIndex, int mask, int localityConfig, out int localMask)
    {
        localMask = localityConfig & 0xFFFF;
        int shift = (localityConfig >> 16) & 0xFF;
        return (localityConfig & LocalityUseClusterBit) != 0
            ? (clusterIndex << shift) & mask & ~localMask
            : (topoRank >> shift) & mask & ~localMask;
    }

    internal static (ushort[] CpuToPreScaledRank, int LogicalCpuCount, int ClusterCount) BuildTopologyTable(
        ReadOnlySpan<CpuDescriptor> descriptors)
    {
        TopologyTable table = BuildTopology(descriptors);
        return (table.CpuToTopologicalRank, table.LogicalCpuCount, table.ClusterCount);
    }

    internal static (ushort[] CpuToPreScaledRank, byte[] CpuToClusterIndex, int LogicalCpuCount, int ClusterCount) BuildTopologyTableWithClusters(
        ReadOnlySpan<CpuDescriptor> descriptors)
    {
        TopologyTable table = BuildTopology(descriptors);
        return (table.CpuToTopologicalRank, table.CpuToClusterIndex, table.LogicalCpuCount, table.ClusterCount);
    }

    private static TopologyTable BuildTopology(ReadOnlySpan<CpuDescriptor> descriptors)
    {
        if (descriptors.IsEmpty)
        {
            return new TopologyTable([0], [0], 1, 1);
        }

        CpuDescriptor[] sorted = descriptors.ToArray();
        Array.Sort(sorted, static (a, b) =>
        {
            int cmp = a.NumaNode.CompareTo(b.NumaNode);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = a.SocketId.CompareTo(b.SocketId);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = a.L3ClusterId.CompareTo(b.L3ClusterId);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = a.L2ClusterId.CompareTo(b.L2ClusterId);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = a.CoreId.CompareTo(b.CoreId);
            return cmp != 0 ? cmp : a.CpuId.CompareTo(b.CpuId);
        });

        int maxCpuId = 0;
        for (int i = 0; i < sorted.Length; i++)
        {
            if (sorted[i].CpuId > maxCpuId)
            {
                maxCpuId = sorted[i].CpuId;
            }
        }

        int count = sorted.Length;
        ushort[] table = new ushort[maxCpuId + 1];
        byte[] clusterTable = new byte[maxCpuId + 1];
        for (int c = 0; c < table.Length; c++)
        {
            table[c] = (ushort)Math.Clamp((c % count) << 4, 0, ushort.MaxValue);
        }

        int clusters = 0;
        (int Numa, int Socket, int L3) prevCluster = (-1, -1, -1);
        for (int rank = 0; rank < count; rank++)
        {
            var currentCluster = (sorted[rank].NumaNode, sorted[rank].SocketId, sorted[rank].L3ClusterId);
            if (rank == 0 || currentCluster != prevCluster)
            {
                clusters++;
                prevCluster = currentCluster;
            }

            int cpuId = sorted[rank].CpuId;
            table[cpuId] = (ushort)Math.Clamp(rank << 4, 0, ushort.MaxValue);
            clusterTable[cpuId] = (byte)((clusters - 1) & 63);
        }

        return new TopologyTable(table, clusterTable, count, Math.Max(1, clusters));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int GetProcessorHints(out int clusterIndex, out int opCounter)
    {
        int op = _ops++;
        if ((op & 63) == 0)
        {
            RefreshProcessorId();
        }

        clusterIndex = _clusterIndex;
        opCounter = op;
        return _topoRank;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int GetTopologicalRankHint()
    {
        if ((_ops++ & 63) == 0)
        {
            RefreshProcessorId();
        }

        return _topoRank;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int GetClusterIndexHint(out int opCounter)
    {
        int op = _windowOps++;
        if ((op & 63) == 0)
        {
            RefreshProcessorId();
        }

        opCounter = op;
        return _clusterIndex;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int NextOpCounter() => _windowOps++;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RefreshProcessorId()
    {
        int cpu = Thread.GetCurrentProcessorId();
        _topoRank = MapProcessorToTopologicalRank(cpu);
        _clusterIndex = MapProcessorToClusterIndex(cpu);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int NextClusterEnqueueIndex(ref ulong seed, int localBase, int mask, int localMask)
    {
        ulong r = AdvanceSeed(ref seed);
        if ((r & 7UL) != 0UL)
        {
            return localBase | ((int)(r >> 3) & localMask);
        }

        return (int)(r >> 3) & mask;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int NextLocalityEnqueueIndex(ref ulong seed, int topoRank, int clusterIndex, int mask, int localityConfig)
    {
        int localBase = ResolveLocalBase(topoRank, clusterIndex, mask, localityConfig, out int localMask);
        return NextClusterEnqueueIndex(ref seed, localBase, mask, localMask);
    }

    /// <summary>
    /// Samples a locality-aware dequeue pair using 7/8 LLC-local two-choice when balanced, periodic 1/8
    /// exploratory global probes, and targeted remote-cluster stealing when cross-cluster priority skew is active.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void SampleTargetedLocalityPair(
        ref ulong seed,
        int opCounter,
        int localBase,
        int mask,
        int localMask,
        ref int hotClusterBase,
        ref int stealBudget,
        out int i,
        out int j,
        out bool probedRemote)
    {
        if (localMask <= 0 || localMask >= mask)
        {
            NextTwoDistinct(ref seed, mask, out i, out j);
            probedRemote = false;
            return;
        }

        ulong r = AdvanceSeed(ref seed);
        if (stealBudget > 0 && hotClusterBase >= 0)
        {
            int targetBase = hotClusterBase & mask & ~localMask;
            if (targetBase != localBase)
            {
                probedRemote = true;
                i = localBase | ((int)r & localMask);
                j = SelectTargetedRemoteSecondChoice(r, i, targetBase, mask, localMask, opCounter);
                return;
            }
        }

        if ((opCounter & 7) == 0)
        {
            probedRemote = true;
            i = localBase | ((int)r & localMask);
            int offset = (int)(((r >> 32) * (uint)mask) >> 32) + 1;
            j = (i + offset) & mask;
            return;
        }

        probedRemote = false;
        int localI = (int)r & localMask;
        int localOffset = (int)(((r >> 32) * (uint)localMask) >> 32) + 1;
        int localJ = (localI + localOffset) & localMask;
        i = localBase | localI;
        j = localBase | localJ;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SelectTargetedRemoteSecondChoice(ulong r, int i, int targetBase, int mask, int localMask, int opCounter)
    {
        if ((opCounter & 7) == 0)
        {
            int offset = (int)(((r >> 32) * (uint)mask) >> 32) + 1;
            return (i + offset) & mask;
        }

        return targetBase | ((int)(r >> 16) & localMask);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ObserveTargetedLocalityOutcome(
        int chosenIndex,
        int j,
        int localBase,
        int mask,
        int localMask,
        bool probedRemote,
        ref int hotClusterBase,
        ref int stealBudget)
    {
        if (chosenIndex < 0)
        {
            if (!probedRemote && localMask > 0 && localMask < mask)
            {
                hotClusterBase = (localBase + localMask + 1) & mask & ~localMask;
                stealBudget = 2;
            }

            return;
        }

        if (!probedRemote)
        {
            return;
        }

        int jBase = j & mask & ~localMask;
        if (chosenIndex == j && jBase != localBase)
        {
            if (stealBudget > 0 && (hotClusterBase & mask & ~localMask) == jBase)
            {
                stealBudget = 8;
            }
            else if (stealBudget <= 1)
            {
                hotClusterBase = jBase;
                stealBudget = 1;
            }
            else
            {
                stealBudget--;
            }
        }
        else if (stealBudget > 0)
        {
            int next = stealBudget - 2;
            if (next <= 0)
            {
                stealBudget = 0;
                hotClusterBase = -1;
            }
            else
            {
                stealBudget = next;
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void NextTwoDistinct(ref ulong seed, int mask, out int i, out int j)
    {
        ulong r = AdvanceSeed(ref seed);
        i = (int)r & mask;
        int offset = (int)(((r >> 32) * (uint)mask) >> 32) + 1;
        j = (i + offset) & mask;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int NextAdaptiveEnqueueIndex(
        ref ulong seed,
        int mask,
        int localBase,
        int localMask,
        bool useLocality,
        ref int stuckIndex,
        ref int stuckMask,
        ref int stuckRemaining,
        ref AdaptiveStickinessState adaptive)
    {
        if (stuckRemaining > 0 && stuckMask == mask)
        {
            stuckRemaining--;
            return stuckIndex;
        }

        if (adaptive.EnqShift != 0)
        {
            adaptive.EnqStreak = 0;
            if (++adaptive.EnqCalmPeriods >= AdaptiveCalmPeriodsToDecay)
            {
                adaptive.EnqShift--;
                adaptive.EnqCalmPeriods = 0;
            }
        }

        int idx = useLocality
            ? NextClusterEnqueueIndex(ref seed, localBase, mask, localMask)
            : (int)(AdvanceSeed(ref seed) & (ulong)mask);
        if (adaptive.EnqShift != 0)
        {
            stuckIndex = idx;
            stuckMask = mask;
            stuckRemaining = (1 << adaptive.EnqShift) - 1;
        }

        return idx;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void RecordAdaptiveEnqueueContention(
        bool atCeiling,
        ref int stuckRemaining,
        ref AdaptiveStickinessState adaptive)
    {
        stuckRemaining = 0;
        adaptive.EnqCalmPeriods = 0;
        if (!atCeiling || ++adaptive.EnqStreak < AdaptiveRampStreakThreshold || adaptive.EnqShift >= MaxAdaptiveShift)
        {
            return;
        }

        adaptive.EnqShift++;
        adaptive.EnqStreak = 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ArmAdaptiveEnqueueAfterRetry(
        int idx,
        int mask,
        ref int stuckIndex,
        ref int stuckMask,
        ref int stuckRemaining,
        in AdaptiveStickinessState adaptive)
    {
        if (adaptive.EnqShift == 0)
        {
            return;
        }

        stuckIndex = idx;
        stuckMask = mask;
        stuckRemaining = (1 << adaptive.EnqShift) - 1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void NextAdaptiveDequeuePair(
        ref ulong seed,
        int opCounter,
        int mask,
        int localBase,
        int localMask,
        bool useLocality,
        ref int hotClusterBase,
        ref int stealBudget,
        ref int stuckI,
        ref int stuckJ,
        ref int stuckMask,
        ref int stuckRemaining,
        ref AdaptiveStickinessState adaptive,
        out int i,
        out int j,
        out bool probedRemote)
    {
        if (stuckRemaining > 0 && stuckMask == mask)
        {
            stuckRemaining--;
            i = stuckI;
            j = stuckJ;
            probedRemote = false;
            return;
        }

        if (adaptive.DeqShift != 0)
        {
            adaptive.DeqStreak = 0;
            if (++adaptive.DeqCalmPeriods >= AdaptiveCalmPeriodsToDecay)
            {
                adaptive.DeqShift--;
                adaptive.DeqCalmPeriods = 0;
            }
        }

        if (useLocality)
        {
            SampleTargetedLocalityPair(ref seed, opCounter, localBase, mask, localMask, ref hotClusterBase, ref stealBudget, out i, out j, out probedRemote);
        }
        else
        {
            NextTwoDistinct(ref seed, mask, out i, out j);
            probedRemote = false;
        }

        if (adaptive.DeqShift == 0)
        {
            return;
        }

        stuckI = i;
        stuckJ = j;
        stuckMask = mask;
        stuckRemaining = (1 << adaptive.DeqShift) - 1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void RecordAdaptiveDequeueContention(
        bool atCeiling,
        ref int stuckRemaining,
        ref AdaptiveStickinessState adaptive)
    {
        stuckRemaining = 0;
        adaptive.DeqCalmPeriods = 0;
        if (!atCeiling || ++adaptive.DeqStreak < AdaptiveRampStreakThreshold || adaptive.DeqShift >= MaxAdaptiveShift)
        {
            return;
        }

        adaptive.DeqShift++;
        adaptive.DeqStreak = 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ArmAdaptiveDequeueAfterRetry(
        int i,
        int j,
        int mask,
        ref int stuckI,
        ref int stuckJ,
        ref int stuckMask,
        ref int stuckRemaining,
        in AdaptiveStickinessState adaptive)
    {
        if (adaptive.DeqShift == 0)
        {
            return;
        }

        stuckI = i;
        stuckJ = j;
        stuckMask = mask;
        stuckRemaining = (1 << adaptive.DeqShift) - 1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int NextLocalityEnqueueIndex(int mask, int localityConfig)
    {
        int topoRank = GetProcessorHints(out int clusterIndex, out _);
        return NextLocalityEnqueueIndex(ref _seed, topoRank, clusterIndex, mask, localityConfig);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void SampleLocalityDequeuePair(
        int mask,
        int localityConfig,
        out int i,
        out int j,
        out int localBase,
        out int localMask,
        out bool probedRemote)
    {
        int topoRank = GetProcessorHints(out int clusterIndex, out int opCounter);
        localBase = ResolveLocalBase(topoRank, clusterIndex, mask, localityConfig, out localMask);
        SampleTargetedLocalityPair(ref _seed, opCounter, localBase, mask, localMask, ref _hotClusterBase, ref _stealBudget, out i, out j, out probedRemote);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ObserveLocalityDequeueOutcome(int chosenIndex, int j, int localBase, int mask, int localMask, bool probedRemote)
        => ObserveTargetedLocalityOutcome(chosenIndex, j, localBase, mask, localMask, probedRemote, ref _hotClusterBase, ref _stealBudget);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int NextAdaptiveEnqueue(int mask, int localityConfig, bool useLocality)
    {
        int localBase = 0;
        int localMask = 0;
        if (useLocality)
        {
            int topoRank = GetProcessorHints(out int clusterIndex, out _);
            localBase = ResolveLocalBase(topoRank, clusterIndex, mask, localityConfig, out localMask);
        }

        return NextAdaptiveEnqueueIndex(
            ref _seed,
            mask,
            localBase,
            localMask,
            useLocality,
            ref _stuckEnqIndex,
            ref _stuckEnqMask,
            ref _stuckEnqRemaining,
            ref _adaptive);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void RecordAdaptiveEnqueueFirstTrySuccess(ref AdaptiveStickinessState adaptive)
    {
        if (adaptive.EnqShift == 0 && adaptive.EnqStreak != 0)
        {
            adaptive.EnqStreak = 0;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void RecordAdaptiveDequeueFirstTrySuccess(ref AdaptiveStickinessState adaptive)
    {
        if (adaptive.DeqShift == 0 && adaptive.DeqStreak != 0)
        {
            adaptive.DeqStreak = 0;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void OnAdaptiveEnqueueContended(bool atCeiling)
        => RecordAdaptiveEnqueueContention(atCeiling, ref _stuckEnqRemaining, ref _adaptive);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void OnAdaptiveEnqueueFirstTrySucceeded()
        => RecordAdaptiveEnqueueFirstTrySuccess(ref _adaptive);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void OnAdaptiveEnqueueRetrySucceeded(int idx, int mask)
        => ArmAdaptiveEnqueueAfterRetry(idx, mask, ref _stuckEnqIndex, ref _stuckEnqMask, ref _stuckEnqRemaining, in _adaptive);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void NextAdaptiveDequeue(
        int mask,
        int localityConfig,
        bool useLocality,
        out int i,
        out int j,
        out int localBase,
        out int localMask,
        out bool probedRemote)
    {
        int opCounter = 0;
        localBase = 0;
        localMask = 0;
        if (useLocality)
        {
            int topoRank = GetProcessorHints(out int clusterIndex, out opCounter);
            localBase = ResolveLocalBase(topoRank, clusterIndex, mask, localityConfig, out localMask);
        }

        NextAdaptiveDequeuePair(
            ref _seed,
            opCounter,
            mask,
            localBase,
            localMask,
            useLocality,
            ref _hotClusterBase,
            ref _stealBudget,
            ref _stuckDeqI,
            ref _stuckDeqJ,
            ref _stuckDeqMask,
            ref _stuckDeqRemaining,
            ref _adaptive,
            out i,
            out j,
            out probedRemote);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void OnAdaptiveDequeueContended(bool atCeiling)
        => RecordAdaptiveDequeueContention(atCeiling, ref _stuckDeqRemaining, ref _adaptive);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void OnAdaptiveDequeueFirstTrySucceeded()
        => RecordAdaptiveDequeueFirstTrySuccess(ref _adaptive);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void OnAdaptiveDequeueRetrySucceeded(int i, int j, int mask)
        => ArmAdaptiveDequeueAfterRetry(i, j, mask, ref _stuckDeqI, ref _stuckDeqJ, ref _stuckDeqMask, ref _stuckDeqRemaining, in _adaptive);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int NextIndex(int mask) => (int)(NextUInt64() & (ulong)mask);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void NextTwoDistinct(int mask, out int i, out int j)
        => NextTwoDistinct(ref _seed, mask, out i, out j);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int NextStickyIndex(int mask, int stickiness)
    {
        if (_stuckEnqRemaining > 0 && _stuckEnqMask == mask)
        {
            _stuckEnqRemaining--;
            return _stuckEnqIndex;
        }

        _stuckEnqIndex = NextIndex(mask);
        _stuckEnqMask = mask;
        _stuckEnqRemaining = stickiness - 1;
        return _stuckEnqIndex;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int NextStickyLocalityEnqueueIndex(int mask, int localityConfig, int stickiness)
    {
        if (_stuckEnqRemaining > 0 && _stuckEnqMask == mask)
        {
            _stuckEnqRemaining--;
            return _stuckEnqIndex;
        }

        _stuckEnqIndex = NextLocalityEnqueueIndex(mask, localityConfig);
        _stuckEnqMask = mask;
        _stuckEnqRemaining = stickiness - 1;
        return _stuckEnqIndex;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void NextStickyPair(int mask, int stickiness, out int i, out int j)
    {
        if (_stuckDeqRemaining > 0 && _stuckDeqMask == mask)
        {
            _stuckDeqRemaining--;
            i = _stuckDeqI;
            j = _stuckDeqJ;
            return;
        }

        NextTwoDistinct(mask, out i, out j);
        _stuckDeqI = i;
        _stuckDeqJ = j;
        _stuckDeqMask = mask;
        _stuckDeqRemaining = stickiness - 1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void NextStickyLocalityPair(
        int mask,
        int localityConfig,
        int stickiness,
        out int i,
        out int j,
        out int localBase,
        out int localMask,
        out bool probedRemote)
    {
        if (_stuckDeqRemaining > 0 && _stuckDeqMask == mask)
        {
            _stuckDeqRemaining--;
            i = _stuckDeqI;
            j = _stuckDeqJ;
            localBase = 0;
            localMask = 0;
            probedRemote = false;
            return;
        }

        SampleLocalityDequeuePair(mask, localityConfig, out i, out j, out localBase, out localMask, out probedRemote);
        _stuckDeqI = i;
        _stuckDeqJ = j;
        _stuckDeqMask = mask;
        _stuckDeqRemaining = stickiness - 1;
    }

    /// <summary>Ends the current enqueue sticky period immediately so the next call draws a fresh index.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ResetStickyEnqueue() => _stuckEnqRemaining = 0;

    /// <summary>Ends the current dequeue sticky period immediately so the next call draws a fresh pair.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ResetStickyDequeue() => _stuckDeqRemaining = 0;

    internal void ResetAdaptiveStateForTest()
    {
        _stuckEnqRemaining = 0;
        _stuckDeqRemaining = 0;
        _hotClusterBase = -1;
        _stealBudget = 0;
        _adaptive = default;
    }

    private static TopologyTable DiscoverHardwareTopology()
    {
        if (OperatingSystem.IsLinux())
        {
            TopologyTable? linux = TryReadLinuxSysfsTopology();
            if (linux is not null)
            {
                return linux.Value;
            }
        }

        int fallbackCount = Math.Max(1, Environment.ProcessorCount);
        CpuDescriptor[] fallback = new CpuDescriptor[fallbackCount];
        for (int c = 0; c < fallbackCount; c++)
        {
            fallback[c] = new CpuDescriptor(c, 0, 0, 0, c, c);
        }

        return BuildTopology(fallback);
    }

    private static TopologyTable? TryReadLinuxSysfsTopology()
    {
        const string cpuRoot = "/sys/devices/system/cpu";
        const string nodeRoot = "/sys/devices/system/node";
        try
        {
            string onlinePath = Path.Combine(cpuRoot, "online");
            if (!File.Exists(onlinePath))
            {
                return null;
            }

            List<int> onlineCpus = ParseLinuxCpuList(File.ReadAllText(onlinePath));
            if (onlineCpus.Count == 0)
            {
                return null;
            }

            int maxCpu = FindMaxCpuId(onlineCpus);
            int[] cpuToNuma = BuildLinuxCpuToNumaMap(nodeRoot, maxCpu + 1);

            List<CpuDescriptor> descriptors = new(onlineCpus.Count);
            for (int i = 0; i < onlineCpus.Count; i++)
            {
                int cpu = onlineCpus[i];
                string baseDir = Path.Combine(cpuRoot, $"cpu{cpu}");
                int socketId = ReadSysfsIntOrDefault(Path.Combine(baseDir, "topology", "physical_package_id"), 0);
                int coreId = ReadSysfsIntOrDefault(Path.Combine(baseDir, "topology", "core_id"), cpu);
                ReadCacheLeaders(Path.Combine(baseDir, "cache"), cpu, out int l2Leader, out int l3Leader);
                descriptors.Add(new CpuDescriptor(cpu, cpuToNuma[cpu], socketId, l3Leader, l2Leader, coreId));
            }

            return BuildTopology(CollectionsMarshal.AsSpan(descriptors));
        }
        catch (IOException)
        {
            return null;
        }
        catch (UnauthorizedAccessException)
        {
            return null;
        }
    }

    private static int FindMaxCpuId(List<int> onlineCpus)
    {
        int maxCpu = 0;
        for (int i = 0; i < onlineCpus.Count; i++)
        {
            if (onlineCpus[i] > maxCpu)
            {
                maxCpu = onlineCpus[i];
            }
        }

        return maxCpu;
    }

    private static int[] BuildLinuxCpuToNumaMap(string nodeRoot, int length)
    {
        int[] cpuToNuma = new int[length];
        if (!Directory.Exists(nodeRoot))
        {
            return cpuToNuma;
        }

        foreach (string nodeDir in Directory.EnumerateDirectories(nodeRoot, "node*"))
        {
            PopulateLinuxNumaNode(nodeDir, cpuToNuma);
        }

        return cpuToNuma;
    }

    private static void PopulateLinuxNumaNode(string nodeDir, int[] cpuToNuma)
    {
        ReadOnlySpan<char> name = Path.GetFileName(nodeDir.AsSpan());
        if (name.Length <= 4 || !int.TryParse(name.Slice(4), NumberStyles.None, CultureInfo.InvariantCulture, out int nodeId))
        {
            return;
        }

        string cpuListFile = Path.Combine(nodeDir, "cpulist");
        if (!File.Exists(cpuListFile))
        {
            return;
        }

        List<int> nodeCpus = ParseLinuxCpuList(File.ReadAllText(cpuListFile));
        for (int i = 0; i < nodeCpus.Count; i++)
        {
            int c = nodeCpus[i];
            if ((uint)c < (uint)cpuToNuma.Length)
            {
                cpuToNuma[c] = nodeId;
            }
        }
    }

    private static void ReadCacheLeaders(string cacheRoot, int defaultCpu, out int l2Leader, out int l3Leader)
    {
        l2Leader = defaultCpu;
        l3Leader = 0;
        if (!Directory.Exists(cacheRoot))
        {
            return;
        }

        foreach (string indexDir in Directory.EnumerateDirectories(cacheRoot, "index*"))
        {
            int level = ReadSysfsIntOrDefault(Path.Combine(indexDir, "level"), -1);
            if (level is not (2 or 3))
            {
                continue;
            }

            string sharedFile = Path.Combine(indexDir, "shared_cpu_list");
            if (!File.Exists(sharedFile))
            {
                continue;
            }

            int leader = ParseLeadingCpuId(File.ReadAllText(sharedFile), defaultCpu);
            if (level == 2)
            {
                l2Leader = leader;
            }
            else
            {
                l3Leader = leader;
            }
        }
    }

    private static int ReadSysfsIntOrDefault(string path, int fallback)
    {
        if (!File.Exists(path))
        {
            return fallback;
        }

        ReadOnlySpan<char> text = File.ReadAllText(path).AsSpan().Trim();
        return int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out int value) ? value : fallback;
    }

    private static int ParseLeadingCpuId(string text, int fallback)
    {
        ReadOnlySpan<char> span = text.AsSpan().Trim();
        int end = 0;
        while (end < span.Length && char.IsAsciiDigit(span[end]))
        {
            end++;
        }

        return end > 0 && int.TryParse(span.Slice(0, end), NumberStyles.None, CultureInfo.InvariantCulture, out int leader)
            ? leader
            : fallback;
    }

    private static List<int> ParseLinuxCpuList(string text)
    {
        List<int> cpus = [];
        ReadOnlySpan<char> remaining = text.AsSpan().Trim();
        while (!remaining.IsEmpty)
        {
            int comma = remaining.IndexOf(',');
            ReadOnlySpan<char> token = comma >= 0 ? remaining.Slice(0, comma) : remaining;
            remaining = comma >= 0 ? remaining.Slice(comma + 1) : default;
            token = token.Trim();
            if (!token.IsEmpty)
            {
                AppendLinuxCpuToken(token, cpus);
            }
        }

        return cpus;
    }

    private static void AppendLinuxCpuToken(ReadOnlySpan<char> token, List<int> cpus)
    {
        int dash = token.IndexOf('-');
        if (dash < 0)
        {
            if (int.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out int single) && single >= 0)
            {
                cpus.Add(single);
            }

            return;
        }

        if (!int.TryParse(token.Slice(0, dash), NumberStyles.None, CultureInfo.InvariantCulture, out int lo)
            || !int.TryParse(token.Slice(dash + 1), NumberStyles.None, CultureInfo.InvariantCulture, out int hi)
            || lo < 0
            || hi < lo
            || hi - lo > 4096)
        {
            return;
        }

        for (int c = lo; c <= hi; c++)
        {
            cpus.Add(c);
        }
    }

    private readonly record struct TopologyTable(ushort[] CpuToTopologicalRank, byte[] CpuToClusterIndex, int LogicalCpuCount, int ClusterCount);
}
