// =============================================================================
// <copyright file="ThreadHandle.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Per-thread state object used by the MultiQueue priority queue for random
/// sub-queue selection. Carries an inline <c>SplitMix64</c> random number
/// generator, hardware cache/NUMA topology mapping, and two-choice index helpers.
/// </summary>
/// <remarks>
/// <para>
/// <b>Thread-affinity contract:</b> A handle is bound to the thread that created it
/// via <see cref="Current"/>. Correctness must <i>never</i> depend on thread identity:
/// the handle is only a private source of fast, uncontended randomness for picking
/// sub-queues, never a key into shared state. Callers MUST re-fetch <see cref="Current"/>
/// per operation and MUST NOT cache a handle across an <c>await</c> boundary. Because the
/// continuation after an <c>await</c> may resume on a different thread-pool thread,
/// a cached handle could be shared concurrently by two threads, which would corrupt the
/// RNG state. Re-fetching per operation keeps each in-flight call bound to the thread it
/// actually runs on and is safe under thread-pool churn.
/// </para>
/// <para>
/// <b>Stickiness state is a hint:</b> the handle also carries a small stuck-selection +
/// countdown (<see cref="NextStickyIndex"/>, <see cref="NextStickyPair"/>) so a thread can
/// reuse a sampled sub-queue for <c>s</c> consecutive operations (ESA 2021), amortizing the
/// sampling cost. Like the RNG, this state is <i>only</i> a private bias on which sub-queue is
/// sampled, never a key into shared state, so a stale countdown inherited across thread-pool
/// churn is harmless (at worst one slightly-worse sample), needs no synchronization, and never
/// affects correctness.
/// </para>
/// <para>
/// <b>Non-generic by design:</b> This class is intentionally non-generic so that the
/// <c>[ThreadStatic]</c> handle is shared across every generic instantiation of the
/// future queue, rather than allocating one handle per closed generic type per thread.
/// </para>
/// <para>
/// <b>Seeding policy:</b> Default handles are seeded from <see cref="Random.Shared"/>.
/// xoshiro256** forbids the all-zero state (it is a fixed point that produces only
/// zeros), so seeding re-draws until at least one of the four 64-bit state words is
/// non-zero.
/// </para>
/// </remarks>
internal sealed class ThreadHandle
{
    internal readonly record struct CpuDescriptor(
        int CpuId,
        int NumaNode,
        int SocketId,
        int L3ClusterId,
        int L2ClusterId,
        int CoreId);

    private static readonly TopologyTable s_topology = DiscoverHardwareTopology();

    [ThreadStatic]
    private static ThreadHandle? t_current;

    private ulong _seed;
    private int _topoRank;
    private int _clusterIndex;
    private int _ops;

    private int _stuckEnqIndex;
    private int _stuckEnqMask;
    private int _stuckEnqRemaining;
    private int _stuckDeqI;
    private int _stuckDeqJ;
    private int _stuckDeqMask;
    private int _stuckDeqRemaining;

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

    /// <summary>
    /// Gets the calling thread's handle, lazily creating one on first access.
    /// </summary>
    /// <remarks>
    /// Callers must re-fetch per operation and must not cache the result across an
    /// <c>await</c>. See the type-level remarks for the thread-affinity contract.
    /// </remarks>
    internal static ThreadHandle Current
    {
        // Keep the per-operation thread-local read small; initialization still runs only
        // on this thread's first access. Never cache the result across operations/awaits.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => t_current ?? CreateCurrent();
    }

    // Allocation and RNG seeding belong to the first-use path, not each inlined read.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ThreadHandle CreateCurrent() => t_current = new ThreadHandle();

    /// <summary>
    /// Creates a handle with explicit xoshiro256** state for deterministic testing.
    /// </summary>
    /// <param name="s0">First state word.</param>
    /// <param name="s1">Second state word.</param>
    /// <param name="s2">Third state word.</param>
    /// <param name="s3">Fourth state word.</param>
    /// <returns>A handle seeded with the supplied state.</returns>
    internal static ThreadHandle CreateForTesting(ulong s0, ulong s1, ulong s2, ulong s3)
        => new ThreadHandle(s0, s1, s2, s3);

    /// <summary>
    /// Advances the xoshiro256** generator and returns the next 64-bit output.
    /// </summary>
    /// <returns>The next pseudo-random 64-bit value.</returns>
    /// <remarks>
    /// This is xoshiro256** (Blackman/Vigna): the scrambler computes <c>result</c> first, then the
    /// linear state transition updates <c>_s0</c> to <c>_s3</c>.
    /// </remarks>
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
        (int Numa, int Socket, int L3, int L2) prevCluster = (-1, -1, -1, -1);
        for (int rank = 0; rank < count; rank++)
        {
            var currentCluster = (sorted[rank].NumaNode, sorted[rank].SocketId, sorted[rank].L3ClusterId, sorted[rank].L2ClusterId);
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

    internal ref ulong SeedRef => ref _seed;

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
        int op = _ops++;
        if ((op & 63) == 0)
        {
            RefreshProcessorId();
        }

        opCounter = op;
        return _clusterIndex;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int NextOpCounter() => _ops++;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RefreshProcessorId()
    {
        int cpu = Thread.GetCurrentProcessorId();
        _topoRank = MapProcessorToTopologicalRank(cpu);
        _clusterIndex = MapProcessorToClusterIndex(cpu);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int NextLocalityEnqueueIndex(ref ulong seed, int topoRank, int mask, int localMask, int cpuShift)
    {
        ulong r = AdvanceSeed(ref seed);
        if ((r & 7UL) != 0UL)
        {
            int clusterBase = ComputeClusterBase(topoRank, mask, localMask, cpuShift);
            return clusterBase | ((int)(r >> 3) & localMask);
        }

        return (int)(r >> 3) & mask;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void NextLocalityTwoDistinct(ref ulong seed, int topoRank, int mask, int localMask, int cpuShift, out int i, out int j)
    {
        ulong r = AdvanceSeed(ref seed);
        int clusterBase = ComputeClusterBase(topoRank, mask, localMask, cpuShift);
        i = clusterBase | ((int)r & localMask);
        int offset = (int)(((r >> 32) * (uint)mask) >> 32) + 1;
        j = (i + offset) & mask;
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
    internal int NextLocalityEnqueueIndex(int mask, int localMask, int cpuShift)
        => NextLocalityEnqueueIndex(ref _seed, GetTopologicalRankHint(), mask, localMask, cpuShift);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void NextLocalityTwoDistinct(int mask, int localMask, int cpuShift, out int i, out int j)
        => NextLocalityTwoDistinct(ref _seed, GetTopologicalRankHint(), mask, localMask, cpuShift, out i, out j);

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
    internal int NextStickyLocalityEnqueueIndex(int mask, int localMask, int cpuShift, int stickiness)
    {
        if (_stuckEnqRemaining > 0 && _stuckEnqMask == mask)
        {
            _stuckEnqRemaining--;
            return _stuckEnqIndex;
        }

        _stuckEnqIndex = NextLocalityEnqueueIndex(mask, localMask, cpuShift);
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
    internal void NextStickyLocalityPair(int mask, int localMask, int cpuShift, int stickiness, out int i, out int j)
    {
        if (_stuckDeqRemaining > 0 && _stuckDeqMask == mask)
        {
            _stuckDeqRemaining--;
            i = _stuckDeqI;
            j = _stuckDeqJ;
            return;
        }

        NextLocalityTwoDistinct(mask, localMask, cpuShift, out i, out j);
        _stuckDeqI = i;
        _stuckDeqJ = j;
        _stuckDeqMask = mask;
        _stuckDeqRemaining = stickiness - 1;
    }

    /// <summary>
    /// Ends the current enqueue sticky period immediately, so the next <see cref="NextStickyIndex"/>
    /// re-samples a fresh index. Called when the stuck sub-queue is contended (the wait-free-locking
    /// invariant forbids waiting on it) or observed empty: a fresh re-sample both preserves progress
    /// and starts a new period on an uncontended selection.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ResetStickyEnqueue() => _stuckEnqRemaining = 0;

    /// <summary>
    /// Ends the current dequeue sticky period immediately, so the next <see cref="NextStickyPair"/>
    /// re-samples a fresh pair. Called when the stuck pair is contended or drained, mirroring
    /// <see cref="ResetStickyEnqueue"/> on the two-choice side.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ResetStickyDequeue() => _stuckDeqRemaining = 0;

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

            int maxCpu = 0;
            for (int i = 0; i < onlineCpus.Count; i++)
            {
                if (onlineCpus[i] > maxCpu)
                {
                    maxCpu = onlineCpus[i];
                }
            }

            int[] cpuToNuma = new int[maxCpu + 1];
            if (Directory.Exists(nodeRoot))
            {
                foreach (string nodeDir in Directory.EnumerateDirectories(nodeRoot, "node*"))
                {
                    ReadOnlySpan<char> name = Path.GetFileName(nodeDir.AsSpan());
                    if (name.Length > 4 && int.TryParse(name.Slice(4), NumberStyles.None, CultureInfo.InvariantCulture, out int nodeId))
                    {
                        string cpuListFile = Path.Combine(nodeDir, "cpulist");
                        if (File.Exists(cpuListFile))
                        {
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
                    }
                }
            }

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

            return BuildTopology(System.Runtime.InteropServices.CollectionsMarshal.AsSpan(descriptors));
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
            if (token.IsEmpty)
            {
                continue;
            }

            int dash = token.IndexOf('-');
            if (dash < 0)
            {
                if (int.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out int single) && single >= 0)
                {
                    cpus.Add(single);
                }
            }
            else
            {
                if (int.TryParse(token.Slice(0, dash), NumberStyles.None, CultureInfo.InvariantCulture, out int lo)
                    && int.TryParse(token.Slice(dash + 1), NumberStyles.None, CultureInfo.InvariantCulture, out int hi)
                    && lo >= 0
                    && hi >= lo
                    && hi - lo <= 4096)
                {
                    for (int c = lo; c <= hi; c++)
                    {
                        cpus.Add(c);
                    }
                }
            }
        }

        return cpus;
    }

    private readonly record struct TopologyTable(ushort[] CpuToTopologicalRank, byte[] CpuToClusterIndex, int LogicalCpuCount, int ClusterCount);
}
