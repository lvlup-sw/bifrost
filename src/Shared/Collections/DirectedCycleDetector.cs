// =============================================================================
// <copyright file="DirectedCycleDetector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using Bifrost.Buffers;
#if NETSTANDARD2_0
using Bifrost.Generators.Conventions;
#else
using Bifrost.Conventions;
#endif

namespace Bifrost.Collections;

/// <summary>
/// Iterative directed-graph cycle detection, witness-path extraction, and memoized DAG transitive
/// reachability helpers (BFI024). Eliminates stack-overflow-prone recursive 3-color DFS walkers and
/// exponential diamond-DAG re-traversals.
/// </summary>
[ResourcePrimitive]
internal static class DirectedCycleDetector
{
    /// <summary>Provides adjacent nodes. The span is consumed before the next call, so a caller may reuse storage.</summary>
    /// <typeparam name="TNode">The node identifier type.</typeparam>
    /// <param name="node">A node to expand.</param>
    /// <returns>The ordered neighbors of the node.</returns>
    public delegate ReadOnlySpan<TNode> Outgoing<TNode>(TNode node);

    /// <summary>
    /// Determines whether the directed graph over <paramref name="nodes"/> contains any cycle using
    /// iterative Kahn in-degree peeling.
    /// </summary>
    /// <typeparam name="TNode">The node identifier type.</typeparam>
    /// <param name="nodes">All graph nodes.</param>
    /// <param name="getOutgoing">Returns outgoing neighbor nodes for a given node.</param>
    /// <param name="comparer">Optional equality comparer.</param>
    /// <returns><see langword="true"/> when at least one cycle exists; otherwise <see langword="false"/>.</returns>
    public static bool HasCycle<TNode>(
        IReadOnlyList<TNode> nodes,
        Outgoing<TNode> getOutgoing,
        IEqualityComparer<TNode>? comparer = null)
        where TNode : notnull
    {
        ValidateArguments(nodes, getOutgoing);
        if (nodes.Count == 0)
        {
            return false;
        }

        var indexMap = BuildNodeIndexMap(nodes, comparer);
        int count = indexMap.Count;
        using var inDegrees = PooledArrayLease<int>.RentCleared(count);
        var adjacency = BuildIndexedAdjacency(nodes, indexMap, getOutgoing, inDegrees.Span, out bool hasSelfLoop);
        if (hasSelfLoop)
        {
            return true;
        }

        int peeled = PeelZeroInDegreeNodes(adjacency, inDegrees.Span);
        return peeled < count;
    }

    /// <summary>
    /// Finds a deterministic directed cycle path <c>[v0, v1, ..., vk, v0]</c> if any cycle exists in <paramref name="nodes"/>.
    /// </summary>
    /// <typeparam name="TNode">The node identifier type.</typeparam>
    /// <param name="nodes">All graph nodes in deterministic declaration order.</param>
    /// <param name="getOutgoing">Returns outgoing neighbor nodes for a given node.</param>
    /// <param name="cyclePath">Receives the closed cycle witness path when a cycle exists.</param>
    /// <param name="comparer">Optional equality comparer.</param>
    /// <returns><see langword="true"/> when a cycle was found; otherwise <see langword="false"/>.</returns>
    public static bool TryFindCycle<TNode>(
        IReadOnlyList<TNode> nodes,
        Outgoing<TNode> getOutgoing,
        out IReadOnlyList<TNode> cyclePath,
        IEqualityComparer<TNode>? comparer = null)
        where TNode : notnull
    {
        ValidateArguments(nodes, getOutgoing);
        cyclePath = Array.Empty<TNode>();
        if (nodes.Count == 0)
        {
            return false;
        }

        var indexMap = BuildNodeIndexMap(nodes, comparer);
        int count = indexMap.Count;
        var canonicalNodes = BuildCanonicalNodeList(nodes, indexMap);
        using var inDegrees = PooledArrayLease<int>.RentCleared(count);
        var adjacency = BuildIndexedAdjacency(canonicalNodes, indexMap, getOutgoing, inDegrees.Span, out _);
        int peeled = PeelZeroInDegreeNodes(adjacency, inDegrees.Span);
        if (peeled == count)
        {
            return false;
        }

        cyclePath = ExtractCycleWitness(canonicalNodes, adjacency, inDegrees.Span);
        return cyclePath.Count > 0;
    }

    /// <summary>
    /// Computes memoized transitive reachability sets for every node in an acyclic or general directed graph
    /// in <c>O(V * (V + E))</c> worst-case without exponential diamond re-walks.
    /// </summary>
    /// <typeparam name="TNode">The node identifier type.</typeparam>
    /// <param name="nodes">All graph nodes.</param>
    /// <param name="getOutgoing">Returns direct outgoing neighbors for a node.</param>
    /// <param name="comparer">Optional equality comparer.</param>
    /// <returns>A map from each node to the set of nodes reachable via one or more directed edges.</returns>
    public static Dictionary<TNode, HashSet<TNode>> ComputeTransitiveClosure<TNode>(
        IReadOnlyList<TNode> nodes,
        Outgoing<TNode> getOutgoing,
        IEqualityComparer<TNode>? comparer = null)
        where TNode : notnull
    {
        ValidateArguments(nodes, getOutgoing);
        var result = new Dictionary<TNode, HashSet<TNode>>(nodes.Count, comparer);
        for (int i = 0; i < nodes.Count; i++)
        {
            TNode start = nodes[i];
            if (result.ContainsKey(start))
            {
                continue;
            }

            result[start] = CollectReachableFrom(start, getOutgoing, result, comparer);
        }

        return result;
    }

    private static void ValidateArguments<TNode>(IReadOnlyList<TNode> nodes, Outgoing<TNode> getOutgoing)
    {
#if NETSTANDARD2_0
        if (nodes is null)
        {
            throw new ArgumentNullException(nameof(nodes));
        }

        if (getOutgoing is null)
        {
            throw new ArgumentNullException(nameof(getOutgoing));
        }
#else
        ArgumentNullException.ThrowIfNull(nodes);
        ArgumentNullException.ThrowIfNull(getOutgoing);
#endif
    }

    private static HashSet<TNode> CollectReachableFrom<TNode>(
        TNode start,
        Outgoing<TNode> getOutgoing,
        Dictionary<TNode, HashSet<TNode>> memo,
        IEqualityComparer<TNode>? comparer)
        where TNode : notnull
    {
        var reachable = new HashSet<TNode>(comparer);
        using var walk = BoundedGraphWalk<TNode>.Create(comparer);
        EnqueueNeighborsOrMemo(start, getOutgoing, memo, reachable, walk);
        while (walk.TryDequeueBfs(out TNode current))
        {
            reachable.Add(current);
            EnqueueNeighborsOrMemo(current, getOutgoing, memo, reachable, walk);
        }

        return reachable;
    }

    private static void EnqueueNeighborsOrMemo<TNode>(
        TNode source,
        Outgoing<TNode> getOutgoing,
        Dictionary<TNode, HashSet<TNode>> memo,
        HashSet<TNode> reachable,
        BoundedGraphWalk<TNode> walk)
        where TNode : notnull
    {
        foreach (TNode next in getOutgoing(source))
        {
            reachable.Add(next);
            if (memo.TryGetValue(next, out var cached))
            {
                reachable.UnionWith(cached);
                continue;
            }

            walk.TryEnqueue(next);
        }
    }

    private static Dictionary<TNode, int> BuildNodeIndexMap<TNode>(
        IReadOnlyList<TNode> nodes,
        IEqualityComparer<TNode>? comparer)
        where TNode : notnull
    {
        var map = new Dictionary<TNode, int>(nodes.Count, comparer);
        for (int i = 0; i < nodes.Count; i++)
        {
#if NETSTANDARD2_0
            if (!map.ContainsKey(nodes[i]))
            {
                map.Add(nodes[i], map.Count);
            }
#else
            map.TryAdd(nodes[i], map.Count);
#endif
        }

        return map;
    }

    private static TNode[] BuildCanonicalNodeList<TNode>(
        IReadOnlyList<TNode> nodes,
        Dictionary<TNode, int> indexMap)
        where TNode : notnull
    {
        var canonical = new TNode[indexMap.Count];
        foreach (var pair in indexMap)
        {
            canonical[pair.Value] = pair.Key;
        }

        return canonical;
    }

    private static List<int>[] BuildIndexedAdjacency<TNode>(
        IReadOnlyList<TNode> nodes,
        Dictionary<TNode, int> indexMap,
        Outgoing<TNode> getOutgoing,
        Span<int> inDegrees,
        out bool hasSelfLoop)
        where TNode : notnull
    {
        hasSelfLoop = false;
        var adjacency = new List<int>[indexMap.Count];
        for (int i = 0; i < adjacency.Length; i++)
        {
            adjacency[i] = new List<int>();
        }

        for (int i = 0; i < nodes.Count; i++)
        {
            TNode source = nodes[i];
            if (!indexMap.TryGetValue(source, out int fromIndex))
            {
                continue;
            }

            PopulateNodeEdges(fromIndex, getOutgoing(source), indexMap, adjacency[fromIndex], inDegrees, ref hasSelfLoop);
        }

        return adjacency;
    }

    private static void PopulateNodeEdges<TNode>(
        int fromIndex,
        ReadOnlySpan<TNode> targets,
        Dictionary<TNode, int> indexMap,
        List<int> edges,
        Span<int> inDegrees,
        ref bool hasSelfLoop)
        where TNode : notnull
    {
        foreach (TNode target in targets)
        {
            if (!indexMap.TryGetValue(target, out int toIndex))
            {
                continue;
            }

            if (toIndex == fromIndex)
            {
                hasSelfLoop = true;
            }

            edges.Add(toIndex);
            inDegrees[toIndex]++;
        }
    }

    private static int PeelZeroInDegreeNodes(List<int>[] adjacency, Span<int> inDegrees)
    {
        using var queue = PooledArrayLease<int>.Rent(adjacency.Length);
        var qSpan = queue.Span;
        int head = 0;
        int tail = 0;
        for (int i = 0; i < inDegrees.Length; i++)
        {
            if (inDegrees[i] == 0)
            {
                qSpan[tail++] = i;
            }
        }

        while (head < tail)
        {
            int current = qSpan[head++];
            DecrementNeighborDegrees(adjacency[current], inDegrees, qSpan, ref tail);
        }

        return tail;
    }

    private static void DecrementNeighborDegrees(
        List<int> edges,
        Span<int> inDegrees,
        Span<int> queue,
        ref int tail)
    {
        for (int i = 0; i < edges.Count; i++)
        {
            int target = edges[i];
            int remaining = --inDegrees[target];
            if (remaining == 0)
            {
                queue[tail++] = target;
            }
        }
    }

    private static IReadOnlyList<TNode> ExtractCycleWitness<TNode>(
        TNode[] nodes,
        List<int>[] adjacency,
        ReadOnlySpan<int> residualInDegrees)
        where TNode : notnull
    {
        int count = nodes.Length;
        using var color = PooledArrayLease<byte>.RentCleared(count);
        using var parent = PooledArrayLease<int>.Rent(count);
        using var edgeCursor = PooledArrayLease<int>.RentCleared(count);
        using var stack = PooledArrayLease<int>.Rent(count);
        parent.Span.Fill(-1);

        for (int start = 0; start < count; start++)
        {
            if (residualInDegrees[start] <= 0 || color[start] != 0)
            {
                continue;
            }

            var found = WalkCycleFromSeed(start, nodes, adjacency, residualInDegrees, color.Span, parent.Span, edgeCursor.Span, stack.Span);
            if (found.Count > 0)
            {
                return found;
            }
        }

        return Array.Empty<TNode>();
    }

    private static IReadOnlyList<TNode> WalkCycleFromSeed<TNode>(
        int seed,
        TNode[] nodes,
        List<int>[] adjacency,
        ReadOnlySpan<int> residualInDegrees,
        Span<byte> color,
        Span<int> parent,
        Span<int> edgeCursor,
        Span<int> stack)
        where TNode : notnull
    {
        int sp = 0;
        stack[sp++] = seed;
        color[seed] = 1;

        while (sp > 0)
        {
            int current = stack[sp - 1];
            int nextNeighbor = AdvanceNextCycleEdge(current, adjacency[current], residualInDegrees, ref edgeCursor[current]);
            if (nextNeighbor < 0)
            {
                color[current] = 2;
                sp--;
                continue;
            }

            if (color[nextNeighbor] == 1)
            {
                return ReconstructCycle(current, nextNeighbor, nodes, parent);
            }

            if (color[nextNeighbor] != 0)
            {
                continue;
            }

            parent[nextNeighbor] = current;
            color[nextNeighbor] = 1;
            stack[sp++] = nextNeighbor;
        }

        return Array.Empty<TNode>();
    }

    private static int AdvanceNextCycleEdge(
        int current,
        List<int> edges,
        ReadOnlySpan<int> residualInDegrees,
        ref int cursor)
    {
        while (cursor < edges.Count)
        {
            int candidate = edges[cursor++];
            if (candidate == current || residualInDegrees[candidate] > 0)
            {
                return candidate;
            }
        }

        return -1;
    }

    private static IReadOnlyList<TNode> ReconstructCycle<TNode>(
        int tailNode,
        int headNode,
        TNode[] nodes,
        ReadOnlySpan<int> parent)
        where TNode : notnull
    {
        var reverse = new List<TNode> { nodes[headNode] };
        int cursor = tailNode;
        while (cursor != headNode && cursor >= 0)
        {
            reverse.Add(nodes[cursor]);
            cursor = parent[cursor];
        }

        reverse.Add(nodes[headNode]);
        reverse.Reverse();
        return reverse;
    }
}
