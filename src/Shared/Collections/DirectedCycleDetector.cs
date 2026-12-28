// =============================================================================
// <copyright file="DirectedCycleDetector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using System.Threading;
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
        return Detect(nodes, getOutgoing, comparer, capturePath: false, out _);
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
        return Detect(nodes, getOutgoing, comparer, capturePath: true, out cyclePath);
    }

    /// <summary>
    /// Returns the first ordered cycle through each cyclic node, starting and ending at that node.
    /// Peels acyclic roots once. Each remaining search examines each outgoing edge at most once.
    /// </summary>
    /// <typeparam name="TNode">The node identifier type.</typeparam>
    /// <param name="nodes">All nodes in declaration order.</param>
    /// <param name="getOutgoing">Ordered neighbors of a node.</param>
    /// <param name="cancellationToken">Cancellation for the individual witness searches.</param>
    /// <param name="comparer">Optional equality comparer.</param>
    /// <returns>Closed witness paths keyed only by nodes that participate in a cycle.</returns>
    public static Dictionary<TNode, IReadOnlyList<TNode>> FindCyclesByNode<TNode>(
        IReadOnlyList<TNode> nodes,
        Outgoing<TNode> getOutgoing,
        CancellationToken cancellationToken,
        IEqualityComparer<TNode>? comparer = null)
        where TNode : notnull
    {
        cancellationToken.ThrowIfCancellationRequested();
        var cycles = new Dictionary<TNode, IReadOnlyList<TNode>>(comparer);
        Detect(nodes, getOutgoing, comparer, capturePath: true, out _, cycles, cancellationToken);
        return cycles;
    }

    private static bool Detect<TNode>(
        IReadOnlyList<TNode> nodes,
        Outgoing<TNode> getOutgoing,
        IEqualityComparer<TNode>? comparer,
        bool capturePath,
        out IReadOnlyList<TNode> cyclePath,
        Dictionary<TNode, IReadOnlyList<TNode>>? cycles = null,
        CancellationToken cancellationToken = default)
        where TNode : notnull
    {
        ValidateArguments(nodes, getOutgoing);
        cyclePath = Array.Empty<TNode>();
        if (nodes.Count == 0)
        {
            return false;
        }

        using var graph = IndexedGraph<TNode>.Rent(nodes.Count, comparer ?? EqualityComparer<TNode>.Default);
        graph.IndexNodes(nodes);
        int count = graph.Nodes.Count;
        using var degrees = PooledArrayLease<int>.RentCleared(count);
        using var offsets = PooledArrayLease<int>.Rent(checked(count + 1));
        graph.IndexEdges(getOutgoing, degrees.Span, offsets.Span);
        var edges = new Adjacency(offsets.Span, graph.Targets);
        if (PeelZeroInDegreeNodes(edges, degrees.Span) == count)
        {
            return false;
        }

        if (!capturePath)
        {
            return true;
        }

        if (cycles is not null)
        {
            CollectCyclesByNode(graph.Nodes, edges, degrees.Span, cycles, cancellationToken);
            return cycles.Count > 0;
        }

        cyclePath = ExtractCycleWitness(graph.Nodes, edges, degrees.Span);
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

    /// <summary>
    /// Snapshot each callback span before the next call can reuse its backing storage. Offsets keep
    /// each vertex's edges contiguous in one rental, including parallel edges and zero-length rows.
    /// </summary>
    private readonly ref struct Adjacency(ReadOnlySpan<int> offsets, ReadOnlySpan<int> targets)
    {
        private readonly ReadOnlySpan<int> starts = offsets;
        private readonly ReadOnlySpan<int> items = targets;

        internal ReadOnlySpan<int> this[int index] =>
            this.items.Slice(this.starts[index], this.starts[index + 1] - this.starts[index]);
    }

    [ResourcePrimitive]
    private sealed class IndexedGraph<TNode> : IDisposable
        where TNode : notnull
    {
        [ThreadStatic]
        private static IndexedGraph<TNode>? idle;

        private readonly Dictionary<TNode, int> index;
        private readonly IEqualityComparer<TNode> comparer;
        private PooledArrayLease<int> targets;

        private IndexedGraph(int capacity, IEqualityComparer<TNode> comparer)
        {
            this.comparer = comparer;
            this.index = new Dictionary<TNode, int>(capacity, comparer);
            this.Nodes = new List<TNode>(capacity);
        }

        internal List<TNode> Nodes { get; }

        internal ReadOnlySpan<int> Targets => this.targets.Span;

        internal static IndexedGraph<TNode> Rent(int capacity, IEqualityComparer<TNode> comparer)
        {
            if (idle is not { } cached || !ReferenceEquals(cached.comparer, comparer))
            {
                return new IndexedGraph<TNode>(capacity, comparer);
            }

            idle = null;
            return cached;
        }

        public void Dispose()
        {
            this.targets.Dispose();
            this.targets = default;
            if (this.Nodes.Capacity > BoundedGraphWalk<TNode>.MaxCachedNodes ||
                idle is not null || !BoundedGraphWalk<TNode>.CanCacheComparer(this.comparer))
            {
                return;
            }

            this.Nodes.Clear();
            this.index.Clear();
            idle = this;
        }

        internal void IndexNodes(IReadOnlyList<TNode> nodes)
        {
            for (int i = 0; i < nodes.Count; i++)
            {
                TNode node = nodes[i];
#if NETSTANDARD2_0
                if (this.index.ContainsKey(node))
                {
                    continue;
                }

                this.index.Add(node, this.Nodes.Count);
#else
                if (!this.index.TryAdd(node, this.Nodes.Count))
                {
                    continue;
                }
#endif
                this.Nodes.Add(node);
            }
        }

        internal void IndexEdges(Outgoing<TNode> getOutgoing, Span<int> degrees, Span<int> offsets)
        {
            this.targets = PooledArrayLease<int>.Rent(this.Nodes.Count);
            int written = 0;
            offsets[0] = 0;
            for (int i = 0; i < this.Nodes.Count; i++)
            {
                written = this.Append(getOutgoing(this.Nodes[i]), degrees, written);
                offsets[i + 1] = written;
            }
        }

        private int Append(ReadOnlySpan<TNode> neighbors, Span<int> degrees, int written)
        {
            var buffer = this.targets.Span;
            foreach (TNode neighbor in neighbors)
            {
                if (!this.index.TryGetValue(neighbor, out int target))
                {
                    continue;
                }

                if (written == buffer.Length)
                {
                    buffer = this.Grow();
                }

                buffer[written++] = target;
                degrees[target]++;
            }

            return written;
        }

        private Span<int> Grow()
        {
            var previous = this.targets;
            this.targets = PooledArrayLease<int>.Rent(checked(previous.Length * 2));
            previous.Span.CopyTo(this.targets.Span);
            previous.Dispose();
            return this.targets.Span;
        }
    }

    private static int PeelZeroInDegreeNodes(Adjacency adjacency, Span<int> inDegrees)
    {
        using var queue = PooledArrayLease<int>.Rent(inDegrees.Length);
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
        ReadOnlySpan<int> edges,
        Span<int> inDegrees,
        Span<int> queue,
        ref int tail)
    {
        for (int i = 0; i < edges.Length; i++)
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
        List<TNode> nodes,
        Adjacency adjacency,
        ReadOnlySpan<int> residualInDegrees)
        where TNode : notnull
    {
        int count = nodes.Count;
        using var color = PooledArrayLease<byte>.RentCleared(count);
        using var edgeCursor = PooledArrayLease<int>.RentCleared(count);
        using var stack = PooledArrayLease<int>.Rent(count);

        for (int start = 0; start < count; start++)
        {
            if (residualInDegrees[start] <= 0 || color[start] != 0)
            {
                continue;
            }

            var found = WalkCycleFromSeed(start, nodes, adjacency, residualInDegrees, color.Span, edgeCursor.Span, stack.Span);
            if (found.Count > 0)
            {
                return found;
            }
        }

        return Array.Empty<TNode>();
    }

    private static void CollectCyclesByNode<TNode>(
        List<TNode> nodes,
        Adjacency adjacency,
        ReadOnlySpan<int> degrees,
        Dictionary<TNode, IReadOnlyList<TNode>> cycles,
        CancellationToken cancellationToken)
        where TNode : notnull
    {
        using var color = PooledArrayLease<byte>.Rent(nodes.Count);
        using var cursor = PooledArrayLease<int>.Rent(nodes.Count);
        using var stack = PooledArrayLease<int>.Rent(nodes.Count);
        for (int start = 0; start < nodes.Count; start++)
        {
            if (degrees[start] <= 0)
            {
                continue;
            }

            color.Span.Clear();
            cursor.Span.Clear();
            var path = WalkCycleFromSeed(
                start, nodes, adjacency, degrees, color.Span, cursor.Span, stack.Span,
                requireSeed: true, cancellationToken);
            if (path.Count > 0)
            {
                cycles.Add(nodes[start], path);
            }
        }
    }

    private static IReadOnlyList<TNode> WalkCycleFromSeed<TNode>(
        int seed,
        List<TNode> nodes,
        Adjacency adjacency,
        ReadOnlySpan<int> residualInDegrees,
        Span<byte> color,
        Span<int> edgeCursor,
        Span<int> stack,
        bool requireSeed = false,
        CancellationToken cancellationToken = default)
        where TNode : notnull
    {
        int sp = 0;
        stack[sp++] = seed;
        color[seed] = 1;

        while (sp > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int current = stack[sp - 1];
            int nextNeighbor = AdvanceNextCycleEdge(current, adjacency[current], residualInDegrees, ref edgeCursor[current]);
            if (nextNeighbor < 0)
            {
                color[current] = 2;
                sp--;
                continue;
            }

            if (color[nextNeighbor] == 1 && (!requireSeed || nextNeighbor == seed))
            {
                return ReconstructCycle(stack.Slice(0, sp), nextNeighbor, nodes);
            }

            if (color[nextNeighbor] != 0)
            {
                continue;
            }

            color[nextNeighbor] = 1;
            stack[sp++] = nextNeighbor;
        }

        return Array.Empty<TNode>();
    }

    private static int AdvanceNextCycleEdge(
        int current,
        ReadOnlySpan<int> edges,
        ReadOnlySpan<int> residualInDegrees,
        ref int cursor)
    {
        while (cursor < edges.Length)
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
        ReadOnlySpan<int> path,
        int headNode,
        List<TNode> nodes)
        where TNode : notnull
    {
        int first = path.IndexOf(headNode);
        var cycle = new TNode[path.Length - first + 1];
        for (int i = first; i < path.Length; i++)
        {
            cycle[i - first] = nodes[path[i]];
        }

        cycle[cycle.Length - 1] = nodes[headNode];
        return cycle;
    }
}
