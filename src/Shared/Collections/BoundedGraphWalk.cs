// =============================================================================
// <copyright file="BoundedGraphWalk.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using Bifrost.Buffers;
#if NETSTANDARD2_0
using Bifrost.Generators.Conventions;
#else
using Bifrost.Conventions;
#endif

namespace Bifrost.Collections;

/// <summary>
/// Enqueue-deduplicated, depth- and visit-bounded iterative BFS/DFS graph frontier backed by a
/// <see cref="PooledArrayLease{T}"/> ring/stack buffer (BFI011, BFI024, BFI026). Prevents <c>O(|E|)</c>
/// duplicate frontier expansion caused by dequeue-time <c>visited.Add</c> checks and enforces deterministic bounds.
/// </summary>
/// <typeparam name="TNode">The graph node identifier or model type.</typeparam>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class BoundedGraphWalk<TNode> : IDisposable
    where TNode : notnull
{
    private readonly HashSet<TNode> visited;
    private readonly int maxVisited;
    private readonly int maxDepth;
    private PooledArrayLease<FrontierEntry> frontier;
    private int head;
    private int count;
    private bool visitLimitExceeded;
    private bool depthLimitExceeded;

    private BoundedGraphWalk(
        IEqualityComparer<TNode>? comparer,
        int initialCapacity,
        int maxVisited,
        int maxDepth)
    {
#if NETSTANDARD2_0
        this.visited = new HashSet<TNode>(comparer);
#else
        this.visited = new HashSet<TNode>(initialCapacity, comparer);
#endif
        this.maxVisited = maxVisited;
        this.maxDepth = maxDepth;
        this.frontier = PooledArrayLease<FrontierEntry>.Rent(Math.Max(initialCapacity, 8));
        this.head = 0;
        this.count = 0;
        this.visitLimitExceeded = false;
        this.depthLimitExceeded = false;
    }

#if NETSTANDARD2_0
    /// <summary>Gets the unique nodes discovered so far.</summary>
    public IReadOnlyCollection<TNode> Visited => this.visited;
#else
    /// <summary>Gets the set of unique nodes discovered so far.</summary>
    public IReadOnlySet<TNode> Visited => this.visited;
#endif

    /// <summary>Gets the number of unique nodes discovered so far.</summary>
    public int VisitedCount => this.visited.Count;

    /// <summary>Gets the number of nodes currently queued in the frontier.</summary>
    public int PendingCount => this.count;

    /// <summary>Gets a value indicating whether an enqueue attempt exceeded <c>maxVisited</c>.</summary>
    public bool VisitLimitExceeded => this.visitLimitExceeded;

    /// <summary>Gets a value indicating whether an enqueue attempt exceeded <c>maxDepth</c>.</summary>
    public bool DepthLimitExceeded => this.depthLimitExceeded;

    /// <summary>Creates a new bounded graph walk frontier.</summary>
    /// <param name="comparer">Optional node equality comparer.</param>
    /// <param name="initialCapacity">Initial frontier capacity hint.</param>
    /// <param name="maxVisited">Hard maximum unique nodes permitted before <see cref="VisitLimitExceeded"/> is set.</param>
    /// <param name="maxDepth">Hard maximum traversal depth permitted before <see cref="DepthLimitExceeded"/> is set.</param>
    /// <returns>A scoped <see cref="BoundedGraphWalk{TNode}"/>.</returns>
    public static BoundedGraphWalk<TNode> Create(
        IEqualityComparer<TNode>? comparer = null,
        int initialCapacity = 16,
        int maxVisited = int.MaxValue,
        int maxDepth = int.MaxValue)
    {
#if NETSTANDARD2_0
        if (initialCapacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(initialCapacity));
        }

        if (maxVisited <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxVisited));
        }

        if (maxDepth < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxDepth));
        }
#else
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxVisited);
        ArgumentOutOfRangeException.ThrowIfNegative(maxDepth);
#endif
        return new BoundedGraphWalk<TNode>(comparer, initialCapacity, maxVisited, maxDepth);
    }

    /// <summary>Marks <paramref name="seed"/> visited without adding it to the frontier.</summary>
    /// <param name="seed">The node to mark as already visited.</param>
    /// <returns><see langword="true"/> if newly marked; <see langword="false"/> if already visited or over limit.</returns>
    public bool MarkVisited(TNode seed)
    {
        if (this.visited.Contains(seed))
        {
            return false;
        }

        if (this.visited.Count >= this.maxVisited)
        {
            this.visitLimitExceeded = true;
            return false;
        }

        return this.visited.Add(seed);
    }

    /// <summary>Determines whether <paramref name="node"/> has already been discovered.</summary>
    /// <param name="node">The node to test.</param>
    /// <returns><see langword="true"/> if already discovered; otherwise <see langword="false"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool HasVisited(TNode node) => this.visited.Contains(node);

    /// <summary>Enqueues <paramref name="node"/> at <paramref name="depth"/> if not yet discovered and within bounds.</summary>
    /// <param name="node">The candidate node.</param>
    /// <param name="depth">The traversal depth of <paramref name="node"/>.</param>
    /// <returns><see langword="true"/> when newly enqueued; <see langword="false"/> if already visited or out of bounds.</returns>
    public bool TryEnqueue(TNode node, int depth = 0)
    {
        if (depth > this.maxDepth)
        {
            this.depthLimitExceeded = true;
            return false;
        }

        if (this.visited.Contains(node))
        {
            return false;
        }

        if (this.visited.Count >= this.maxVisited)
        {
            this.visitLimitExceeded = true;
            return false;
        }

        this.visited.Add(node);
        this.AppendEntry(new FrontierEntry(node, depth));
        return true;
    }

    /// <summary>Enqueues every undiscovered neighbor in <paramref name="neighbors"/> at <paramref name="depth"/>.</summary>
    /// <param name="neighbors">The neighbor span.</param>
    /// <param name="depth">The traversal depth for the neighbors.</param>
    /// <returns>The number of newly enqueued nodes.</returns>
    public int EnqueueAll(ReadOnlySpan<TNode> neighbors, int depth = 0)
    {
        int added = 0;
        for (int i = 0; i < neighbors.Length; i++)
        {
            if (this.TryEnqueue(neighbors[i], depth))
            {
                added++;
            }
        }

        return added;
    }

    /// <summary>Enqueues every undiscovered neighbor in <paramref name="neighbors"/> at <paramref name="depth"/>.</summary>
    /// <typeparam name="TEnumerable">The neighbor collection type.</typeparam>
    /// <param name="neighbors">The neighbor collection.</param>
    /// <param name="depth">The traversal depth for the neighbors.</param>
    /// <returns>The number of newly enqueued nodes.</returns>
    public int EnqueueAll<TEnumerable>(TEnumerable neighbors, int depth = 0)
        where TEnumerable : IEnumerable<TNode>
    {
        int added = 0;
        foreach (TNode neighbor in neighbors)
        {
            if (this.TryEnqueue(neighbor, depth))
            {
                added++;
            }
        }

        return added;
    }

    /// <summary>Dequeues the next node in FIFO (breadth-first) order.</summary>
    /// <param name="node">Receives the dequeued node.</param>
    /// <param name="depth">Receives the node's depth.</param>
    /// <returns><see langword="true"/> when a node was dequeued; <see langword="false"/> when the frontier is empty.</returns>
    public bool TryDequeueBfs(out TNode node, out int depth)
    {
        if (this.count == 0)
        {
            node = default!;
            depth = 0;
            return false;
        }

        var span = this.frontier.Span;
        FrontierEntry entry = span[this.head];
        span[this.head] = default;
        int nextHead = this.head + 1;
        this.head = nextHead == span.Length ? 0 : nextHead;
        this.count--;
        node = entry.Node;
        depth = entry.Depth;
        return true;
    }

    /// <summary>Dequeues the next node in FIFO (breadth-first) order, discarding depth.</summary>
    /// <param name="node">Receives the dequeued node.</param>
    /// <returns><see langword="true"/> when a node was dequeued; <see langword="false"/> when the frontier is empty.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryDequeueBfs(out TNode node) => this.TryDequeueBfs(out node, out _);

    /// <summary>Pops the next node in LIFO (depth-first) order.</summary>
    /// <param name="node">Receives the popped node.</param>
    /// <param name="depth">Receives the node's depth.</param>
    /// <returns><see langword="true"/> when a node was popped; <see langword="false"/> when the frontier is empty.</returns>
    public bool TryPopDfs(out TNode node, out int depth)
    {
        if (this.count == 0)
        {
            node = default!;
            depth = 0;
            return false;
        }

        var span = this.frontier.Span;
        int tailIndex = this.head + this.count - 1;
        if (tailIndex >= span.Length)
        {
            tailIndex -= span.Length;
        }

        FrontierEntry entry = span[tailIndex];
        span[tailIndex] = default;
        this.count--;
        node = entry.Node;
        depth = entry.Depth;
        return true;
    }

    /// <summary>Pops the next node in LIFO (depth-first) order, discarding depth.</summary>
    /// <param name="node">Receives the popped node.</param>
    /// <returns><see langword="true"/> when a node was popped; <see langword="false"/> when the frontier is empty.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryPopDfs(out TNode node) => this.TryPopDfs(out node, out _);

    /// <summary>Returns the pooled frontier array to <see cref="System.Buffers.ArrayPool{T}.Shared"/>.</summary>
    public void Dispose()
    {
        this.frontier.Dispose();
        this.head = 0;
        this.count = 0;
    }

    private void AppendEntry(FrontierEntry entry)
    {
        if (this.count == this.frontier.Length)
        {
            this.GrowFrontier();
        }

        var span = this.frontier.Span;
        int writeIndex = this.head + this.count;
        if (writeIndex >= span.Length)
        {
            writeIndex -= span.Length;
        }

        span[writeIndex] = entry;
        this.count++;
    }

    private void GrowFrontier()
    {
        int oldCapacity = this.frontier.Length;
        int nextCapacity = oldCapacity == 0 ? 16 : oldCapacity * 2;
        var previous = this.frontier;
        this.frontier = PooledArrayLease<FrontierEntry>.Rent(nextCapacity);
        if (this.count > 0)
        {
            var src = previous.Span;
            var dst = this.frontier.Span;
            int firstRun = Math.Min(this.count, oldCapacity - this.head);
            src.Slice(this.head, firstRun).CopyTo(dst);
            int remaining = this.count - firstRun;
            if (remaining > 0)
            {
                src.Slice(0, remaining).CopyTo(dst.Slice(firstRun));
            }
        }

        previous.Dispose();
        this.head = 0;
    }

    private readonly record struct FrontierEntry(TNode Node, int Depth);
}
