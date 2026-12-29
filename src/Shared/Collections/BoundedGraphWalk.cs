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
internal readonly struct BoundedGraphWalk<TNode> : IDisposable
    where TNode : notnull
{
    internal const int MaxCachedNodes = 4096;

    [ThreadStatic]
    private static Traversal? idle;

    private readonly Traversal traversal;
    private readonly PooledLeaseToken lease;

    private BoundedGraphWalk(Traversal traversal)
    {
        this.traversal = traversal;
        this.lease = PooledLeaseToken.Acquire();
    }

    private Traversal Active => this.lease.IsActive
        ? this.traversal
        : throw new ObjectDisposedException(nameof(BoundedGraphWalk<TNode>));

    /// <summary>Gets a view over the discovered nodes for the lifetime of this walk.</summary>
    public VisitedNodes Visited => new(this);

    /// <summary>Gets the number of unique nodes discovered so far.</summary>
    public int VisitedCount => this.Active.Seen.Count;

    /// <summary>Gets the number of nodes currently queued in the frontier.</summary>
    public int PendingCount => this.Active.Count;

    /// <summary>Gets a value indicating whether an enqueue attempt exceeded the visit limit.</summary>
    public bool VisitLimitExceeded => this.Active.VisitLimitExceeded;

    /// <summary>Gets a value indicating whether an enqueue attempt exceeded the depth limit.</summary>
    public bool DepthLimitExceeded => this.Active.DepthLimitExceeded;

    /// <summary>
    /// Starts a graph walk. Reentrant walks take separate state. The idle slot holds only small,
    /// empty sets with a process-wide comparer, never a user comparer or its graph.
    /// </summary>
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
        int capacity = Math.Min(maxVisited, Math.Max(initialCapacity, 8));
        var state = TakeTraversal(comparer ?? EqualityComparer<TNode>.Default, capacity);
        state.MaxVisited = maxVisited;
        state.MaxDepth = maxDepth;
        state.Frontier = PooledArrayLease<FrontierEntry>.Rent(capacity);
        return new BoundedGraphWalk<TNode>(state);
    }

    private static Traversal TakeTraversal(IEqualityComparer<TNode> comparer, int capacity)
    {
        if (idle is not { } cached || !ReferenceEquals(cached.Comparer, comparer))
        {
            return new Traversal(comparer, capacity);
        }

        idle = null;
        return cached;
    }

    /// <summary>Marks a seed visited without adding it to the frontier.</summary>
    public bool MarkVisited(TNode seed) => this.Active.Discover(seed);

    /// <summary>Determines whether a node has already been discovered.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool HasVisited(TNode node) => this.Active.Seen.Contains(node);

    /// <summary>Enqueues a previously undiscovered node if it fits both bounds.</summary>
    public bool TryEnqueue(TNode node, int depth = 0)
    {
        var state = this.Active;
        if (depth > state.MaxDepth)
        {
            state.DepthLimitExceeded = true;
            return false;
        }

        if (!state.Discover(node))
        {
            return false;
        }

        if (state.Count == state.Frontier.Length)
        {
            state.Grow();
        }

        state.Frontier[state.Position(state.Count)] = new FrontierEntry(node, depth);
        state.Count++;
        return true;
    }

    /// <summary>Enqueues the undiscovered neighbors and returns the number accepted.</summary>
    public int EnqueueAll(ReadOnlySpan<TNode> neighbors, int depth = 0)
    {
        int added = 0;
        foreach (var neighbor in neighbors)
        {
            added += this.TryEnqueue(neighbor, depth) ? 1 : 0;
        }

        return added;
    }

    /// <summary>Dequeues the oldest entry in breadth-first order.</summary>
    public bool TryDequeueBfs(out TNode node, out int depth) => this.Active.Take(true, out node, out depth);

    /// <summary>Dequeues the oldest entry without its depth.</summary>
    public bool TryDequeueBfs(out TNode node) => this.TryDequeueBfs(out node, out _);

    /// <summary>Pops the newest entry in depth-first order.</summary>
    public bool TryPopDfs(out TNode node, out int depth) => this.Active.Take(false, out node, out depth);

    /// <summary>Pops the newest entry without its depth.</summary>
    public bool TryPopDfs(out TNode node) => this.TryPopDfs(out node, out _);

    /// <summary>Returns the frontier and releases every reference to a discovered node.</summary>
    public void Dispose()
    {
        if (!this.lease.TryRelease())
        {
            return;
        }

        var state = this.traversal;
        state.Frontier.Dispose();
        state.Frontier = default;
        bool cacheable = state.Seen.Count <= MaxCachedNodes && state.Reusable && idle is null;
        state.Seen.Clear();
        if (!cacheable)
        {
            return;
        }

        state.Head = 0;
        state.Count = 0;
        state.VisitLimitExceeded = false;
        state.DepthLimitExceeded = false;
        idle = state;
    }

    /// <summary>Enumerates discovered nodes without boxing the hash set enumerator.</summary>
    internal readonly struct VisitedNodes(BoundedGraphWalk<TNode> walk)
    {
        public HashSet<TNode>.Enumerator GetEnumerator() => walk.Active.Seen.GetEnumerator();
    }

    internal static bool CanCacheComparer(IEqualityComparer<TNode> comparer) =>
        ReferenceEquals(comparer, EqualityComparer<TNode>.Default) ||
#if !NETSTANDARD2_0
        ReferenceEquals(comparer, ReferenceEqualityComparer.Instance) ||
#endif
        ReferenceEquals(comparer, StringComparer.Ordinal) ||
        ReferenceEquals(comparer, StringComparer.OrdinalIgnoreCase);

    private sealed class Traversal
    {
        internal readonly IEqualityComparer<TNode> Comparer;
        internal readonly HashSet<TNode> Seen;
        internal readonly bool Reusable;
        internal PooledArrayLease<FrontierEntry> Frontier;
        internal int MaxVisited;
        internal int MaxDepth;
        internal int Head;
        internal int Count;
        internal bool VisitLimitExceeded;
        internal bool DepthLimitExceeded;

        internal Traversal(IEqualityComparer<TNode> comparer, int capacity)
        {
            this.Comparer = comparer;
            this.Reusable = capacity <= MaxCachedNodes && CanCacheComparer(comparer);
#if NETSTANDARD2_0
            this.Seen = new HashSet<TNode>(comparer);
#else
            this.Seen = new HashSet<TNode>(capacity, comparer);
#endif
        }

        internal bool Discover(TNode node)
        {
            if (this.Seen.Count < this.MaxVisited)
            {
                return this.Seen.Add(node);
            }

            this.VisitLimitExceeded |= !this.Seen.Contains(node);
            return false;
        }

        /// <summary>Computes the circular index without adding two unbounded indexes.</summary>
        internal int Position(int offset)
        {
            int remaining = this.Frontier.Length - this.Head;
            return offset < remaining ? this.Head + offset : offset - remaining;
        }

        /// <summary>A failed read has no node to return. Its caller must check the result.</summary>
        internal bool Take(bool oldest, out TNode node, out int depth)
        {
            if (this.Count == 0)
            {
                node = default!;
                depth = 0;
                return false;
            }

            int position = oldest ? this.Head : this.Position(this.Count - 1);
            var entry = this.Frontier[position];
            this.Frontier[position] = default;
            this.Head = oldest ? this.Position(1) : this.Head;
            this.Count--;
            node = entry.Node;
            depth = entry.Depth;
            return true;
        }

        internal void Grow()
        {
            using var previous = this.Frontier;
            int capacity = (int)Math.Min(this.MaxVisited, previous.Length * 2L);
            this.Frontier = PooledArrayLease<FrontierEntry>.Rent(capacity);
            var source = previous.Span;
            var target = this.Frontier.Span;
            int end = previous.Length - this.Head;
            source.Slice(this.Head).CopyTo(target);
            source.Slice(0, this.Head).CopyTo(target.Slice(end));
            this.Head = 0;
        }
    }

    private readonly struct FrontierEntry(TNode node, int depth)
    {
        public TNode Node { get; } = node;

        public int Depth { get; } = depth;
    }
}
