// =============================================================================
// <copyright file="ConcurrentPriorityQueueOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <summary>Controls processor-neighborhood stripe locality routing.</summary>
public enum PriorityQueueLocalityMode
{
    /// <summary>
    /// Automatically enables cluster-local routing when producers span two or more hardware LLC/NUMA
    /// clusters and disperses uniformly for single-cluster fan-out.
    /// </summary>
    Auto = 0,

    /// <summary>Always biases routing toward the calling processor's local stripe neighborhood when supported.</summary>
    Enabled = 1,

    /// <summary>Always routes uniformly across all stripes.</summary>
    Disabled = 2,
}

/// <summary>Controls how physical sub-queue stripes are allocated.</summary>
public enum PriorityQueueStripeAllocation
{
    /// <summary>
    /// Allocates all stripes and the contiguous cache-line-aligned top-priority arena up front for
    /// maximum steady-state throughput.
    /// </summary>
    Eager = 0,

    /// <summary>
    /// Defers physical stripe allocation until first insertion into each stripe for short-lived,
    /// high-cardinality overflow queues.
    /// </summary>
    Lazy = 1,
}

/// <summary>Explicit construction settings for a relaxed MultiQueue priority queue.</summary>
/// <typeparam name="TPriority">The priority type.</typeparam>
public sealed class ConcurrentPriorityQueueOptions<TPriority>
{
    /// <summary>Gets the hard item limit, or <see langword="null"/> for unbounded admission.</summary>
    public int? Capacity { get; init; }

    /// <summary>
    /// Gets the expected number of concurrent producers and consumers accessing this queue.
    /// Resolved to a fixed <c>RoundUpToPowerOf2(4 × ConcurrencyLevel)</c> stripe count. Mutually
    /// exclusive with <see cref="StripeCount"/>. When both are <see langword="null"/>, the queue
    /// uses elastic sizing that starts at up to <c>16</c> active stripes and expands up to
    /// <c>RoundUpToPowerOf2(4 × Environment.ProcessorCount)</c> (capped at <c>1024</c>) under lock
    /// contention, contracting back when contention subsides.
    /// </summary>
    public int? ConcurrencyLevel { get; init; }

    /// <summary>
    /// Gets an explicit fixed stripe count override (rounded up to a power of two). Mutually
    /// exclusive with <see cref="ConcurrencyLevel"/>.
    /// </summary>
    public int? StripeCount { get; init; }

    /// <summary>
    /// Gets an explicit number of consecutive operations reusing a sampled selection, from <c>1</c>
    /// through <c>8</c>. When <see langword="null"/> (the default), stickiness stays at <c>1</c> under
    /// normal operation and temporarily adapts (<c>1 → 2 → 4</c>) under sustained contention once the
    /// active stripe horizon reaches its ceiling, decaying back to <c>1</c> when contention subsides.
    /// </summary>
    public int? Stickiness { get; init; }

    /// <summary>
    /// Gets the per-stripe insertion/deletion buffer capacity, from <c>0</c> (disabled) through <c>16</c>.
    /// When <see langword="null"/> (the default), resolves to <c>8</c> on multi-stripe queues and
    /// <c>0</c> on single-stripe queues.
    /// </summary>
    public int? BufferCapacity { get; init; }

    /// <summary>Gets the priority comparer; <see langword="null"/> selects <see cref="Comparer{T}.Default"/>.</summary>
    public IComparer<TPriority>? Comparer { get; init; }

    /// <summary>
    /// Gets the processor-neighborhood locality routing mode. Defaults to
    /// <see cref="PriorityQueueLocalityMode.Auto"/>.
    /// </summary>
    public PriorityQueueLocalityMode LocalityMode { get; init; } = PriorityQueueLocalityMode.Auto;

    /// <summary>
    /// Gets the stripe allocation strategy. Defaults to <see cref="PriorityQueueStripeAllocation.Eager"/>.
    /// </summary>
    public PriorityQueueStripeAllocation StripeAllocation { get; init; } = PriorityQueueStripeAllocation.Eager;
}
