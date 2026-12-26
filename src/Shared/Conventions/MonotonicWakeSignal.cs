// =============================================================================
// <copyright file="MonotonicWakeSignal.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System.Threading;

namespace Bifrost.Conventions.Shared;

/// <summary>
/// A zero-allocation, ABA-free monotonic wake signal (DR-32, U-10, U-16).
/// Replaces cross-thread boolean dirty/wake flags whose check-then-clear sequence
/// drops concurrent publications.
/// </summary>
internal sealed class MonotonicWakeSignal
{
    private long publishedSequence;
    private long drainedSequence;

    /// <summary>Gets the current published sequence number.</summary>
    public long PublishedSequence => Volatile.Read(ref this.publishedSequence);

    /// <summary>Gets the highest sequence number completely drained.</summary>
    public long DrainedSequence => Volatile.Read(ref this.drainedSequence);

    /// <summary>Gets a value indicating whether at least one published wake has not been drained.</summary>
    public bool HasPendingWork => Volatile.Read(ref this.publishedSequence) != Volatile.Read(ref this.drainedSequence);

    /// <summary>Records a new wake publication, monotonically advancing the published sequence.</summary>
    /// <returns>The new published sequence number.</returns>
    public long Publish() => Interlocked.Increment(ref this.publishedSequence);

    /// <summary>Captures the current published sequence prior to beginning a drain pass.</summary>
    /// <returns>An immutable observation token to pass to <see cref="TryCompleteDrain"/>.</returns>
    public WakeObservation Observe() => new(Volatile.Read(ref this.publishedSequence));

    /// <summary>
    /// Attempts to mark <paramref name="observed"/> as drained. Succeeds only if no new
    /// publication occurred after <see cref="Observe"/> was called.
    /// </summary>
    /// <param name="observed">The observation captured before the drain pass.</param>
    /// <returns>
    /// <see langword="true"/> when all publications through <paramref name="observed"/> are drained
    /// and no newer publication arrived; <see langword="false"/> when the caller must drain again.
    /// </returns>
    public bool TryCompleteDrain(WakeObservation observed)
    {
        if (Volatile.Read(ref this.publishedSequence) != observed.Sequence)
        {
            return false;
        }

        while (true)
        {
            var currentDrained = Volatile.Read(ref this.drainedSequence);
            if (currentDrained >= observed.Sequence)
            {
                break;
            }

            if (Interlocked.CompareExchange(ref this.drainedSequence, observed.Sequence, currentDrained) == currentDrained)
            {
                break;
            }
        }

        // Full memory barrier via Interlocked.Read ensures any concurrent Publish() that raced with
        // the drainedSequence update is observed here and forces one more drain pass.
        return Interlocked.Read(ref this.publishedSequence) == observed.Sequence;
    }

    /// <summary>An immutable zero-allocation observation of the published sequence before a drain pass.</summary>
    /// <param name="Sequence">The sequence number observed.</param>
    internal readonly record struct WakeObservation(long Sequence);
}
