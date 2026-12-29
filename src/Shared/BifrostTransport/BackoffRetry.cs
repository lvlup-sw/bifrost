// =============================================================================
// <copyright file="BackoffRetry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Conventions;

namespace Bifrost.Transport;

/// <summary>
/// Zero-delegate, <see cref="TimeProvider"/>-driven retry policy for faults that are not PostgreSQL faults (BFI026).
/// The caller classifies the exception. This type owns the attempt budget, the backoff window and the wait.
/// <c>PostgresTransientRetry</c> owns every retry of a PostgreSQL transaction.
/// </summary>
/// <remarks>
/// The default wait is the full <see cref="RetryTiming.Window"/> of the attempt, without jitter, so a caller never
/// waits less than its stated backoff. A caller that wants jitter passes a delay that it sampled from <see cref="RetryTiming"/>.
/// The struct counts attempts in place. Keep it in one local and do not copy it between attempts.
/// </remarks>
[RetryPolicy]
internal struct BackoffRetry
{
    /// <summary>The attempt limit of a supervised loop that ends only with its lifetime.</summary>
    internal const int Unlimited = int.MaxValue;

    private readonly TimeProvider? clock;
    private readonly TimeSpan initialBackoff;
    private readonly TimeSpan maximumBackoff;
    private readonly int maxAttempts;
    private int attempt;

    private BackoffRetry(TimeProvider? clock, TimeSpan initialBackoff, TimeSpan maximumBackoff, int maxAttempts)
    {
        this.clock = clock;
        this.initialBackoff = initialBackoff;
        this.maximumBackoff = maximumBackoff;
        this.maxAttempts = maxAttempts;
        this.attempt = 1;
    }

    /// <summary>Gets the 1-based index of the current attempt.</summary>
    public readonly int Attempt => this.attempt;

    /// <summary>Gets a value indicating whether the budget allows an attempt after the current one.</summary>
    public readonly bool CanRetry => this.maxAttempts == Unlimited || this.attempt < this.maxAttempts;

    /// <summary>Starts a policy at the first attempt.</summary>
    /// <param name="clock">The clock that drives each wait.</param>
    /// <param name="initialBackoff">The wait before the second attempt. Zero repeats at once.</param>
    /// <param name="maximumBackoff">The limit of the doubling wait. Without it, each wait equals <paramref name="initialBackoff"/>.</param>
    /// <param name="maxAttempts">The total number of attempts, including the first.</param>
    /// <returns>The policy.</returns>
    public static BackoffRetry Start(
        TimeProvider clock,
        TimeSpan initialBackoff,
        TimeSpan? maximumBackoff = null,
        int maxAttempts = Unlimited)
    {
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentOutOfRangeException.ThrowIfLessThan(initialBackoff, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxAttempts, 1);
        TimeSpan maximum = maximumBackoff ?? initialBackoff;
        ArgumentOutOfRangeException.ThrowIfLessThan(maximum, initialBackoff, nameof(maximumBackoff));
        return new BackoffRetry(clock, initialBackoff, maximum, maxAttempts);
    }

    /// <summary>Starts a bounded policy that never waits, so it needs no clock.</summary>
    /// <param name="maxAttempts">The total number of attempts, including the first.</param>
    /// <returns>The policy.</returns>
    public static BackoffRetry Immediate(int maxAttempts)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxAttempts, 1);
        return new BackoffRetry(null, TimeSpan.Zero, TimeSpan.Zero, maxAttempts);
    }

    /// <summary>
    /// Decides in a catch filter whether the attempt that threw may run again. A caller that must not retry after its
    /// lifetime ends tests its own token beside this gate, because some loops log the last fault and then end quietly.
    /// </summary>
    /// <param name="error">The caught exception, which the caller classified as repeatable.</param>
    /// <returns><see langword="true"/> when the caller must wait and repeat the attempt.</returns>
    public readonly bool ShouldRetry(Exception error)
    {
        ArgumentNullException.ThrowIfNull(error);
        return this.CanRetry;
    }

    /// <summary>Advances to the next attempt and waits for the backoff window of the current one.</summary>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes after the wait.</returns>
    public ValueTask DelayNextAsync(CancellationToken cancellationToken) =>
        this.DelayNextAsync(this.NextBackoff(), cancellationToken);

    /// <summary>Advances to the next attempt and waits for a delay that the caller chose. Zero does not wait.</summary>
    /// <param name="delay">The delay.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes after the wait.</returns>
    public ValueTask DelayNextAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        this.Advance();
        return delay == TimeSpan.Zero
            ? ValueTask.CompletedTask
            : new ValueTask(Task.Delay(delay, this.Clock, cancellationToken));
    }

    /// <summary>Advances like <see cref="DelayNextAsync(CancellationToken)"/>, but reports cancellation as a result.</summary>
    /// <param name="cancellationToken">Ends the wait.</param>
    /// <returns><see langword="false"/> when the token ended the wait and the loop must stop.</returns>
    public ValueTask<bool> TryDelayNextAsync(CancellationToken cancellationToken)
    {
        TimeSpan delay = this.NextBackoff();
        this.Advance();
        return delay == TimeSpan.Zero
            ? ValueTask.FromResult(!cancellationToken.IsCancellationRequested)
            : WaitAsync(delay, this.Clock, cancellationToken);
    }

    /// <summary>Advances like <see cref="TryDelayNextAsync(CancellationToken)"/>, and a completed wake ends the wait early.</summary>
    /// <param name="wake">The signal that makes another attempt worthwhile before the backoff ends.</param>
    /// <param name="cancellationToken">Ends the wait.</param>
    /// <returns><see langword="false"/> when the token ended the wait and the loop must stop.</returns>
    public ValueTask<bool> TryDelayNextAsync(Task wake, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(wake);
        TimeSpan delay = this.NextBackoff();
        this.Advance();
        return delay == TimeSpan.Zero
            ? ValueTask.FromResult(!cancellationToken.IsCancellationRequested)
            : WaitAsync(wake, delay, this.Clock, cancellationToken);
    }

    private readonly TimeProvider Clock =>
        this.clock ?? throw new InvalidOperationException("An immediate retry policy cannot wait.");

    private readonly TimeSpan NextBackoff() =>
        this.initialBackoff == TimeSpan.Zero
            ? TimeSpan.Zero
            : RetryTiming.Window(this.attempt, this.initialBackoff, this.maximumBackoff);

    private void Advance() => this.attempt += this.attempt == int.MaxValue ? 0 : 1;

    private static async ValueTask<bool> WaitAsync(TimeSpan delay, TimeProvider clock, CancellationToken cancellationToken)
    {
        await Task.Delay(delay, clock, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return !cancellationToken.IsCancellationRequested;
    }

    private static async ValueTask<bool> WaitAsync(
        Task wake, TimeSpan delay, TimeProvider clock, CancellationToken cancellationToken)
    {
        await wake.WaitAsync(delay, clock, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return !cancellationToken.IsCancellationRequested;
    }
}
