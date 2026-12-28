// =============================================================================
// <copyright file="Retry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;

internal static class Retry
#else
namespace Bifrost.Services;

/// <summary>Creates bounded workflow retry policies for a single visit.</summary>
public static class Retry
#endif
{
    internal const int MaximumAttempts = 32;
    internal const long MaximumDelayTicks = (uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond;
    internal const string AttemptRange = "Use 1 to 32 attempts, including the first call.";
    internal const string DelayRange = "Use a delay from zero through 4,294,967,294 milliseconds.";
    internal const string UnsafeRecovery = "Repeated attempts require JobRecovery.Idempotent. Use one attempt for work that requires reconciliation.";
    internal const string DuplicatePolicy = "Specify either retry or policy.Retry for this dispatch.";

    // A job-less budget can be range-checked before it is attached to a workflow dispatch.
    internal static string? Error(int attempts, TimeSpan delay, JobRecovery? recovery = null)
    {
        if (attempts is < 1 or > MaximumAttempts)
        {
            return AttemptRange;
        }

        if (delay.Ticks is < 0 or > MaximumDelayTicks)
        {
            return DelayRange;
        }

        if (attempts > 1 && recovery is not null and not JobRecovery.Idempotent)
        {
            return UnsafeRecovery;
        }

        return null;
    }

#if !BIFROST_ANALYZER
    /// <summary>Allows at most <paramref name="maxAttempts"/> attempts including the first call.</summary>
    /// <param name="maxAttempts">From 1 to 32. A dispatch with multiple attempts requires <see cref="JobRecovery.Idempotent"/>.</param>
    /// <param name="delay">The fixed pause between calls, from zero through 4,294,967,294 milliseconds, the timer limit of <see cref="Task.Delay(TimeSpan)"/>.</param>
    /// <returns>A portable visit policy. A successful attempt ends the retry sequence.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The attempt count or delay lies outside its range.</exception>
    public static RetryPolicy UpTo(int maxAttempts, TimeSpan delay = default)
    {
        Validate(maxAttempts, delay);
        return new RetryPolicy(maxAttempts, delay);
    }

    internal static VisitPolicy<TState>? Apply<TState>(VisitPolicy<TState>? policy, RetryPolicy? retry)
    {
        if (retry is not null && policy?.Retry is not null)
        {
            throw new ArgumentException(DuplicatePolicy, nameof(retry));
        }

        return retry is null ? policy : (policy ?? new VisitPolicy<TState>()) with { Retry = retry };
    }

    internal static void Validate(RetryPolicy? policy, JobRecovery job)
    {
        if (policy is { } budget)
        {
            Validate(budget.MaxAttempts, budget.Delay, job);
        }
    }

    private static void Validate(int maxAttempts, TimeSpan delay, JobRecovery? job = null)
    {
        switch (Error(maxAttempts, delay, job))
        {
            case AttemptRange:
                throw new ArgumentOutOfRangeException(nameof(maxAttempts), maxAttempts, AttemptRange);
            case DelayRange:
                throw new ArgumentOutOfRangeException(nameof(delay), delay, DelayRange);
            case UnsafeRecovery:
                throw new ArgumentException(UnsafeRecovery, nameof(job));
        }
    }
#endif
}
