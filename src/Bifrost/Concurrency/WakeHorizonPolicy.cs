// =============================================================================
// <copyright file="WakeHorizonPolicy.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <summary>
/// Schedules the earliest durable wait or lease expiry without rounding its timestamp.
/// A sweep that still sees a past deadline can be blocked on capacity, a row lock or
/// clock skew. Only in that case do we back off from the observation time to avoid a spin.
/// </summary>
internal static class WakeHorizonPolicy
{
    /// <summary>Clamp a past instant to the observation time without rounding a future target.</summary>
    internal static DateTimeOffset ExactTarget(DateTimeOffset dueAt, DateTimeOffset now) =>
        dueAt <= now ? now : dueAt;

    /// <summary>Bound an explicit retry after a failed or obstructed attempt.</summary>
    internal static DateTimeOffset RetryBackoffTarget(DateTimeOffset now, TimeSpan delay)
    {
        if (delay <= TimeSpan.Zero)
        {
            return now;
        }

        return DateTimeOffset.MaxValue - now < delay ? DateTimeOffset.MaxValue : now.ToUniversalTime() + delay;
    }

    /// <summary>A post-sweep deadline in the past was not claimable. Bound retries only in that case.</summary>
    internal static DateTimeOffset AfterSweep(DateTimeOffset dueAt, DateTimeOffset observedAt, bool repeated = false)
    {
        if (dueAt >= observedAt)
        {
            return ExactTarget(dueAt, observedAt);
        }

        var backoff = TimeSpan.FromMilliseconds(repeated ? 50 : 15);
        return RetryBackoffTarget(observedAt, backoff);
    }
}
