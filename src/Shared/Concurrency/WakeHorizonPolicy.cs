// =============================================================================
// <copyright file="WakeHorizonPolicy.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <summary>
/// Canonical owner (U-16, U-21, BFI005) for computing exact wake-timer targets from database wait
/// horizons without artificial positive padding.
/// </summary>
internal static class WakeHorizonPolicy
{
    /// <summary>
    /// Returns the exact timer target for <paramref name="dueAt"/> relative to <paramref name="now"/>:
    /// immediate (<paramref name="now"/>) when already due, otherwise <paramref name="dueAt"/> with zero padding.
    /// </summary>
    internal static DateTimeOffset ExactTarget(DateTimeOffset dueAt, DateTimeOffset now) =>
        dueAt <= now ? now : dueAt;

    /// <summary>
    /// Returns a bounded backoff wake target after a sweep failure or transient slot contention.
    /// Never used for normal due-wait horizon scheduling, which must call <see cref="ExactTarget"/>.
    /// </summary>
    internal static DateTimeOffset RetryBackoffTarget(DateTimeOffset now, TimeSpan delay) =>
        delay <= TimeSpan.Zero ? now : now + delay;
}
