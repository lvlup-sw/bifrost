// =============================================================================
// <copyright file="WakeHorizonPolicyTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;

namespace Bifrost.Tests.Execution;

public sealed class WakeHorizonPolicyTests
{
    /// <summary>Neither a fresh sweep nor a previous blocked wait may move the next deadline.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TheNextDeadlineIsExactEvenAtTheTickBoundary(bool repeated)
    {
        var observed = DateTimeOffset.UnixEpoch;
        var instant = observed.AddTicks(1).ToOffset(TimeSpan.FromHours(-3));
        var target = WakeHorizonPolicy.AfterSweep(instant, observed, repeated);
        await Assert.That(target.EqualsExact(instant)).IsTrue();
        await Assert.That(WakeHorizonPolicy.AfterSweep(observed, observed, repeated)).IsEqualTo(observed);
    }

    [Test]
    public async Task OnlyPastDueWorkCanBackOffFromTheObservedTime()
    {
        var observed = DateTimeOffset.UnixEpoch.AddDays(1);
        var due = DateTimeOffset.UnixEpoch;
        await Assert.That(WakeHorizonPolicy.AfterSweep(due, observed)).IsEqualTo(observed.AddMilliseconds(15));
        await Assert.That(WakeHorizonPolicy.AfterSweep(due, observed, repeated: true)).IsEqualTo(observed.AddMilliseconds(50));
        await Assert.That(WakeHorizonPolicy.AfterSweep(due, DateTimeOffset.MaxValue)).IsEqualTo(DateTimeOffset.MaxValue);
    }
}
