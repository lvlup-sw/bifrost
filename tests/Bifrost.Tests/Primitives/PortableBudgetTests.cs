// =============================================================================
// <copyright file="PortableBudgetTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution.Portable;

namespace Bifrost.Tests.Primitives;

/// <summary>Expired dispatches charge each transition separately and never replace the host's thread-local budget.</summary>
public sealed class PortableBudgetTests
{
    [Test]
    public async Task AFaultInANestedRolloverRestoresEachEnclosingBudget()
    {
        var original = PortableBudget.Current;
        var (host, inner, last, restored) = SimulateFold();
        bool returnedToCaller = ReferenceEquals(original, PortableBudget.Current);
        await Assert.That(returnedToCaller).IsTrue();
        await Assert.That(restored).IsTrue();
        await Assert.That(host.Nodes).IsEqualTo(3L);
        await Assert.That(inner.Nodes).IsEqualTo(5L);
        await Assert.That(last.Nodes).IsEqualTo(0L);
        await Assert.That(last.Bytes).IsEqualTo(7L);
    }

    private static (PortableBudget Host, PortableBudget Inner, PortableBudget Last, bool Restored) SimulateFold()
    {
        using var host = PortableBudget.Begin();
        host.Budget.ChargeNodes(3);
        var (inner, last, restored) = RestartFold();
        return (host.Budget, inner, last, restored && ReferenceEquals(PortableBudget.Current, host.Budget));
    }

    private static (PortableBudget Inner, PortableBudget Last, bool Restored) RestartFold()
    {
        using var fold = PortableBudget.TrackRollovers();
        fold.Restart();
        var inner = CurrentBudget();
        inner.ChargeNodes(5);
        fold.Restart();
        var last = CurrentBudget();
        last.ChargeBytes(7);
        try
        {
            using var nested = PortableBudget.TrackRollovers();
            nested.Restart();
            CurrentBudget().ChargeNodes(long.MaxValue);
        }
        catch (PortableEvaluationException)
        {
            return (inner, last, ReferenceEquals(PortableBudget.Current, last));
        }

        throw new InvalidOperationException("The nested transition exceeded its node limit.");
    }

    private static PortableBudget CurrentBudget() =>
        PortableBudget.Current ?? throw new InvalidOperationException("Missing transition budget.");
}
