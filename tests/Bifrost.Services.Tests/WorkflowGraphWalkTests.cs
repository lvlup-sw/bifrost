// =============================================================================
// <copyright file="WorkflowGraphWalkTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using Bifrost.Collections;

namespace Bifrost.Services.Tests;

/// <summary>Exercises the same workflow edge filters used for validation and dispatch.</summary>
public sealed class WorkflowGraphWalkTests
{
    [Test]
    public async Task DeclaredTargetsKeepOrderAndCanBeReachedThroughMoreThanOneEdge()
    {
        var nodes = new Dictionary<string, NodeDefinition>(StringComparer.Ordinal)
        {
            ["first"] = new("first", NodeKind.Step, []),
            ["second"] = new("second", NodeKind.End, []),
        };
        using var walk = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, maxVisited: nodes.Count);
        walk.EnqueueTargets(
            [
                new(EdgeKind.Next, "terminal"),
                new(EdgeKind.Next, "absent", "missing"),
                new(EdgeKind.Success, "left", "first"),
                new(EdgeKind.Failure, "right", "first"),
                new(EdgeKind.Next, "end", "second"),
            ],
            nodes);

        await Assert.That(walk.TryDequeueBfs(out var first)).IsTrue();
        await Assert.That(first).IsEqualTo("first");
        await Assert.That(walk.TryDequeueBfs(out var second)).IsTrue();
        await Assert.That(second).IsEqualTo("second");
        await Assert.That(walk.PendingCount).IsEqualTo(0);
        await Assert.That(walk.VisitLimitExceeded).IsFalse();
    }

    [Test]
    public async Task OutcomeFilterAppliesBeforeDiscoveryAndPreservesUnknownTargetsForValidation()
    {
        using var walk = BoundedGraphWalk<string>.Create(StringComparer.Ordinal);
        walk.MarkVisited("join");
        walk.EnqueueTargets(
            [
                new(EdgeKind.Success, "ok", "other"),
                new(EdgeKind.Failure, "stop", "join"),
                new(EdgeKind.Failure, "report", "missing"),
            ],
            kind: EdgeKind.Failure);

        await Assert.That(walk.TryDequeueBfs(out var target)).IsTrue();
        await Assert.That(target).IsEqualTo("missing");
        await Assert.That(walk.HasVisited("other")).IsFalse();
        await Assert.That(walk.PendingCount).IsEqualTo(0);
    }
}
