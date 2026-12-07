// =============================================================================
// <copyright file="TransitionAndPreflightRegressionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

/// <summary>
/// Regression tests verifying fail-closed single-match invariants on <see cref="RoleArtifacts.TransitionsFor"/>
/// and <see cref="WorkflowTransitionTable.SelectLoop"/>, as well as unaligned <see cref="HostPreflight"/> validation.
/// </summary>
public sealed class TransitionAndPreflightRegressionTests
{
    /// <summary>
    /// Verifies that <see cref="RoleArtifacts.TransitionsFor"/> rejects both missing and duplicate workflow keys.
    /// </summary>
    /// <returns>A task that completes after assertions run.</returns>
    [Test]
    public async Task TransitionsFor_MissingOrDuplicateWorkflow_ThrowsInvalidOperationException()
    {
        var key = new VersionedKey("billing.settle", 1);
        var otherKey = new VersionedKey("billing.refund", 1);
        var endNode = new NodeDefinition("done", NodeKind.End, []);
        var workflow = new WorkflowDefinition(key, "urn:test:state:v1", "done", [endNode]);
        var header = new RoleManifestHeader(1, 1, ServiceRole.Coordinator, "billing", new string('a', 64), [], []);

        var singleManifest = new CoordinatorManifest(header, [workflow], [], []);
        Assert.Throws<ArgumentNullException>(() => RoleArtifacts.TransitionsFor(null!, key));
        Assert.Throws<ArgumentNullException>(() => RoleArtifacts.TransitionsFor(singleManifest, null!));
        Assert.Throws<InvalidOperationException>(() => RoleArtifacts.TransitionsFor(singleManifest, otherKey));

        var defaultWorkflowsManifest = new CoordinatorManifest(header, default, [], []);
        Assert.Throws<InvalidOperationException>(() => RoleArtifacts.TransitionsFor(defaultWorkflowsManifest, key));

        var nullEntryWorkflow = new WorkflowDefinition(key, "urn:test:state:v1", null, [endNode]);
        var nullEntryManifest = new CoordinatorManifest(header, [nullEntryWorkflow], [], []);
        Assert.Throws<InvalidOperationException>(() => RoleArtifacts.TransitionsFor(nullEntryManifest, key));

        var duplicateManifest = new CoordinatorManifest(header, [workflow, workflow], [], []);
        Assert.Throws<InvalidOperationException>(() => RoleArtifacts.TransitionsFor(duplicateManifest, key));

        var validTable = RoleArtifacts.TransitionsFor(singleManifest, key);
        await Assert.That(validTable.Entry).IsEqualTo("done");
    }

    /// <summary>
    /// Verifies that <see cref="WorkflowTransitionTable.SelectLoop"/> and <see cref="WorkflowTransitionTable.SelectBranch"/>
    /// enforce single-match and non-null guard invariants on malformed unvalidated manifests.
    /// </summary>
    /// <returns>A task that completes after assertions run.</returns>
    [Test]
    public async Task SelectLoop_MissingOrDuplicateIterateOrExitEdges_ThrowsInvalidOperationException()
    {
        var wfKey = new VersionedKey("billing.retry", 1);
        var guard = new BindingReference("billing.should-continue", ["urn:test:state:v1"], PlatformSchemas.Boolean);
        var iterateEdge = new EdgeDefinition(EdgeKind.Iterate, "iter", "loop", guard);
        var exitEdge = new EdgeDefinition(EdgeKind.Exit, "exit", "done");
        var doneNode = new NodeDefinition("done", NodeKind.End, []);
        var header = new RoleManifestHeader(1, 1, ServiceRole.Coordinator, "billing", new string('b', 64), [], []);

        WorkflowTransitionTable CreateLoopTable(ImmutableArray<EdgeDefinition> edges, int? maxIterations = 3)
        {
            var loopNode = new NodeDefinition("loop", NodeKind.Loop, edges, MaxIterations: maxIterations);
            var wf = new WorkflowDefinition(wfKey, "urn:test:state:v1", "loop", [loopNode, doneNode]);
            var manifest = new CoordinatorManifest(header, [wf], [], []);
            return RoleArtifacts.TransitionsFor(manifest, wfKey);
        }

        var missingIterate = CreateLoopTable([exitEdge]);
        Assert.Throws<InvalidOperationException>(() => missingIterate.SelectLoop("loop", 0, _ => true));

        var duplicateIterate = CreateLoopTable([iterateEdge, iterateEdge, exitEdge]);
        Assert.Throws<InvalidOperationException>(() => duplicateIterate.SelectLoop("loop", 0, _ => true));

        var missingExit = CreateLoopTable([iterateEdge]);
        Assert.Throws<InvalidOperationException>(() => missingExit.SelectLoop("loop", 0, _ => true));
        Assert.Throws<InvalidOperationException>(() => missingExit.SelectLoop("loop", 3, _ => true));

        var duplicateExit = CreateLoopTable([iterateEdge, exitEdge, exitEdge]);
        Assert.Throws<InvalidOperationException>(() => duplicateExit.SelectLoop("loop", 0, _ => true));
        Assert.Throws<InvalidOperationException>(() => duplicateExit.SelectLoop("loop", 3, _ => true));

        var nullGuardIterate = CreateLoopTable([new EdgeDefinition(EdgeKind.Iterate, "iter", "loop", Function: null), exitEdge]);
        Assert.Throws<InvalidOperationException>(() => nullGuardIterate.SelectLoop("loop", 0, _ => true));

        var zeroBudgetLoop = CreateLoopTable([iterateEdge, exitEdge], maxIterations: 0);
        Assert.Throws<InvalidOperationException>(() => zeroBudgetLoop.SelectLoop("loop", 0, _ => true));

        var nullGuardBranchNode = new NodeDefinition(
            "branch",
            NodeKind.Branch,
            [
                new EdgeDefinition(EdgeKind.Case, "case0", "done", Function: null),
                new EdgeDefinition(EdgeKind.Otherwise, "default", "done"),
            ]);
        var branchManifest = new CoordinatorManifest(
            header,
            [new WorkflowDefinition(wfKey, "urn:test:state:v1", "branch", [nullGuardBranchNode, doneNode])],
            [],
            []);
        var branchTable = RoleArtifacts.TransitionsFor(branchManifest, wfKey);
        Assert.Throws<InvalidOperationException>(() => branchTable.SelectBranch("branch", _ => true));

        var valid = CreateLoopTable([iterateEdge, exitEdge]);
        await Assert.That(valid.SelectLoop("loop", 0, _ => true).Kind).IsEqualTo(EdgeKind.Iterate);
        await Assert.That(valid.SelectLoop("loop", 3, _ => true).Kind).IsEqualTo(EdgeKind.Exit);
    }

    /// <summary>
    /// Verifies that <see cref="HostPreflight.Check"/> accepts unaligned superset registrations and
    /// detects duplicate, wrong-kind, and missing entries on unaligned arrays.
    /// </summary>
    /// <returns>A task that completes after assertions run.</returns>
    [Test]
    public async Task HostPreflight_UnalignedRegistrations_ValidatesCorrectly()
    {
        var digest = new string('c', 64);
        var b1 = new BindingReference("alpha.bind", ["urn:s:1"], PlatformSchemas.Boolean);
        var b2 = new BindingReference("zeta.bind", ["urn:s:2"], PlatformSchemas.Boolean);
        var r1 = new LogicalResource(LogicalResourceKind.Pool, "pool-a");
        var r2 = new LogicalResource(LogicalResourceKind.Dependency, "dep-z");
        var header = new RoleManifestHeader(1, 1, ServiceRole.Dispatcher, "svc", digest, ["cap.a", "cap.b"], []);
        var requirements = new RoleRequirements(
            header,
            [b1, b2],
            ["urn:s:01", "urn:s:02", "urn:s:03"],
            [r1, r2]);

        var extraSchemas = Enumerable.Range(10, 15).Select(i => $"urn:extra:{i}").ToArray();
        var validUnaligned = new HostRegistration(
            HostExecutionMode.Durable,
            [b2, new BindingReference("extra.bind", ["urn:s:1"], PlatformSchemas.Boolean), b1],
            [.. extraSchemas, "urn:s:03", "urn:s:01", "urn:s:02"],
            ["cap.extra", "cap.b", "cap.a"],
            [r2, new LogicalResource(LogicalResourceKind.Schedule, "sched-extra"), r1]);

        var readyErrors = HostPreflight.Check(requirements, validUnaligned, HostExecutionMode.Durable);
        await Assert.That(readyErrors).IsEmpty();

        var invalidUnaligned = new HostRegistration(
            HostExecutionMode.Durable,
            [b2, b2],
            [.. extraSchemas, "urn:s:03", "urn:s:01"],
            ["cap.b"],
            [new LogicalResource(LogicalResourceKind.Pool, "dep-z"), r1, r1]);

        var errors = HostPreflight.Check(requirements, invalidUnaligned, HostExecutionMode.Durable);
        var codes = errors.Select(d => d.Code).ToHashSet(StringComparer.Ordinal);
        await Assert.That(codes.Contains("BF201")).IsTrue();
        await Assert.That(codes.Contains("BF202")).IsTrue();
        await Assert.That(codes.Contains("BF203")).IsTrue();
        await Assert.That(codes.Contains("BF204")).IsTrue();
        await Assert.That(codes.Contains("BF206")).IsTrue();
    }
}
