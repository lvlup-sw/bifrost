// =============================================================================
// <copyright file="P22LanguageAndCapacityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Tests;

/// <summary>
/// Verifies P2-2 C# 15 collection-expression capacity pre-sizing and labeled
/// <c>break</c>/<c>continue</c> paths across both <c>net10.0</c> and <c>net11.0</c>.
/// </summary>
[Property("Category", "Unit")]
public sealed class P22LanguageAndCapacityTests
{
    [Test]
    public async Task HostPreflight_Check_HandlesSmallAndBucketedCapabilityScansEquivalently()
    {
        var requiredCaps = ImmutableArray.Create("cap.a", "cap.b", "cap.missing");
        var smallConfigured = ImmutableArray.Create("cap.a", "cap.b", "cap.c");
        var largeConfigured = Enumerable.Range(0, 20)
            .Select(i => $"cap.extra.{i}")
            .Concat(["cap.a", "cap.b"])
            .ToImmutableArray();

        var requirements = new RoleRequirements(
            new RoleManifestHeader(1, 1, ServiceRole.Worker, "svc", new string('a', 64), requiredCaps, []),
            [],
            ["schema.1"],
            []);

        var smallMissing = HostPreflight.Check(
            requirements,
            new HostRegistration(HostExecutionMode.Local, [], ["schema.1"], smallConfigured, []),
            HostExecutionMode.Local);
        var largeMissing = HostPreflight.Check(
            requirements,
            new HostRegistration(HostExecutionMode.Local, [], ["schema.1"], largeConfigured, []),
            HostExecutionMode.Local);

        await Assert.That(smallMissing.Select(d => (d.Code, d.Path)))
            .IsEquivalentTo([("BF204", "capabilities/cap.missing")]);
        await Assert.That(largeMissing.Select(d => (d.Code, d.Path)))
            .IsEquivalentTo([("BF204", "capabilities/cap.missing")]);

        var satisfied = HostPreflight.Check(
            requirements,
            new HostRegistration(HostExecutionMode.Local, [], ["schema.1"], [.. largeConfigured, "cap.missing"], []),
            HostExecutionMode.Local);
        await Assert.That(satisfied).IsEmpty();
    }

    [Test]
    public async Task ServiceCompiler_Compile_CoversDuplicateEdgeAndEmitFormatVersionPaths()
    {
        var emit = new TerminalEmission(
            new BindingReference("proj-1", ["state.v1", TerminalEmission.ReceiptSchema], "out.v1"),
            1);
        var startNode = new NodeDefinition(
            "start",
            NodeKind.End,
            [
                new EdgeDefinition(EdgeKind.Next, "dup", "start"),
                new EdgeDefinition(EdgeKind.Next, "dup", "start"),
            ])
        {
            Emit = emit,
        };
        var workflow = new WorkflowDefinition(
            new VersionedKey("flow-a", 1),
            "state.v1",
            "start",
            [startNode]);
        var service = new ServiceDefinition(
            "p22-svc",
            1,
            [],
            [],
            [workflow],
            [],
            [],
            [],
            []);

        var result = ServiceCompiler.Compile(service);
        await Assert.That(result.Diagnostics.Any(d => d.Code == "BF102" && d.Path == "formatVersion")).IsTrue();
        await Assert.That(result.Diagnostics.Any(d => d.Code == "BF101" && d.Path.Contains("/edges/dup", StringComparison.Ordinal))).IsTrue();
    }
}
