// =============================================================================
// <copyright file="HostPreflightTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Builders;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

/// <summary>Checks discovery and startup validation for independently configured roles.</summary>
public sealed class HostPreflightTests
{
    /// <summary>Derives isolated contracts from normalized role manifests with portable round-trip parity.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task IsolatesRequirementsAndPreservesWireParity()
    {
        var graph = CompileOrderExport();
        var coordinator = RoleArtifacts.Requirements(graph.Coordinator);
        var dispatcher = RoleArtifacts.Requirements(graph.Dispatcher);
        var worker = RoleArtifacts.Requirements(graph.Worker);
        var wire = ServiceCompiler.CompileJson(graph.PortableJson).Service!;
        foreach (var (expected, actual) in new[]
        {
            (coordinator, RoleArtifacts.Requirements(wire.Coordinator)),
            (dispatcher, RoleArtifacts.Requirements(wire.Dispatcher)),
            (worker, RoleArtifacts.Requirements(wire.Worker)),
        })
        {
            var json = RoleArtifacts.Write(expected);
            await Assert.That(RoleArtifacts.Write(actual)).IsEqualTo(json);
            await Assert.That(RoleArtifacts.Write(RoleArtifacts.ReadRequirements(json, expected.Header.Role, 1, graph.Digest))).IsEqualTo(json);
            Assert.Throws<System.Text.Json.JsonException>(() => RoleArtifacts.ReadRequirements(json, expected.Header.Role, 2, graph.Digest));
        }

        await Assert.That(dispatcher.Bindings.Any(binding => binding.Id == "orders.export.scheduled-request")).IsTrue();
        await Assert.That(worker.Bindings.Any(binding => binding.Id == "orders.export.scheduled-request")).IsFalse();
        await Assert.That(worker.SchemaIds.Contains(PlatformSchemas.Occurrence)).IsFalse();
        await Assert.That(dispatcher.SchemaIds.Contains(PlatformSchemas.Occurrence)).IsTrue();
        await Assert.That(coordinator.Resources.Length).IsEqualTo(0);
        await Assert.That(worker.Resources.Length).IsEqualTo(0);
        await Assert.That(dispatcher.Resources.Select(resource => resource.Kind).Distinct().Count()).IsEqualTo(3);
        await Assert.That(dispatcher.Header.RequiredCapabilities.ToArray()).IsEquivalentTo(["shared", "dispatcher-only"]);
        await Assert.That(worker.Header.RequiredCapabilities.ToArray()).IsEquivalentTo(["shared"]);
    }

    /// <summary>Reports missing and incompatible registrations and refuses an in-process fallback in durable mode.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task ChecksDurableRegistrationsWithoutEchoingHostValues()
    {
        var requirements = RoleArtifacts.Requirements(CompileOrderExport().Dispatcher);
        var missing = HostPreflight.Check(requirements, new(HostExecutionMode.Local, [], [], [], []), HostExecutionMode.Durable);
        await Assert.That(missing.Select(diagnostic => diagnostic.Code).Distinct().ToArray())
            .IsEquivalentTo(["BF200", "BF201", "BF203", "BF204", "BF205"]);
        var binding = requirements.Bindings.Single();
        var pool = requirements.Resources.First(resource => resource.Kind == LogicalResourceKind.Pool);
        var valid = new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources);
        await Assert.That(HostPreflight.Check(requirements, valid, HostExecutionMode.Durable).Length).IsEqualTo(0);
        await Assert.That(HostPreflight.Check(requirements, valid with { Mode = HostExecutionMode.Local }, HostExecutionMode.Local).Length).IsEqualTo(0);

        const string privateValue = "postgres://user:secret@private";
        var invalid = valid with
        {
            Bindings = [binding with { InputSchemas = [privateValue] }],
            Resources = [.. valid.Resources.Remove(pool), pool with { Kind = LogicalResourceKind.Dependency }],
            Capabilities = valid.Capabilities.Add(privateValue),
        };
        var errors = HostPreflight.Check(requirements, invalid, HostExecutionMode.Durable);
        await Assert.That(errors.Select(diagnostic => diagnostic.Code).ToArray()).IsEquivalentTo(["BF202", "BF206"]);
        await Assert.That(string.Join("\n", errors).Contains(privateValue, StringComparison.Ordinal)).IsFalse();
        await Assert.That(HostPreflight.Check(requirements, valid with { Bindings = valid.Bindings.Add(binding) }, HostExecutionMode.Durable)
            .Single().Code).IsEqualTo("BF202");
    }

    private static CompiledService CompileOrderExport()
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var graph = builder.Build();
        return ServiceCompiler.Compile(graph with
        {
            RequiredCapabilities = ["shared"],
            RoleContracts = [new(ServiceRole.Dispatcher, 1, ["dispatcher-only", "shared"])],
            Jobs = [.. graph.Jobs.Select(job => job with { Dependency = "test-dependency" })],
        }).Service!;
    }
}
