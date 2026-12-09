// =============================================================================
// <copyright file="ServiceCompilerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Nodes;

using Bifrost.Builders;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

/// <summary>Compares typed and portable service graphs and their lowered artifacts.</summary>
public sealed class ServiceCompilerTests
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() },
    };

    [Test]
    [Arguments(null, false)]
    [Arguments(2, false)]
    [Arguments(3, true)]
    public async Task CustomCadencePayloadLineEndingsShareADigestFromNormalizationVersionThree(int? version, bool shared)
    {
        var lineFeed = CadenceDigest(version, "{\n  \"minutes\": 1\n}");
        var carriageReturn = CadenceDigest(version, "{\r\n  \"minutes\": 1\r\n}");

        await Assert.That(lineFeed == carriageReturn).IsEqualTo(shared);
    }

    [Test]
    public async Task DurableStandaloneAttemptsRoundTripAndValidatePortableBudgets()
    {
        var declaration = Service.Create("standalone");
        var number = new Schema<int>("number");
        var job = declaration.Job("execute", 1, number, number).In(declaration.Pool("work")).Handler("execute");
        var original = ServiceCompiler.Compile(declaration.Build()).Service!;
        await Assert.That(original.PortableJson.Contains("standaloneRetry", StringComparison.Ordinal)).IsFalse();
        job.RetryDurableStandaloneAttempts(5, TimeSpan.FromSeconds(3));
        var authored = ServiceCompiler.Compile(declaration.Build()).Service!;
        var imported = ServiceCompiler.CompileJson(authored.PortableJson).Service!;
        await Assert.That(imported.Digest).IsEqualTo(authored.Digest);
        await Assert.That(imported.Digest == original.Digest).IsFalse();
        await Assert.That(imported.Dispatcher.Jobs.Single().StandaloneRetry).IsEqualTo(new RetryPolicy(5, TimeSpan.FromSeconds(3)));
        var invalid = authored.Graph with { Jobs = [authored.Graph.Jobs.Single() with { StandaloneRetry = new(0, TimeSpan.Zero) }] };
        await Assert.That(ServiceCompiler.Compile(invalid).Diagnostics.Any(d => d.Code == "BF103")).IsTrue();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => Task.FromResult(job.RetryDurableStandaloneAttempts(1, TimeSpan.FromTicks(-1))));
    }

    /// <summary>Validates the shared schedule grammar and normalizes omitted portable zones to UTC.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task PortableSchedulesShareTheRuntimeGrammarAndUtcDefault()
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var graph = builder.Build();
        var scheduled = graph.Schedules.Single() with { TimeZone = "UTC" };
        var utc = graph with { Schedules = [scheduled] };
        var json = JsonNode.Parse(JsonSerializer.Serialize(utc, Json))!;
        var wireSchedule = json["schedules"]![0]!.AsObject();
        wireSchedule.Remove("timeZone");

        var typed = ServiceCompiler.Compile(utc).Service!;
        var portable = ServiceCompiler.CompileJson(json.ToJsonString());
        await Assert.That(portable.Service!.Digest).IsEqualTo(typed.Digest);
        await Assert.That(portable.Service.Graph.Schedules.Single().TimeZone).IsEqualTo("UTC");

        wireSchedule["cadence"]!["cron"] = "99 * * * *";
        var malformed = ServiceCompiler.CompileJson(json.ToJsonString());
        await Assert.That(malformed.IsSuccess).IsFalse();
        await Assert.That(malformed.Diagnostics.Any(diagnostic => diagnostic.Code == "BF103")).IsTrue();
    }

    /// <summary>Exercises the compiled loop, join, approval and compensation rules through both inputs.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task ControlFlowAndCompensationBehaveTheSameAcrossInputs()
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var typed = ServiceCompiler.Compile(builder.Build());
        var portable = ServiceCompiler.CompileJson(JsonSerializer.Serialize(builder.Build(), Json));
        await Assert.That(portable.Service!.Digest).IsEqualTo(typed.Service!.Digest);
        var visit = new CompensationContext("same-visit", "same-effect");

        foreach (var compiled in new[] { typed, portable })
        {
            var table = compiled.Service!.Transitions.Single(workflow => workflow.Key.Name == "prepare-export");
            await Assert.That(table.SelectLoop("page-orders", 2, binding => binding.Id == "orders.export.more-pages").Target)
                .IsEqualTo("consume-page");
            await Assert.That(table.SelectLoop("page-orders", 2, _ => false).Target).IsEqualTo("preview-policy");
            await Assert.That(table.SelectLoop("page-orders", 5, _ => throw new InvalidOperationException()).Target)
                .IsEqualTo("preview-policy");
            await Assert.That(table.IsJoinReady("metadata-ready", new HashSet<string> { "load-columns" })).IsFalse();
            await Assert.That(table.IsJoinReady("metadata-ready", new HashSet<string> { "load-columns", "unrelated", "load-window" })).IsTrue();
            await Assert.That(table.SelectBranch("preview-policy", _ => true).Target).IsEqualTo("preview");
            await Assert.That(table.SelectBranch("preview-policy", _ => false).Target).IsEqualTo("write");
            await Assert.That(table.FindEdge("preview-approval", EdgeKind.Approved)!.Target).IsEqualTo("write");
            await Assert.That(table.FindEdge("preview-approval", EdgeKind.Rejected)!.Target).IsEqualTo("closed");
            await Assert.That(table.Nodes["preview-approval"].ApprovalGrant).IsEqualTo("orders.export.approve");

            var compensation = table.FindCompensation("preview", visit)!;
            await Assert.That(compensation.Workflow).IsEqualTo(new VersionedKey("prepare-export", 2));
            await Assert.That(compensation.Node).IsEqualTo("preview");
            await Assert.That(compensation.Compensation).IsEqualTo("release-preview");
            await Assert.That(compensation.Invocation).IsEqualTo("same-visit");
            await Assert.That(compensation.Effect).IsEqualTo("same-effect");
            await Assert.That(compensation.Function!.Id).IsEqualTo("orders.export.release-preview");
            await Assert.That(table.FindCompensation("preview", visit)).IsEqualTo(compensation);
            await Assert.That(table.FindCompensation("preview", visit with { InvocationId = "later-visit" })).IsNotEqualTo(compensation);
            await Assert.That(table.FindCompensation("write", visit)).IsNull();
        }
    }

    /// <summary>A bounded iterate edge cannot legalize an independent cycle through the loop exit.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task LoopExitCannotMakeAnUnboundedImmediateCycle()
    {
        var builder = Service.Create("bounded");
        builder.Workflow("flow", 1, new Schema<int>("bounded.state"))
            .Loop("loop", 2, "bounded.guard", More, "body", "loop")
            .Step("body", "bounded.iterate", Step, "loop");
        await Assert.That(ServiceCompiler.Compile(builder.Build()).Diagnostics.Single().Code).IsEqualTo("BF107");

        static bool More(int state) => state > 0;

        static int Step(int state) => state - 1;
    }

    /// <summary>Each output exposes only its required bindings and contract shape.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task RoleArtifactsSeparateHandlerCoordinatorAndScheduleBindings()
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var service = ServiceCompiler.Compile(builder.Build()).Service!;
        var coordinator = RoleArtifacts.Write(service.Coordinator);
        var dispatcher = RoleArtifacts.Write(service.Dispatcher);
        var worker = RoleArtifacts.Write(service.Worker);

        await Assert.That(coordinator.Contains("orders.export.attach-file", StringComparison.Ordinal)).IsTrue();
        await Assert.That(coordinator.Contains("orders.export.write\"", StringComparison.Ordinal)).IsFalse();
        await Assert.That(coordinator.Contains("orders.export.scheduled-request", StringComparison.Ordinal)).IsFalse();
        await Assert.That(dispatcher.Contains("orders.export.scheduled-request", StringComparison.Ordinal)).IsTrue();
        await Assert.That(dispatcher.Contains("orders.export.attach-file", StringComparison.Ordinal)).IsFalse();
        await Assert.That(dispatcher.Contains("orders.export.write\"", StringComparison.Ordinal)).IsFalse();
        await Assert.That(worker.Contains("orders.export.write\"", StringComparison.Ordinal)).IsTrue();
        await Assert.That(worker.Contains("orders.export.request\"", StringComparison.Ordinal)).IsFalse();
        await Assert.That(worker.Contains("orders.export.scheduled-request", StringComparison.Ordinal)).IsFalse();
    }

    /// <summary>Both input forms share graph diagnostics and disable lowering for invalid definitions.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task GraphErrorsHaveEquivalentPathsAndCodes()
    {
        var builder = Service.Create("pr-assurance");
        AssuranceDeclaration.Define(builder);
        var valid = builder.Build();
        var workflow = valid.Workflows.Single();
        var dispatch = workflow.Nodes.Single(node => node.Kind == NodeKind.Dispatch);
        var reducer = dispatch.Edges.Single(edge => edge.Kind == EdgeKind.Success);
        var onlyNode = new NodeDefinition("cycle", NodeKind.Step, [new(EdgeKind.Next, "next", "cycle")],
            new("cycle.step", [workflow.StateSchema], workflow.StateSchema));
        var invalid = valid with
        {
            Jobs = valid.Jobs.Add(valid.Jobs[0]),
            Workflows =
            [
                workflow with
                {
                    Nodes =
                    [
                        .. workflow.Nodes.Where(node => node.Key != dispatch.Key),
                        dispatch with
                        {
                            Dispatch = dispatch.Dispatch! with { Request = null },
                            Edges =
                            [
                                .. dispatch.Edges.Where(edge => edge.Kind != EdgeKind.Success),
                                reducer with { Function = reducer.Function! with { InputSchemas = [workflow.StateSchema, "wrong.result"] } },
                            ],
                        },
                        onlyNode,
                    ],
                },
            ],
        };

        var fromCsharp = ServiceCompiler.Compile(invalid);
        var fromJson = ServiceCompiler.CompileJson(JsonSerializer.Serialize(invalid, Json));
        await Assert.That(fromCsharp.Service).IsNull();
        await Assert.That(string.Join("\n", fromCsharp.Diagnostics)).IsEqualTo(string.Join("\n", fromJson.Diagnostics
            .Select(diagnostic => diagnostic with { Source = null })));
        IEnumerable<string> codes = fromCsharp.Diagnostics.Select(diagnostic => diagnostic.Code);
        foreach (var required in new[] { "BF101", "BF104", "BF105", "BF106", "BF107" })
        {
            await Assert.That(codes.Contains(required, StringComparer.Ordinal)).IsTrue().Because($"Expected {required}");
        }
    }

    /// <summary>Pinned imports resolve through portable graphs and reject missing or tampered artifacts.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task ImportsPinModuleKeyVersionAndDigest()
    {
        var module = Service.Create("pr-assurance");
        AssuranceDeclaration.Define(module);
        var original = ServiceCompiler.Compile(module.Build()).Service!;
        var host = Service.Create("host");
        host.Import("pr-assurance", 4, original.Digest);
        var supplied = new Dictionary<VersionedKey, ServiceDefinition> { [new("pr-assurance", 4)] = original.Graph };
        var bound = ServiceCompiler.Compile(host.Build(), supplied);
        await Assert.That(bound.Service!.Modules.Single().Digest).IsEqualTo(original.Digest);
        await Assert.That(ServiceCompiler.Compile(host.Build()).Diagnostics.Single().Code).IsEqualTo("BF110");

        supplied[new("pr-assurance", 4)] = original.Graph with { RequiredCapabilities = ["changed"] };
        var tampered = ServiceCompiler.CompileJson(JsonSerializer.Serialize(host.Build(), Json), supplied);
        await Assert.That(tampered.Diagnostics.Single().Code).IsEqualTo("BF110");
    }

    /// <summary>Accepts the default visit operation key and preserves typed explicit mappings.</summary>
    /// <returns>A task that completes after the assertions have run.</returns>
    [Test]
    public async Task DefaultVisitOperationNeedsNoBinding()
    {
        var graph = BuildAssurance();
        var workflow = graph.Workflows.Single();
        var dispatch = workflow.Nodes.Single(node => node.Kind == NodeKind.Dispatch);
        var operation = dispatch.Dispatch!.Operation!;
        var withoutOperation = graph with
        {
            Workflows = [workflow with { Nodes = [.. workflow.Nodes.Select(node => node == dispatch
                ? dispatch with { Dispatch = dispatch.Dispatch with { Operation = null } } : node)] }],
        };
        var compiled = ServiceCompiler.Compile(withoutOperation);
        await Assert.That(compiled.IsSuccess).IsTrue().Because(string.Join("\n", compiled.Diagnostics));
        await Assert.That(compiled.Service!.Coordinator.Bindings.Any(binding => binding.Id == operation.Id)).IsFalse();
        await Assert.That(ServiceCompiler.CompileJson(compiled.Service.PortableJson).Service!.Digest).IsEqualTo(compiled.Service.Digest);

        var invalidOperation = dispatch with { Dispatch = dispatch.Dispatch with { Operation = operation with { OutputSchema = "wrong.operation" } } };
        var invalid = graph with
        {
            Workflows = [workflow with { Nodes = [.. workflow.Nodes.Select(node => node == dispatch ? invalidOperation : node)] }],
        };
        await Assert.That(ServiceCompiler.Compile(invalid).Diagnostics.Any(diagnostic =>
            diagnostic.Code == "BF105" && diagnostic.Path.EndsWith("/operation", StringComparison.Ordinal))).IsTrue();
    }

    private static ServiceDefinition BuildAssurance()
    {
        var service = Service.Create("pr-assurance");
        AssuranceDeclaration.Define(service);
        return service.Build();
    }

    private static string CadenceDigest(int? version, string payload)
    {
        var declaration = Service.Create("calendar");
        if (version is { } selected)
        {
            declaration.NormalizeWith(selected);
        }

        var text = new Schema<string>("calendar.input");
        var job = declaration.Job("report", 1, text, text).In(declaration.Pool("reports")).Handler("report");
        declaration.Schedule("weekly", 1, job, CadenceDefinition.Custom("office", 1, payload, TimeSpan.FromMinutes(1)))
            .Input("calendar.request", ScheduleName);
        return ServiceCompiler.Compile(declaration.Build()).Service!.Digest;
    }

    private static string ScheduleName(ScheduleOccurrence occurrence) => occurrence.Schedule;
}
