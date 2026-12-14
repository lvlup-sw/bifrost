// =============================================================================
// <copyright file="ServiceDeclarationTests.InlineBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string InlineService = """
        #nullable enable
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        using Projection = Domain.Request;

        namespace Domain
        {
            public sealed record State(string Id, DateTimeOffset Deadline, string? Code);
            public sealed record Request(string Id);
            public sealed record Receipt(string Code);

            [Workflow("ship", 1, "parcel")]
            public sealed class Ship : Workflow<State>
            {
                public override WorkflowPlan<State> Flow =>
                [
                    Dispatch(Shipping.Send,
                        request: static s => new Projection(s.Id),
                        deadline: static s => s.Deadline,
                        onSuccess: static (s, receipt) => s with { Code = receipt.Code }),
                    Finish("done"),
                ];

                [Binding("wf:4:ship:1:4:send:request")] private static Request Build(State s) => new(s.Id);
                [Binding("wf:4:ship:1:4:send:deadline")] private static DateTimeOffset By(State s) => s.Deadline;
                [Binding("wf:4:ship:1:4:send:onSuccess")] private static State Apply(State s, Receipt r) => s with { Code = r.Code };
            }
        }

        [Service("bound"), IncludesWorkflow(typeof(Domain.Ship))]
        public static partial class Shipping
        {
            public static Pool Pool { get; } = new("pool");
            public static Job<Domain.Request, Domain.Receipt> Send { get; } = new("send", 1)
                { InputSchema = "parcel.request", ResultSchema = "parcel.receipt", Pool = Pool, HandlerKey = "send" };
        }
        """;

    private static string ExplicitService => InlineService.Replace("Dispatch(Shipping.Send,", "Dispatch(\"send\", Shipping.Send,", StringComparison.Ordinal)
        .Replace("static s => new Projection(s.Id)", "Build", StringComparison.Ordinal)
        .Replace("deadline: static s => s.Deadline", "admissionDeadline: By", StringComparison.Ordinal)
        .Replace("static (s, receipt) => s with { Code = receipt.Code }", "Apply", StringComparison.Ordinal);

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Worker")]
    [Arguments("Dispatcher")]
    public async Task InlineBindingsPreserveExplicitArtifactsAcrossEdits(string role)
    {
        var edited = InlineService.Replace("static s => new Projection(s.Id)", "static parcel  =>  new Projection(parcel.Id)", StringComparison.Ordinal);
        var original = RunForRole(role, InlineService);
        var moved = RunWithSources(role, [("Moved.cs", edited)]);
        var named = RunForRole(role, ExplicitService);
        foreach (var run in new[] { original, moved, named })
        {
            await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();
            await Assert.That(run.GeneratedTrees).IsNotEmpty();
            await Assert.That(Artifacts(run)).IsEqualTo(Artifacts(named));
        }
    }

    [Test]
    public async Task InlineAdaptersInvokeTypedProjectionsAndPinTheExecutable()
    {
        var (graph, adapter, manifest, key) = CompileInline(InlineService);
        var (named, explicitAdapter, _, _) = CompileInline(ExplicitService);
        var (changed, newAdapter, deployment, _) = CompileInline(InlineService.Replace("Code = receipt.Code", "Code = \"changed\"", StringComparison.Ordinal));
        await Assert.That(graph.Digest).IsEqualTo(named.Digest);
        await Assert.That(graph.PortableJson).IsEqualTo(changed.PortableJson);
        await Assert.That(deployment.Identity).IsNotEqualTo(manifest.Identity);
        await Assert.That(key).IsEqualTo("send");
        var bindings = RoleArtifacts.Requirements(graph.Coordinator).Bindings.ToDictionary(b => b.Id, StringComparer.Ordinal);
        const string prefix = "wf:4:ship:1:4:send:";
        var deadline = DateTimeOffset.UnixEpoch;
        var state = JsonSerializer.SerializeToElement(new { id = "p1", deadline });
        var receipt = JsonSerializer.SerializeToElement(new { code = "ok" });
        foreach (var current in new[] { adapter, explicitAdapter })
        {
            await Assert.That(current.Invoke(bindings[prefix + "request"], [state]).GetProperty("id").GetString()).IsEqualTo("p1");
            await Assert.That(current.Invoke(bindings[prefix + "deadline"], [state]).GetDateTimeOffset()).IsEqualTo(deadline);
            await Assert.That(current.Invoke(bindings[prefix + "onSuccess"], [state, receipt]).GetProperty("code").GetString()).IsEqualTo("ok");
        }

        await Assert.That(newAdapter.Invoke(bindings[prefix + "onSuccess"], [state, receipt]).GetProperty("code").GetString()).IsEqualTo("changed");
    }

    [Test]
    public async Task InlineAdaptersPreserveDiscardParametersAndDecimalConstants()
    {
        var source = InlineService
            .Replace("public override WorkflowPlan", "private const decimal Factor = 1.5m; public override WorkflowPlan", StringComparison.Ordinal)
            .Replace("static (s, receipt) => s with { Code = receipt.Code }",
                "static (_, _) => new State(\"x\", default, Factor * 2m == 3m ? \"yes\" : \"no\")", StringComparison.Ordinal);
        var (graph, adapter, _, _) = CompileInline(source);
        var success = graph.Transitions.Single().FindEdge("send", EdgeKind.Success)!.Function!;
        var state = JsonSerializer.SerializeToElement(new { id = "p", deadline = DateTimeOffset.UnixEpoch });
        var receipt = JsonSerializer.SerializeToElement(new { code = "ok" });
        await Assert.That(adapter.Invoke(success, [state, receipt]).GetProperty("code").GetString()).IsEqualTo("yes");
    }

    private static (CompiledService Graph, IContinuationBindings Adapter, ActivationManifest Manifest, string Key)
        CompileInline(string source)
    {
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Ship.cs", source)], out var output);
        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        if (!emitted.Success || run.Diagnostics.ExceptReviewReducers().Any())
        {
            throw new InvalidOperationException(string.Join("\n", run.Diagnostics.Concat(emitted.Diagnostics)));
        }

        var image = stream.ToArray();
        var assembly = System.Reflection.Assembly.Load(image);
        var graph = (CompiledService)assembly.GetType("Shipping")!.GetProperty("CompiledService")!.GetValue(null)!;
        var generated = assembly.GetType("ShippingContinuationBindings", true)!;
        var adapter = (IContinuationBindings)Activator.CreateInstance(generated, JsonSerializerOptions.Web)!;
        var digest = Convert.ToHexStringLower(SHA256.HashData(image));
        var activated = (IActivatedContinuationBindings)generated.GetMethod("Activate")!.Invoke(adapter, [graph.Coordinator, digest])!;
        var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, digest, activated.Bindings, activated.Readers,
            graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest)),
            JsonSerializer.SerializeToElement(new { environment = "test" }));
        var workflow = assembly.GetType("Domain.Ship")!;
        var plan = (System.Collections.IEnumerable)workflow.GetProperty("Flow")!.GetValue(Activator.CreateInstance(workflow))!;
        var item = plan.Cast<object>().First();
        return (graph, adapter, manifest, (string)item.GetType().GetProperty("Key")!.GetValue(item)!);
    }

    [Test]
    public async Task InlineSignalAndDurationInferTheirTypesFromTheContract()
    {
        var source = InlineService.Replace("Finish(\"done\")", """
            Delay("wait", static s => TimeSpan.FromDays(s.Code == null ? 1 : 2)),
            AwaitSignal("receive", "result", Shipping.Result, static (s, r) => s with { Code = r.Code }),
            Finish("done")
            """, StringComparison.Ordinal)
            .Replace("public static Pool Pool", """
                public static MessageContract<Domain.Receipt> Result { get; } = new("parcel.receipt", 1);
                public static Pool Pool
                """, StringComparison.Ordinal);
        var (graph, adapter, _, _) = CompileInline(source);
        var bindings = RoleArtifacts.Requirements(graph.Coordinator).Bindings.ToDictionary(b => b.Id, StringComparer.Ordinal);
        var state = JsonSerializer.SerializeToElement(new { id = "p", deadline = DateTimeOffset.UnixEpoch });
        var receipt = JsonSerializer.SerializeToElement(new { code = "paid" });
        await Assert.That(adapter.Invoke(bindings["wf:4:ship:1:4:wait:duration"], [state]).GetString()).IsEqualTo("1.00:00:00");
        var received = adapter.Invoke(bindings["wf:4:ship:1:7:receive:onSignaled"], [state, receipt]);
        await Assert.That(received.GetProperty("code").GetString()).IsEqualTo("paid");
    }

    [Test]
    [Arguments("s => s.Deadline", "s => s.Deadline")]
    [Arguments("static s => DateTimeOffset.UtcNow", "DateTimeOffset.UtcNow")]
    [Arguments("static s => By(s)", "By(s)")]
    [Arguments("static s => Guid.NewGuid() == Guid.Empty ? s.Deadline : default", "Guid.NewGuid()")]
    [Arguments("static s => System.IO.File.Exists(s.Id) ? s.Deadline : default", "System.IO.File.Exists(s.Id)")]
    [Arguments("static s => { s = s with { Code = null }; return s.Deadline; }", "static s => { s = s with { Code = null }; return s.Deadline; }")]
    public async Task InlineUnsafeExpressionsIdentifySource(string replacement, string span)
    {
        var source = InlineService.Replace("static s => s.Deadline", replacement, StringComparison.Ordinal);
        var diagnostic = Run(source).Diagnostics.Single();
        await Assert.That(diagnostic.Id).IsEqualTo("BF114");
        await Assert.That(source.Substring(diagnostic.Location.SourceSpan.Start, diagnostic.Location.SourceSpan.Length)).IsEqualTo(span);
        await Assert.That(diagnostic.GetMessage()).Contains("job");
    }

    [Test]
    public async Task InlineWorkflowVersionAndLongKeysHaveDistinctPortableIdentities()
    {
        var longName = new string('s', 128);
        var source = InlineService.Replace("new(\"send\", 1)", $"new(\"{longName}\", 1)", StringComparison.Ordinal);
        var (first, _, _, key) = CompileInline(source);
        var (second, _, _, _) = CompileInline(source.Replace("Workflow(\"ship\", 1", "Workflow(\"ship\", 2", StringComparison.Ordinal));
        await Assert.That(key).IsEqualTo(longName);
        var ids = RoleArtifacts.Requirements(first.Coordinator).Bindings.Select(binding => binding.Id).ToArray();
        await Assert.That(ids.Distinct(StringComparer.Ordinal).Count()).IsEqualTo(3);
        await Assert.That(ids.All(id => id.Length == 67 && id.StartsWith("wf:", StringComparison.Ordinal))).IsTrue();
        await Assert.That(RoleArtifacts.Requirements(second.Coordinator).Bindings.Select(b => b.Id).Intersect(ids, StringComparer.Ordinal)).IsEmpty();
    }

    [Test]
    [Arguments("s => this.Now", "BF114")]
    [Arguments("static async s => await System.Threading.Tasks.Task.FromResult(s.Deadline)", "BF002")]
    [Arguments("static s => s.Now", "BF114")]
    public async Task InlineCapturedOrComputedClockAndAwaitCannotGenerateAdapters(string expression, string expected)
    {
        var source = InlineService.Replace("static s => s.Deadline", expression, StringComparison.Ordinal)
            .Replace("public override WorkflowPlan<State>", "private DateTimeOffset Now => DateTimeOffset.Now; public override WorkflowPlan<State>", StringComparison.Ordinal)
            .Replace("string? Code);", "string? Code) { public DateTimeOffset Now => DateTimeOffset.Now; }", StringComparison.Ordinal);
        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics.Single().Id).IsEqualTo(expected);
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task InlineRepetitionRequiresStableKeysAndBindingOverridesSurvive()
    {
        var duplicate = InlineService.Replace("Finish(\"done\")", "Dispatch(\"second\", Shipping.Send, Build, By, Apply), Finish(\"done\")", StringComparison.Ordinal);
        var error = Run(duplicate).Diagnostics.Single();
        await Assert.That(error.Id).IsEqualTo("BF115");
        await Assert.That(error.GetMessage()).Contains("explicit key");
        var distinct = duplicate.Replace("Dispatch(Shipping.Send,", "Dispatch(\"first\", Shipping.Send,", StringComparison.Ordinal)
            .Replace("deadline:", "admissionDeadline:", StringComparison.Ordinal)
            .Replace("static s => new Projection(s.Id)", "[Binding(\"stable.request\")] static (s) => new Projection(s.Id)", StringComparison.Ordinal);
        var (graph, _, _, _) = CompileInline(distinct);
        var ids = RoleArtifacts.Requirements(graph.Coordinator).Bindings.Select(b => b.Id).ToArray();
        await Assert.That(ids).Contains("stable.request");
        await Assert.That(ids).Contains("wf:4:ship:1:5:first:deadline");
        await Assert.That(ids).Contains("wf:4:ship:1:4:send:deadline");
    }
}
