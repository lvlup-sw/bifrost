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
using Bifrost.Tests.Shared;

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
        var success = (graph.Transitions.Single().FindEdge("send", EdgeKind.Success) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.");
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
        var shippingType = assembly.GetType("Shipping") ?? throw new InvalidOperationException("Expected Shipping type.");
        var compiledProp = shippingType.GetProperty("CompiledService") ?? throw new InvalidOperationException("Expected CompiledService property.");
        var graph = (CompiledService)(compiledProp.GetValue(null) ?? throw new InvalidOperationException("Expected CompiledService value."));
        var generated = assembly.GetType("ShippingContinuationBindings", true) ?? throw new InvalidOperationException("Expected non-null value.");
        var adapter = (IContinuationBindings)(Activator.CreateInstance(generated, JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value."));
        var digest = Convert.ToHexStringLower(SHA256.HashData(image));
        var activated = (IActivatedContinuationBindings)((generated.GetMethod("Activate") ?? throw new InvalidOperationException("Expected non-null value.")).Invoke(adapter, [graph.Coordinator, digest]) ?? throw new InvalidOperationException("Expected non-null value."));
        var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, digest, activated.Bindings, activated.Readers,
            graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest)),
            JsonSerializer.SerializeToElement(new { environment = "test" }));
        var workflow = assembly.GetType("Domain.Ship") ?? throw new InvalidOperationException("Expected non-null value.");
        var plan = (System.Collections.IEnumerable)((workflow.GetProperty("Flow") ?? throw new InvalidOperationException("Expected non-null value.")).GetValue(Activator.CreateInstance(workflow)) ?? throw new InvalidOperationException("Expected non-null value."));
        var item = plan.Cast<object>().First();
        return (graph, adapter, manifest, (string)((item.GetType().GetProperty("Key") ?? throw new InvalidOperationException("Expected non-null value.")).GetValue(item) ?? throw new InvalidOperationException("Expected non-null value.")));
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

    private static string ConversionSource(string expression) => InlineService
        .Replace("public sealed record Receipt(string Code);", """
            public sealed record Token(string Id)
            {
                public static implicit operator string(Token token) => Guid.NewGuid().ToString();
            }
            public sealed record Receipt(Token? Code);
            """, StringComparison.Ordinal)
        .Replace("Code = receipt.Code", "Code = " + expression, StringComparison.Ordinal)
        .Replace("Code = r.Code", "Code = r.Code ?? s.Id", StringComparison.Ordinal);

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Worker")]
    [Arguments("Dispatcher")]
    public async Task InlineInvalidEditRemovesEveryRoleArtifactAndRecovers(string role)
    {
        var options = new RoleOptions(role);
        var baseline = GenerateWithOutput(options, [("Ship.cs", InlineService)], out var output);
        var input = output.RemoveSyntaxTrees(baseline.GeneratedTrees);
        var tree = input.SyntaxTrees.Single();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            [new WorkflowIncrementalGenerator().AsSourceGenerator()], [], (CSharpParseOptions)tree.Options, options);
        driver = driver.RunGenerators(input);
        var original = driver.GetRunResult();
        await Assert.That(original.GeneratedTrees).IsNotEmpty();
        var source = ConversionSource("receipt.Code ?? s.Id");
        var edited = input.ReplaceSyntaxTree(tree, tree.WithChangedText(Microsoft.CodeAnalysis.Text.SourceText.From(source)));
        await Assert.That(edited.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
        driver = driver.RunGenerators(edited);
        var invalid = driver.GetRunResult();
        await Assert.That(invalid.GeneratedTrees).IsEmpty();
        var error = invalid.Diagnostics.Single(d => d.Id == "BF114");
        await Assert.That(source.Substring(error.Location.SourceSpan.Start, error.Location.SourceSpan.Length)).IsEqualTo("receipt.Code");
        var restored = driver.RunGenerators(input).GetRunResult();
        await Assert.That(restored.GeneratedTrees.Select(t => t.ToString()).SequenceEqual(original.GeneratedTrees.Select(t => t.ToString()))).IsTrue();
        await Assert.That(Artifacts(restored)).IsEqualTo(Artifacts(RunForRole(role, ExplicitService)));
    }

    [Test]
    [Arguments("receipt.Code")]
    [Arguments("(string)receipt.Code!")]
    [Arguments("s.Code == null ? receipt.Code : s.Id")]
    [Arguments("s.Code switch { null => receipt.Code, _ => s.Id }")]
    [Arguments("receipt.Code ?? s.Id")]
    public async Task InlineConversionsCannotInvokeUserCode(string expression)
    {
        var source = ConversionSource(expression);
        var run = RunForRole("Coordinator", source);
        await Assert.That(run.Diagnostics.Single().Id).IsEqualTo("BF114");
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task InlineNullableFallbacksPreserveBothBranches()
    {
        var source = InlineService
            .Replace("Receipt(string Code)", "Receipt(string? Code, int? Count)", StringComparison.Ordinal)
            .Replace("Code = receipt.Code", "Code = (receipt.Count + 1 ?? 0) > 0 ? receipt.Code ?? s.Id : s.Code", StringComparison.Ordinal);
        var (graph, adapter, _, _) = CompileInline(source);
        var success = (graph.Transitions.Single().FindEdge("send", EdgeKind.Success) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.");
        var state = JsonSerializer.SerializeToElement(new { id = "p", deadline = DateTimeOffset.UnixEpoch, code = "original" });
        foreach (var (count, code, expected) in new (int? Count, string? Code, string Expected)[]
            {
                (1, "recorded", "recorded"),
                (1, null, "p"),
                (null, "recorded", "original"),
            })
        {
            var receipt = JsonSerializer.SerializeToElement(new { code, count });
            await Assert.That(adapter.Invoke(success, [state, receipt]).GetProperty("code").GetString()).IsEqualTo(expected);
        }
    }

    [Test]
    [Arguments("new Secret(s.Id).Id", "new Secret(s.Id)")]
    [Arguments("s is object && (object)s is Secret ? s.Id : s.Code!", "Secret")]
    [Arguments("new Projection(s.Id).Computed", "new Projection(s.Id).Computed")]
    [Arguments("((dynamic)s).Id", "((dynamic)s).Id")]
    public async Task InlineAdapterCannotReachHiddenMembers(string expression, string fragment)
    {
        var source = InlineService
            .Replace("public override WorkflowPlan", "private sealed record Secret(string Id); public override WorkflowPlan", StringComparison.Ordinal)
            .Replace("record Request(string Id);", "record Request(string Id) { public string Computed => Guid.NewGuid().ToString(); }", StringComparison.Ordinal)
            .Replace("new Projection(s.Id)", "new Projection(" + expression + ")", StringComparison.Ordinal);
        var run = RunForRole("Coordinator", source);
        var error = run.Diagnostics.Single();
        await Assert.That(error.Id).IsEqualTo("BF114");
        await Assert.That(source.Substring(error.Location.SourceSpan.Start, error.Location.SourceSpan.Length)).Contains(fragment);
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task InlineRecordCopyCannotRunACustomConstructor()
    {
        var source = InlineService.Replace("string? Code);", """
            string? Code)
            {
                private State(State prior)
                {
                    Id = Guid.NewGuid().ToString();
                    Deadline = prior.Deadline;
                    Code = prior.Code;
                }
            }
            """, StringComparison.Ordinal);
        var run = RunForRole("Coordinator", source);
        await Assert.That(run.Diagnostics.Single().Id).IsEqualTo("BF114");
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }

    [Test]
    [Arguments("request")]
    [Arguments("deadline")]
    [Arguments("signal")]
    [Arguments("failure")]
    public async Task InlineEveryBindingUsesTheSameConversionRules(string position)
    {
        var source = InlineService.Replace("public sealed record State(string Id, DateTimeOffset Deadline, string? Code);", """
            public sealed record State(string Id, DateTimeOffset Deadline, string? Code, Token? Token);
            public sealed record Token(string Id)
            {
                public static implicit operator string(Token token) => Guid.NewGuid().ToString();
                public static implicit operator DateTimeOffset(Token token) => DateTimeOffset.UtcNow;
            }
            """, StringComparison.Ordinal);
        source = position switch
        {
            "request" => source.Replace("new Projection(s.Id)", "new Projection(s.Token ?? s.Id)", StringComparison.Ordinal),
            "deadline" => source.Replace("static s => s.Deadline", "static s => s.Token ?? s.Deadline", StringComparison.Ordinal),
            "signal" => source.Replace("Finish(\"done\")", """
                AwaitSignal<Receipt>("wait", "result", "parcel.receipt", static (s, _) => s with { Code = s.Token ?? s.Id }),
                Finish("done")
                """, StringComparison.Ordinal),
            "failure" => source.Replace("Code = receipt.Code })", "Code = receipt.Code }, onFailure: static (s, _) => s with { Code = s.Token ?? s.Id })", StringComparison.Ordinal),
            _ => throw new ArgumentOutOfRangeException(nameof(position)),
        };
        var run = RunForRole("Coordinator", source);
        var error = run.Diagnostics.Single();
        await Assert.That(error.Id).IsEqualTo("BF114");
        await Assert.That(source.Substring(error.Location.SourceSpan.Start, error.Location.SourceSpan.Length)).IsEqualTo("s.Token");
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task InlinePartialGetterCannotHideUserCode()
    {
        var source = InlineService
            .Replace("public sealed record Receipt(string Code);", """
                public sealed partial record Receipt(string Code) { public partial string Computed { get; } }
                public sealed partial record Receipt { public partial string Computed => Guid.NewGuid().ToString(); }
                """, StringComparison.Ordinal)
            .Replace("Code = receipt.Code", "Code = receipt.Computed", StringComparison.Ordinal);
        var run = RunForRole("Coordinator", source);
        await Assert.That(run.Diagnostics.Single().Id).IsEqualTo("BF114");
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task InlineSafeCastPreservesTheNullFallback()
    {
        var source = InlineService.Replace("Code = receipt.Code", "Code = ((object)receipt as string) ?? s.Id", StringComparison.Ordinal);
        var (graph, adapter, _, _) = CompileInline(source);
        var success = (graph.Transitions.Single().FindEdge("send", EdgeKind.Success) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.");
        var state = JsonSerializer.SerializeToElement(new { id = "original", deadline = DateTimeOffset.UnixEpoch });
        var receipt = JsonSerializer.SerializeToElement(new { code = "ignored" });
        await Assert.That(adapter.Invoke(success, [state, receipt]).GetProperty("code").GetString()).IsEqualTo("original");
    }

    [Test]
    public async Task InlineNullableAnnotationSurvivesSemanticLowering()
    {
        var source = InlineService.Replace("new Projection(s.Id)", "new Projection(s.Code!)", StringComparison.Ordinal);
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Ship.cs", source)], out var output);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(output.GetDiagnostics().Where(d => d.Id == "CS8604")).IsEmpty();
    }

    [Test]
    [Arguments("receipt.Code ?? s.Id")]
    [Arguments("(receipt.Code + receipt.Code) is null ? s.Id : s.Code")]
    public async Task InlineLiftedOperatorsAndNullableValueConversionsCannotInvokeUserCode(string expression)
    {
        var source = ConversionSource(expression)
            .Replace("sealed record Token", "readonly record struct Token", StringComparison.Ordinal)
            .Replace("public static implicit operator string", """
                public static Token operator +(Token left, Token right) => new Token(Guid.NewGuid().ToString());
                public static implicit operator string
                """, StringComparison.Ordinal);
        var run = RunForRole("Coordinator", source);
        await Assert.That(run.Diagnostics.Single().Id).IsEqualTo("BF114");
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task InlineBindingsAcceptBuiltInFrameworkValueRecords()
    {
        const string source = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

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
                        Dispatch(
                            "send",
                            Shipping.Send,
                            request: static s => new Request(s.Id),
                            operationKey: static s => new OperationKey(s.Id),
                            admissionDeadline: static s => s.Deadline,
                            onSuccess: static (s, receipt) => s with { Code = receipt.Code },
                            onFailure: static (s, failure) => s with { Code = failure.Code },
                            onCancelled: static (s, cancelled) => s with { Code = cancelled.Reason ?? s.Id },
                            onReviewRequired: static (s, review) => s with { Code = review.Code }),
                        Finish("done"),
                    ];
                }
            }

            [Service("shipping")]
            [IncludesWorkflow(typeof(Domain.Ship))]
            public static partial class Shipping
            {
                public static Pool Carriers { get; } = new("carriers");
                public static Job<Domain.Request, Domain.Receipt> Send { get; } = new("send", 1)
                {
                    InputSchema = "parcel.request",
                    ResultSchema = "parcel.receipt",
                    Pool = Carriers,
                    HandlerKey = "shipping.send",
                };
            }
            """;
        var (graph, adapter, _, _) = CompileInline(source);
        var flow = graph.Transitions.Single();
        var state = JsonSerializer.SerializeToElement(new { id = "op-42", deadline = DateTimeOffset.UnixEpoch, code = (string?)null });
        var operationBinding = TestValue.Required(flow.Nodes["send"].Dispatch).Operation ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(adapter.Invoke(operationBinding, [state]).GetString()).IsEqualTo("op-42");
        var failureBinding = (flow.FindEdge("send", EdgeKind.Failure) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.");
        var failurePayload = JsonSerializer.SerializeToElement(new { code = "declined" });
        await Assert.That(adapter.Invoke(failureBinding, [state, failurePayload]).GetProperty("code").GetString()).IsEqualTo("declined");
        var cancelledBinding = (flow.FindEdge("send", EdgeKind.Cancelled) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.");
        var cancelledPayload = JsonSerializer.SerializeToElement(new { reason = "user-abort" });
        await Assert.That(adapter.Invoke(cancelledBinding, [state, cancelledPayload]).GetProperty("code").GetString()).IsEqualTo("user-abort");
        var reviewBinding = (flow.FindEdge("send", EdgeKind.ReviewRequired) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.");
        var reviewPayload = JsonSerializer.SerializeToElement(new { code = "manual-check" });
        await Assert.That(adapter.Invoke(reviewBinding, [state, reviewPayload]).GetProperty("code").GetString()).IsEqualTo("manual-check");
    }
}
