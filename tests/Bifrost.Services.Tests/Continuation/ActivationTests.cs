// -----------------------------------------------------------------------
// <copyright file="ActivationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Execution.Continuation;

namespace Strategos.Services.Tests.Continuation;

/// <summary>Verifies immutable executable identity and deterministic activated transition traces.</summary>
public sealed class ActivationTests
{
    private static readonly DateTimeOffset CapturedAt = new(2035, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly VersionedKey Workflow = new("activate", 1);

    /// <summary>A reducer body change keeps the graph stable and requires a different activation.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task ReducerOnlyChangesActivationIdentity()
    {
        var original = Compile(Reduce);
        var replacement = Compile(ChangedReducer);
        var firstBinding = new RuntimeBindings(original.Coordinator, Reduce);
        var changed = new RuntimeBindings(replacement.Coordinator, ChangedReducer);
        var first = Create(original, firstBinding, """{"admissionSeconds":45,"mode":"example"}""");
        var second = Create(replacement, changed, """{"mode":"example","admissionSeconds":45}""");
        var reordered = Create(original, firstBinding, """{"mode":"example","admissionSeconds":45}""");
        await Assert.That(replacement.Digest).IsEqualTo(original.Digest);
        await Assert.That(second.Identity).IsNotEqualTo(first.Identity);
        await Assert.That(reordered.Identity).IsEqualTo(first.Identity);
        await Assert.That(() => new WorkflowActivation(first, original.Coordinator, changed)).Throws<ArgumentException>();

        var retained = new WorkflowActivation(first, original.Coordinator, firstBinding);
        var current = new WorkflowActivation(second, replacement.Coordinator, changed);
        var catalog = new WorkflowActivationCatalog(current, [retained]);
        await Assert.That(catalog.Current.Manifest.Identity).IsEqualTo(second.Identity);
        await Assert.That(catalog.Find(first.Identity)?.Manifest.Identity).IsEqualTo(first.Identity);
    }

    /// <summary>Reordering matching alternatives changes the graph, activation, and selected edge.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task BranchPriorityChangesGraphAndActivationIdentity()
    {
        var original = CompileBranch(reverse: false);
        var replacement = CompileBranch(reverse: true);
        var portable = ServiceCompiler.CompileJson(replacement.PortableJson).Service!;
        var current = Load(original, Reduce);
        var changed = Load(replacement, Reduce);
        var loadedPortable = Load(portable, Reduce);

        await Assert.That(replacement.Digest).IsNotEqualTo(original.Digest);
        await Assert.That(changed.Manifest.Identity).IsNotEqualTo(current.Manifest.Identity);
        await Assert.That(portable.Digest).IsEqualTo(replacement.Digest);
        await Assert.That(loadedPortable.Manifest.Identity).IsEqualTo(changed.Manifest.Identity);
        await Assert.That(current.FindWorkflow(Workflow)!.SelectBranch("choose", _ => true).Target).IsEqualTo("first");
        await Assert.That(loadedPortable.FindWorkflow(Workflow)!.SelectBranch("choose", _ => true).Target).IsEqualTo("second");
    }

    /// <summary>Accepts independently compiled portable nodes and refuses a changed transition table.</summary>
    [Test]
    public async Task PlannerMatchesPortableBranchesAndRejectsChangedPriority()
    {
        var original = CompileBranch(reverse: false);
        var imported = ServiceCompiler.CompileJson(original.PortableJson).Service!;
        var changed = CompileBranch(reverse: true);
        var bindings = new RuntimeBindings(original.Coordinator, Reduce);
        var inputs = new WorkflowActivationInputs(CapturedAt, "{}");
        var activated = new WorkflowActivation(Create(original, bindings, "{}"), original.Coordinator, bindings);
        var functions = activated.Bind(inputs);
        _ = new ContinuationPlanner(original.Transitions.Single(), imported.Coordinator, functions);
        await Assert.That(() => new ContinuationPlanner(original.Transitions.Single(), changed.Coordinator, functions))
            .Throws<ArgumentException>();
    }

    /// <summary>Runs identical C# and portable JSON transition traces using recorded facts and distinct clocks.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task PortableAndCSharpReplayTheSameSuccessAndFailureTraces()
    {
        var code = Compile(Reduce);
        var portable = ServiceCompiler.CompileJson(code.PortableJson).Service!;
        var codeActivation = Load(code, Reduce);
        var portableActivation = Load(portable, Reduce);
        await Assert.That(portableActivation.Manifest.Identity).IsEqualTo(codeActivation.Manifest.Identity);
        foreach (var kind in new[] { EdgeKind.Success, EdgeKind.Failure })
        {
            var fromCode = Trace(codeActivation, kind);
            var fromPortable = Trace(portableActivation, kind);
            await Assert.That(fromPortable).IsEqualTo(fromCode);
            await Assert.That(fromCode.Operation).IsEqualTo(fromCode.Invocation.ToString("N"));
            await Assert.That(fromCode.Request).IsEqualTo("captured note");
            await Assert.That(fromCode.Deadline).IsEqualTo(CapturedAt.AddSeconds(45));
            await Assert.That(fromCode.Result).IsEqualTo(kind == EdgeKind.Success
                ? "effect:2035-06-15T12:00:03.0000000+00:00"
                : "rejected:captured note");
        }
    }

    private static CompiledService Compile(Func<string, string, string> reducer)
    {
        var builder = Strategos.Builders.Service.Create("activation-fixture");
        var schema = new Schema<string>("fixture.value");
        var job = builder.Job("side-effect", 1, schema, schema).In(builder.Pool("default")).Handler("fixture.handler");
        builder.Workflow(Workflow.Name, Workflow.Version, schema).Dispatch("job", job, dispatch => dispatch
            .Request("fixture.request", Request)
            .Deadline("fixture.deadline", Deadline)
            .OnSuccess("fixture.reducer", reducer)
            .OnFailure("fixture.failure", Fail));
        return ServiceCompiler.Compile(builder.Build()).Service!;
    }

    private static CompiledService CompileBranch(bool reverse)
    {
        var builder = Strategos.Builders.Service.Create("activation-fixture");
        string[] priorities = reverse ? ["second", "first"] : ["first", "second"];
        builder.Workflow(Workflow.Name, Workflow.Version, new Schema<string>("fixture.value"))
            .Branch("choose", branch =>
            {
                foreach (string target in priorities)
                {
                    branch.When(target, $"fixture.{target}", Always, target);
                }

                branch.Otherwise("fallback");
            })
            .End("first")
            .End("second")
            .End("fallback");
        return ServiceCompiler.Compile(builder.Build()).Service!;
    }

    private static WorkflowActivation Load(CompiledService compiled, Func<string, string, string> reducer)
    {
        var loaded = new RuntimeBindings(compiled.Coordinator, reducer);
        return new(Create(compiled, loaded, """{"admissionSeconds":45,"mode":"example"}"""), compiled.Coordinator, loaded);
    }

    private static ActivationManifest Create(CompiledService compiled, RuntimeBindings loaded, string json)
    {
        using var settings = JsonDocument.Parse(json);
        return ActivationManifest.Create(compiled.Coordinator, compiled.Worker, loaded.ArtifactDigest, loaded.Bindings, loaded.Readers,
            compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker"),
                Digest("worker-handler"), Digest("worker-input"), Digest("worker-output"))), settings.RootElement);
    }

    private static TraceResult Trace(WorkflowActivation activation, EdgeKind kind)
    {
        var facts = WorkflowActivationInputs.Capture(CapturedAt, JsonSerializer.SerializeToElement("captured note"));
        var run = new WorkflowRunIdentity("tenant", "scope", 1, Workflow, activation.Manifest.GraphDigest)
            { ActivationId = activation.Manifest.Identity };
        var invocation = Guid.Parse("10000000-0000-0000-0000-000000000001");
        var cursor = Guid.Parse("20000000-0000-0000-0000-000000000002");
        var work = Guid.Parse("30000000-0000-0000-0000-000000000003");
        var table = activation.FindWorkflow(Workflow)!;
        var initial = JsonSerializer.SerializeToElement("irrelevant mutable value");
        var planner = new ContinuationPlanner(table, activation.Coordinator, activation.Bind(facts), activation.Manifest, () => invocation);
        var intent = planner.Prepare(run, "job", cursor, initial);
        var notice = new OutcomeNotification(intent.Address, work, 3);
        var outcome = new CommittedDispatchOutcome(notice, kind, intent.ResultSchema, JsonSerializer.SerializeToElement("effect"), "no-effect");
        var resume = new ContinuationPlanner(table, activation.Coordinator,
            activation.Bind(facts, CapturedAt.AddSeconds(3)), activation.Manifest, () => invocation);
        var decision = resume.Plan(notice, new(1, 1, new(intent, DispatchPhase.AwaitingOutcome, work), initial, 3, outcome));
        using var request = JsonDocument.Parse(intent.InputBytes.AsMemory());
        return new(intent.InvocationId, intent.OperationKey, intent.AdmissionDeadline, request.RootElement.GetString()!, decision.Mutation!.State.GetString()!);
    }

    private static string Digest(string value) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private static string Request(string state) => state;

    private static bool Always(string _) => true;

    private static DateTimeOffset Deadline(string _) => CapturedAt;

    private static string Reduce(string _, string result) => result;

    private static string ChangedReducer(string _, string result) => "changed " + result;

    private static string Fail(string state, DispatchFailure _) => state;

    private sealed record TraceResult(Guid Invocation, string Operation, DateTimeOffset Deadline, string Request, string Result);

    private sealed class RuntimeBindings : IActivatedContinuationBindings
    {
        private readonly Func<string, string, string> reducer;

        public RuntimeBindings(CoordinatorManifest coordinator, Func<string, string, string> reducer)
        {
            this.reducer = reducer;
            var requirements = RoleArtifacts.Requirements(coordinator);
            var bytes = reducer.Method.GetMethodBody()!.GetILAsByteArray()!;
            ArtifactDigest = Digest("coordinator");
            Bindings = requirements.Bindings.Select(binding => new ActivationComponent(binding.Id,
                binding.Id == "fixture.reducer" ? Convert.ToHexStringLower(SHA256.HashData(bytes)) : Digest(binding.Id))).ToImmutableArray();
            Readers = requirements.SchemaIds.Select(schema => new ActivationComponent(schema, Digest(schema))).ToImmutableArray();
        }

        public string ArtifactDigest { get; }

        public ImmutableArray<ActivationComponent> Bindings { get; }

        public ImmutableArray<ActivationComponent> Readers { get; }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "fixture.request" => context.Facts,
                "fixture.deadline" => JsonSerializer.SerializeToElement(
                    context.CapturedAt.AddSeconds(context.EffectiveSettings.GetProperty("admissionSeconds").GetInt32())),
                "fixture.reducer" => JsonSerializer.SerializeToElement(
                    this.reducer(arguments[0].GetString()!, arguments[1].GetString()!) + ":" + context.OutcomeRecordedAt!.Value.ToString("O")),
                "fixture.failure" => JsonSerializer.SerializeToElement("rejected:" + context.Facts.GetString()),
                _ => throw new InvalidOperationException("Unexpected fixture binding."),
            };
    }
}
