using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private static string RetrySource(string policy, string recovery = "Idempotent") => $$"""
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        [Service("shipping"), IncludesWorkflow(typeof(Domain.Ship))]
        public static partial class Shipping
        {
            public static Pool Pool { get; } = new("main");
            public static Job<int, int> Send { get; } = new("send", 1)
            {
                InputSchema = "number", ResultSchema = "number", HandlerKey = "send",
                Recovery = JobRecovery.{{recovery}}, Pool = Pool,
            };
        }

        namespace Domain
        {
            [Workflow("ship", 1, "number")]
            public sealed class Ship : Workflow<int>
            {
                public override WorkflowPlan<int> Flow =>
                [
                    Dispatch(Shipping.Send, static s => s, Deadline, static (s, receipt) => s + receipt,
                        onFailure: static (s, failure) => -1,
                        onReviewRequired: static (s, review) => -2,
                        {{policy}}),
                    Finish("done"),
                ];

                [Binding("deadline")] public static DateTimeOffset Deadline(int state) => DateTimeOffset.MaxValue;
            }
        }
        """;

    private sealed class RetryProbe(JobRecovery recovery, RetryPolicy? retry, VisitPolicy<int>? policy = null) : Workflow<int>
    {
        public override WorkflowPlan<int> Flow =>
        [
            Dispatch(new Job<int, int>("send", 1) { Pool = new Pool("main"), Recovery = recovery },
                static state => state, static _ => DateTimeOffset.MaxValue, static (state, result) => state + result,
                policy: policy, retry: retry),
            Finish("done"),
        ];
    }

    private sealed class KeyedRetryProbe(JobRecovery recovery, RetryPolicy budget, bool compensate) : Workflow<int>
    {
        private readonly Job<int, int> job = new("send", 1) { Pool = new Pool("main"), Recovery = recovery };

        public override WorkflowPlan<int> Flow =>
        [
            Dispatch("send", this.job, static s => s, static _ => DateTimeOffset.MaxValue, static (s, value) => s + value,
                policy: compensate
                    ? new(Compensation: CompensateJob("undo", this.job, static (s, _) => s, retry: budget))
                    : new(Retry: budget)),
            Finish("done"),
        ];
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RetryKeyedDispatchAndCompensationValidateConstructedBudgets(bool compensate)
    {
        await Assert.That(() => new KeyedRetryProbe(JobRecovery.Reconcile, new(2, TimeSpan.Zero), compensate).Flow)
            .Throws<ArgumentException>();
        await Assert.That(() => new KeyedRetryProbe(JobRecovery.Idempotent, new(33, TimeSpan.Zero), compensate).Flow)
            .Throws<ArgumentOutOfRangeException>();
        await Assert.That(new KeyedRetryProbe(JobRecovery.Reconcile, new(1, TimeSpan.Zero), compensate).Flow.Count).IsEqualTo(2);
    }

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task RetryFragmentCannotBypassRecoveryWithAKeyedDispatch(string role)
    {
        var fragment = RetrySource("policy: new(Retry: new RetryPolicy(2, TimeSpan.Zero))", "Reconcile")
            .Replace("Dispatch(Shipping.Send,", "Dispatch(\"send\", Shipping.Send,", StringComparison.Ordinal)
            .Replace("public override WorkflowPlan<int> Flow =>",
                "public override WorkflowPlan<int> Flow => [.. Fragment]; private static WorkflowPlan<int> Fragment =>", StringComparison.Ordinal);
        var rejected = RunForRole(role, fragment);
        await Assert.That(rejected.GeneratedTrees).IsEmpty();
        await Assert.That(rejected.Diagnostics.Any(d => d.GetMessage().Contains("JobRecovery.Idempotent", StringComparison.Ordinal))).IsTrue();
        var accepted = RunForRole(role, fragment.Replace("JobRecovery.Reconcile", "JobRecovery.Idempotent", StringComparison.Ordinal));
        await Assert.That(accepted.Diagnostics).IsEmpty();
        await Assert.That(accepted.GeneratedTrees).IsNotEmpty();
    }

    [Test]
    public async Task RetryRetainedCoordinatorKeepsItsPolicyButNewImportsMustBeSafe()
    {
        const string digest = "42c611ef1d739b188732876495822cb162095e0e3b8ee6decd7931d1712f1169";
        var legacy = Fixture("workflow-policies.service.json").Replace("Idempotent", "Reconcile", StringComparison.Ordinal);
        var definition = GraphValidator.Normalize(ServiceCompiler.ReadPortableJson(legacy, out _) ?? throw new InvalidOperationException("Expected non-null value."));
        var bytes = JsonSerializer.SerializeToUtf8Bytes(definition, CompilerJsonContext.Default.ServiceDefinition);
        await Assert.That(PortablePlatform.Sha256Hex(bytes)).IsEqualTo(digest);
        var artifact = RoleArtifacts.Coordinator(definition, digest);
        var retained = RoleArtifacts.ReadCoordinator(RoleArtifacts.Write(artifact), artifact.Header.RoleSchemaVersion, digest);
        var table = RoleArtifacts.TransitionsFor(retained, new("process", 1));
        await Assert.That(table.Nodes["dispatch"].Retry).IsEqualTo(new RetryPolicy(3, TimeSpan.FromSeconds(4)));
        await Assert.That((table.FindEdge("dispatch", EdgeKind.Success) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsEqualTo("decision");
        var refused = ServiceCompiler.CompileJson(legacy);
        await Assert.That(refused.Service).IsNull();
        await Assert.That(refused.Diagnostics.Single().Message).Contains("JobRecovery.Idempotent");
        var generated = RunForRole("Coordinator", "", new TestFile("legacy.service.json", legacy));
        await Assert.That(generated.Diagnostics.Single().Id).IsEqualTo("BF103");
        await Assert.That(generated.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task RetryRuntimeRejectsConflictingOrUnsafeDispatchAndPreservesPolicy()
    {
        var budget = Retry.UpTo(3);
        var policy = new VisitPolicy<int>(Context: "tracking");
        var original = policy with { Retry = budget };
        await Assert.That(() => new RetryProbe(JobRecovery.Reconcile, budget).Flow).Throws<ArgumentException>();
        await Assert.That(() => new RetryProbe(JobRecovery.Reconcile, null, original).Flow).Throws<ArgumentException>();
        await Assert.That(() => new RetryProbe(JobRecovery.Idempotent, budget, original).Flow).Throws<ArgumentException>();
        await Assert.That(() => new RetryProbe(JobRecovery.Idempotent, new RetryPolicy(0, TimeSpan.Zero)).Flow)
            .Throws<ArgumentOutOfRangeException>();
        await Assert.That(new RetryProbe(JobRecovery.Idempotent, budget, policy).Flow[0].Policy).IsEqualTo(original);
        await Assert.That(policy.Retry).IsNull();
    }

    [Test]
    public async Task RetryFactoryChecksAttemptAndTimerBounds()
    {
        var maximumDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1L);
        await Assert.That(Retry.UpTo(1)).IsEqualTo(new RetryPolicy(1, TimeSpan.Zero));
        await Assert.That(Retry.UpTo(32, maximumDelay)).IsEqualTo(new RetryPolicy(32, maximumDelay));
        await Assert.That(() => Retry.UpTo(0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => Retry.UpTo(33)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => Retry.UpTo(3, TimeSpan.FromTicks(-1))).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => Retry.UpTo(3, maximumDelay + TimeSpan.FromTicks(1))).Throws<ArgumentOutOfRangeException>();

        var (graph, _, _, _) = CompileInline(RetrySource("retry: Retry.UpTo(delay: TimeSpan.FromMilliseconds(4294967294L), maxAttempts: 32)"));
        await Assert.That(graph.Transitions.Single().Nodes["send"].Retry).IsEqualTo(Retry.UpTo(32, maximumDelay));
    }

    [Test]
    [Arguments("retry: Retry.UpTo(0)", "Idempotent", "1 to 32", "0")]
    [Arguments("policy: new(Retry: new RetryPolicy(33, TimeSpan.Zero))", "Idempotent", "1 to 32", "new RetryPolicy(33, TimeSpan.Zero)")]
    [Arguments("retry: Retry.UpTo(33)", "Idempotent", "1 to 32", "33")]
    [Arguments("retry: Retry.UpTo(2, TimeSpan.FromTicks(-1))", "Idempotent", "delay", "FromTicks")]
    [Arguments("retry: Retry.UpTo(2, TimeSpan.FromTicks(42949672940001L))", "Idempotent", "delay", "FromTicks")]
    [Arguments("retry: Retry.UpTo(2)", "Reconcile", "JobRecovery.Idempotent", "2")]
    [Arguments("policy: new(Retry: Retry.UpTo(2))", "Reconcile", "JobRecovery.Idempotent", "2")]
    [Arguments("policy: new() { Retry = Retry.UpTo(3) }", "Reconcile", "JobRecovery.Idempotent", "3")]
    [Arguments("retry: new RetryPolicy(3, TimeSpan.Zero)", "Reconcile", "JobRecovery.Idempotent", "new RetryPolicy(3, TimeSpan.Zero)")]
    [Arguments("retry: Retry.UpTo(3), policy: new(Retry: new(1, TimeSpan.Zero))", "Idempotent", "either retry or policy.Retry", "UpTo")]
    public async Task RetryRejectsInvalidBudgetsBeforeEmittingWorkerArtifacts(string policy, string recovery, string message, string span)
    {
        var source = RetrySource(policy, recovery);
        var run = RunForRole("Worker", source);
        var error = run.Diagnostics.Single();
        await Assert.That(error.Id).IsEqualTo("BF002");
        await Assert.That(error.GetMessage()).Contains(message);
        await Assert.That(source.Substring(error.Location.SourceSpan.Start, error.Location.SourceSpan.Length)).IsEqualTo(span);
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task RetryFactoryMatchesExplicitPoliciesAndPreservesOtherVisitOptions()
    {
        var (explicitGraph, _, _, _) = CompileInline(RetrySource("policy: new(Retry: new(3, TimeSpan.FromSeconds(4)), Context: \"tracking\")"));
        var (direct, _, _, _) = CompileInline(RetrySource("retry: Retry.UpTo(3, TimeSpan.FromSeconds(4)), policy: new(Context: \"tracking\")"));
        var (nested, _, _, _) = CompileInline(RetrySource("policy: new(Retry: Retry.UpTo(3, TimeSpan.FromSeconds(4)), Context: \"tracking\")"));
        await Assert.That(direct.PortableJson).IsEqualTo(explicitGraph.PortableJson);
        await Assert.That(nested.PortableJson).IsEqualTo(explicitGraph.PortableJson);
        await Assert.That(direct.Transitions.Single().Nodes["send"].Context).IsEqualTo("tracking");

        var route = Fixture("WorkflowPoliciesRoutes.cs.txt") + "\n" + Fixture("WorkflowPoliciesBindings.cs.txt");
        var safe = route.Replace("Retry = new(", "Retry = Retry.UpTo(", StringComparison.Ordinal);
        foreach (var declaration in new[] { route, safe })
        {
            var unsafeRoute = declaration.Replace("JobRecovery.Idempotent", "JobRecovery.Reconcile", StringComparison.Ordinal);
            await Assert.That(Run(unsafeRoute).Diagnostics.Single().GetMessage()).Contains("JobRecovery.Idempotent");
        }

        var explicitRoute = safe.Replace("Retry = Retry.UpTo(", "Retry = new(", StringComparison.Ordinal);
        await Assert.That(PortableJson(RunForRole("Coordinator", safe))).IsEqualTo(PortableJson(RunForRole("Coordinator", explicitRoute)));
    }

    [Test]
    public async Task RetryValidatesTheCompensatingJobAndKeyedReducerIndependently()
    {
        var compensation = Fixture("CompensationDispatchRoutes.cs.txt");
        var safe = compensation.Replace("new RetryPolicy(", "Retry.UpTo(", StringComparison.Ordinal);
        foreach (var declaration in new[] { compensation, safe })
        {
            var unsafeRoute = declaration.Replace("JobRecovery.Idempotent", "JobRecovery.Reconcile", StringComparison.Ordinal);
            await Assert.That(Run(unsafeRoute).Diagnostics.Single(error => error.Id == "BF002").GetMessage()).Contains("JobRecovery.Idempotent");
        }

        var service = ServiceCompiler.CompileJson(PortableJson(RunForRole("Coordinator", safe))).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var dispatch = service.Transitions.Single().Nodes["reserve-step"];
        await Assert.That(dispatch.Retry).IsNull();
        await Assert.That(((dispatch.Compensation ?? throw new InvalidOperationException("Expected non-null value.")).Dispatch ?? throw new InvalidOperationException("Expected non-null value.")).Retry).IsEqualTo(Retry.UpTo(2, TimeSpan.FromSeconds(5)));

        var reduced = OutcomeService(true).Replace("reduce: Reduce", "reduce: Reduce, key: \"parcel\", retry: Retry.UpTo(2)", StringComparison.Ordinal);
        await Assert.That(Run(reduced).Diagnostics.Single().GetMessage()).Contains("JobRecovery.Idempotent");
        var (graph, _, _, key) = CompileInline(reduced.Replace("Pool = Pool,", "Pool = Pool, Recovery = JobRecovery.Idempotent,", StringComparison.Ordinal));
        await Assert.That(key).IsEqualTo("parcel");
        await Assert.That(graph.Transitions.Single().Nodes[key].Retry).IsEqualTo(Retry.UpTo(2));
    }

    [Test]
    [Arguments(1, 0, 1)]
    [Arguments(3, 0, 3)]
    [Arguments(3, 2, 2)]
    [Arguments(3, 3, 3)]
    public async Task RetryBudgetCountsFirstCallAndMemoizesOneEffect(int attempts, int succeedOn, int expectedCalls)
    {
        var source = RetrySource($"retry: Retry.UpTo({attempts})", attempts == 1 ? "Reconcile" : "Idempotent");
        var (graph, adapter, _, _) = CompileInline(source);
        var job = new TypedJob<int, int>(new VersionedKey("send", 1), new("number"), new("number"));
        var metadata = (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int));
        var calls = new List<JobAttemptContext>();
        var effects = 0;
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "send", async (context, value, token) =>
        {
            calls.Add(context);
            var receipt = await context.RunAsync("charge", metadata, _ =>
            {
                effects++;
                return ValueTask.FromResult(value);
            }, cancellationToken: token);
            return calls.Count == succeedOn ? receipt : throw new InvalidOperationException("Transient failure");
        }).Build();

        await using var dispatcher = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["main"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } });
        var runner = new LocalWorkflowRunner(graph, adapter, dispatcher, new LocalWorkflowJobs().Bind(job, metadata, metadata));
        var result = await runner.RunAsync(new VersionedKey("ship", 1),
            new LocalWorkflowScope { Tenant = "tenant", Scope = "parcel" }, 7, metadata);
        await Assert.That(result.Outcome).IsEqualTo(succeedOn == 0 ? EdgeKind.Failure : EdgeKind.Success);
        await Assert.That(result.State).IsEqualTo(succeedOn == 0 ? -1 : 14);
        await Assert.That(calls.Count).IsEqualTo(expectedCalls);
        await Assert.That(calls.Select(call => call.AttemptId).Distinct().Count()).IsEqualTo(expectedCalls);
        await Assert.That(calls.Select(call => call.EffectId).Distinct().Count()).IsEqualTo(1);
        await Assert.That(effects).IsEqualTo(1);
    }

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task WorkflowPoliciesAndOrderedJoinsMatchThePortableGraph(string role)
    {
        var services = await VerifyServiceInputs(role, "WorkflowPolicies", "workflow-policies", "\n" + Fixture("WorkflowPoliciesBindings.cs.txt"));
        foreach (var service in services)
        {
            await Assert.That(service.Digest).IsEqualTo("29651bbe26544766a0a435672810c0cae8e9fefb66f893e16156e95c9f80fe9e");
            var flow = service.Transitions.Single();
            var fork = flow.FindFork("fork") ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(string.Join(",", fork.Arms.Select(arm => arm.Label))).IsEqualTo("right,left");
            await Assert.That(string.Join(",", flow.Nodes["join"].JoinSources)).IsEqualTo("right,left");
            await Assert.That((flow.Nodes["join"].Function ?? throw new InvalidOperationException("Expected non-null value.")).Id).IsEqualTo("count.merge");
            await Assert.That(flow.SelectBranch("decision", _ => true).Label).IsEqualTo("nonnegative");
            await Assert.That(flow.SelectBranch("decision", b => b.Id == "count.positive").Label).IsEqualTo("positive");
            await Assert.That(flow.SelectBranch("decision", _ => false).Target).IsEqualTo("reconcile");
            var dispatch = flow.Nodes["dispatch"];
            await Assert.That(dispatch.Retry).IsEqualTo(new RetryPolicy(3, TimeSpan.FromSeconds(4)));
            await Assert.That(dispatch.Timeout).IsEqualTo(TimeSpan.FromMinutes(2));
            await Assert.That(dispatch.Context).IsEqualTo("count.context");
            await Assert.That(dispatch.Diagnostic).IsEqualTo("count.diagnostic");
            await Assert.That((dispatch.Dispatch ?? throw new InvalidOperationException("Expected non-null value.")).Operation).IsNull();
            foreach (var (kind, binding, target) in Outcomes)
            {
                var edge = flow.FindEdge("dispatch", kind) ?? throw new InvalidOperationException("Expected non-null value.");
                await Assert.That(TestValue.Required(edge.Function).Id).IsEqualTo(binding);
                await Assert.That(edge.Target).IsEqualTo(target);
            }

            await Assert.That((flow.FindEdge("reconcile", EdgeKind.Rejected) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsNull();
            await Assert.That((flow.FindEdge("final-step", EdgeKind.Next) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsNull();
        }
    }

    private static readonly (EdgeKind Kind, string Binding, string? Target)[] Outcomes =
    [
        (EdgeKind.Success, "count.add", "decision"),
        (EdgeKind.Failure, "count.failure", "terminal"),
        (EdgeKind.Cancelled, "count.cancel", null),
        (EdgeKind.Superseded, "count.supersede", "dispatch"),
        (EdgeKind.ReviewRequired, "count.review", "reconcile"),
    ];
}
