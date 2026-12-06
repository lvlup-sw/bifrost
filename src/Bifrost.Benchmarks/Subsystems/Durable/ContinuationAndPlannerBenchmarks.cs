// =============================================================================
// <copyright file="ContinuationAndPlannerBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using BenchmarkDotNet.Attributes;

using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Benchmarks.Subsystems.Durable;

/// <summary>
/// Benchmarks <see cref="WorkflowActivation"/> binding, <see cref="ContinuationPlanner"/> construction,
/// dispatch request UTF-8 projection, and continuation transition selection.
/// </summary>
[MemoryDiagnoser]
public class ContinuationAndPlannerBenchmarks
{
    private static readonly DateTimeOffset CapturedAt = new(2030, 1, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset OutcomeAt = CapturedAt.AddSeconds(5);
    private static readonly VersionedKey ActiveWorkflow = new("order-pipeline", 1);
    private static readonly Guid FixedCursorId = Guid.Parse("20000000-0000-0000-0000-000000000002");
    private static readonly Guid FixedWorkId = Guid.Parse("30000000-0000-0000-0000-000000000003");
    private static readonly Func<Guid> DeterministicId = NextDeterministicId;
    private static long nextCounter;

    private WorkflowActivation activation = null!;
    private WorkflowTransitionTable transitions = null!;
    private ContinuationPlanner planner = null!;
    private WorkflowRunIdentity run = null!;
    private string[] emptyFactsCopies = null!;
    private string[] uniqueColdFactsCopies = null!;
    private int inputCursor;
    private JsonElement smallState;
    private JsonElement mediumState;
    private OutcomeNotification notification = null!;
    private ContinuationObservation observation = null!;

    /// <summary>
    /// Compiles an 8-job, 3-workflow coordinator manifest and prepares deterministic inputs.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        var compiled = CompileMultiWorkflowService();
        var runtimeBindings = new BenchmarkBindings(compiled.Coordinator);
        using var settingsDoc = JsonDocument.Parse("""{"admissionSeconds":45,"region":"us-west-2","tier":"enterprise"}""");
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            runtimeBindings.ArtifactDigest,
            runtimeBindings.Bindings,
            runtimeBindings.Readers,
            compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(
                job.Key,
                job.Handler.Id,
                Digest("worker"),
                Digest($"handler:{job.Key.Name}"),
                Digest($"input:{job.Key.Name}"),
                Digest($"output:{job.Key.Name}"))),
            settingsDoc.RootElement);

        this.activation = new WorkflowActivation(manifest, compiled.Coordinator, runtimeBindings);
        this.transitions = this.activation.FindWorkflow(ActiveWorkflow)!;
        const string templateFacts =
            """{"customerId":"cust-98412","priority":"high","correlationId":"corr-7f9a2b4c8d1e","channel":"api-v2","idempotencyWindowSeconds":300}""";
        this.emptyFactsCopies = Enumerable.Range(0, 1024).Select(_ => new string(['{', '}'])).ToArray();
        this.uniqueColdFactsCopies = Enumerable.Range(0, 4096)
            .Select(i => $$"""{"customerId":"cust-{{i:D5}}","priority":"high","correlationId":"corr-{{i:X8}}","channel":"api-v2","idempotencyWindowSeconds":300}""")
            .ToArray();

        var setupInputs = new WorkflowActivationInputs(CapturedAt, templateFacts);
        this.planner = new ContinuationPlanner(
            this.transitions,
            this.activation.Coordinator,
            this.activation.Bind(setupInputs, OutcomeAt),
            this.activation.Manifest,
            DeterministicId);
        this.run = new WorkflowRunIdentity("tenant-bench", "order-scope-001", 1, ActiveWorkflow, manifest.GraphDigest)
        {
            ActivationId = manifest.Identity,
        };

        this.smallState = ParseCloned(BuildPayloadJson(targetBytes: 96));
        this.mediumState = ParseCloned(BuildPayloadJson(targetBytes: 1850));

        var initialIntent = this.planner.Prepare(this.run, "dispatch-0", FixedCursorId, this.smallState);
        this.notification = new OutcomeNotification(initialIntent.Address, FixedWorkId, 3);
        var resultElement = ParseCloned("""{"step":"dispatch-0","status":"applied","itemsProcessed":42,"receipt":"rcpt-0001"}""");
        var committed = new CommittedDispatchOutcome(
            this.notification,
            EdgeKind.Success,
            initialIntent.ResultSchema,
            resultElement);
        this.observation = new ContinuationObservation(
            1,
            1,
            new DispatchVisit(initialIntent, DispatchPhase.AwaitingOutcome, FixedWorkId),
            this.smallState,
            3,
            committed);
    }

    /// <summary>
    /// Measures coordinator execution setup across an 8-job, 3-workflow manifest with freshly deserialized populated facts.
    /// </summary>
    /// <returns>The constructed continuation planner.</returns>
    [Benchmark]
    public ContinuationPlanner GetExecution_PopulatedFacts_8Jobs3Workflows()
    {
        int index = Interlocked.Increment(ref this.inputCursor) & 4095;
        var freshInputs = new WorkflowActivationInputs(CapturedAt, this.uniqueColdFactsCopies[index]);
        var table = this.activation.FindWorkflow(ActiveWorkflow)!;
        var bound = this.activation.Bind(freshInputs, OutcomeAt);
        return new ContinuationPlanner(table, this.activation.Coordinator, bound, this.activation.Manifest, DeterministicId);
    }

    /// <summary>
    /// Measures coordinator execution setup across an 8-job, 3-workflow manifest with freshly deserialized default empty facts.
    /// </summary>
    /// <returns>The constructed continuation planner.</returns>
    [Benchmark]
    public ContinuationPlanner GetExecution_EmptyFacts_8Jobs3Workflows()
    {
        int index = Interlocked.Increment(ref this.inputCursor) & 1023;
        var freshInputs = new WorkflowActivationInputs(CapturedAt, this.emptyFactsCopies[index]);
        var table = this.activation.FindWorkflow(ActiveWorkflow)!;
        var bound = this.activation.Bind(freshInputs, OutcomeAt);
        return new ContinuationPlanner(table, this.activation.Coordinator, bound, this.activation.Manifest, DeterministicId);
    }

    /// <summary>
    /// Measures <see cref="WorkflowActivation.Bind"/> when freshly deserialized facts JSON is empty.
    /// </summary>
    /// <returns>The bound continuation bindings.</returns>
    [Benchmark]
    public IContinuationBindings Bind_EmptyFacts()
    {
        int index = Interlocked.Increment(ref this.inputCursor) & 1023;
        return this.activation.Bind(new WorkflowActivationInputs(CapturedAt, this.emptyFactsCopies[index]), OutcomeAt);
    }

    /// <summary>
    /// Measures <see cref="WorkflowActivation.Bind"/> across 4,096 distinct freshly deserialized facts payloads.
    /// </summary>
    /// <returns>The bound continuation bindings.</returns>
    [Benchmark]
    public IContinuationBindings Bind_PopulatedFacts_FreshCold()
    {
        int index = Interlocked.Increment(ref this.inputCursor) & 4095;
        return this.activation.Bind(new WorkflowActivationInputs(CapturedAt, this.uniqueColdFactsCopies[index]), OutcomeAt);
    }

    /// <summary>
    /// Measures <see cref="ContinuationPlanner.Prepare"/> for a ~128-byte UTF-8 request payload.
    /// </summary>
    /// <returns>The prepared dispatch intent.</returns>
    [Benchmark]
    public DispatchIntent Prepare_Small128B() =>
        this.planner.Prepare(this.run, "dispatch-0", FixedCursorId, this.smallState);

    /// <summary>
    /// Measures <see cref="ContinuationPlanner.Prepare"/> for a ~2 KB UTF-8 request payload.
    /// </summary>
    /// <returns>The prepared dispatch intent.</returns>
    [Benchmark]
    public DispatchIntent Prepare_Medium2KB() =>
        this.planner.Prepare(this.run, "dispatch-0", FixedCursorId, this.mediumState);

    /// <summary>
    /// Measures <see cref="ContinuationPlanner.Plan"/> transition selection and successor intent projection.
    /// </summary>
    /// <returns>The selected continuation decision.</returns>
    [Benchmark]
    public ContinuationDecision Plan_TransitionAndSuccessor() =>
        this.planner.Plan(this.notification, this.observation);

    private static Guid NextDeterministicId()
    {
        long next = Interlocked.Increment(ref nextCounter);
        Span<byte> bytes = stackalloc byte[16];
        BitConverter.TryWriteBytes(bytes, next);
        bytes[15] = 1;
        return new Guid(bytes);
    }

    private static CompiledService CompileMultiWorkflowService()
    {
        const string stateSchema = "bench.state.v1";
        const string inputSchema = "bench.input.v1";
        const string resultSchema = "bench.result.v1";
        var pool = new PoolDefinition("workers", PoolOrdering.TenantRotation, 64, 4, 1, 64);

        var jobs = Enumerable.Range(0, 8)
            .Select(index => new JobDefinition(
                new VersionedKey($"job-{index}", 1),
                pool.Key,
                inputSchema,
                resultSchema,
                JobRecovery.Reconcile,
                null,
                null,
                new BindingReference($"bench.handler.{index}", [inputSchema], resultSchema)))
            .ToImmutableArray();

        var reqBinding = new BindingReference("bench.request", [stateSchema], inputSchema);
        var opBinding = new BindingReference("bench.operation", [stateSchema], PlatformSchemas.OperationKey);
        var dlBinding = new BindingReference("bench.deadline", [stateSchema], PlatformSchemas.Instant);
        var redBinding = new BindingReference("bench.reduce", [stateSchema, resultSchema], stateSchema);
        var failBinding = new BindingReference("bench.fail", [stateSchema, PlatformSchemas.Failure], stateSchema);

        string[] workflowNames = ["audit-pipeline", "settlement-pipeline", ActiveWorkflow.Name, "aux-pipeline"];
        var workflows = ImmutableArray.CreateBuilder<WorkflowDefinition>(workflowNames.Length);
        for (int wfIndex = 0; wfIndex < workflowNames.Length; wfIndex++)
        {
            int startJob = wfIndex * 2;
            var nodes = ImmutableArray.Create(
                new NodeDefinition(
                    "dispatch-0",
                    NodeKind.Dispatch,
                    [
                        new EdgeDefinition(EdgeKind.Success, "success", "dispatch-1", redBinding),
                        new EdgeDefinition(EdgeKind.Failure, "failure", null, failBinding),
                        new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                        new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                        new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
                    ],
                    Dispatch: new DispatchDefinition(jobs[startJob].Key, reqBinding, opBinding, dlBinding)),
                new NodeDefinition(
                    "dispatch-1",
                    NodeKind.Dispatch,
                    [
                        new EdgeDefinition(EdgeKind.Success, "success", null, redBinding),
                        new EdgeDefinition(EdgeKind.Failure, "failure"),
                        new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                        new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                        new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
                    ],
                    Dispatch: new DispatchDefinition(jobs[startJob + 1].Key, reqBinding, null, dlBinding)));
            workflows.Add(new WorkflowDefinition(new VersionedKey(workflowNames[wfIndex], 1), stateSchema, "dispatch-0", nodes));
        }

        var service = new ServiceDefinition("continuation-bench-service", 1, [pool], jobs, workflows.ToImmutable(), [], [], [], []);
        var compiled = ServiceCompiler.Compile(service);
        return compiled.Service ?? throw new InvalidOperationException(string.Join("; ", compiled.Diagnostics));
    }

    private static JsonElement ParseCloned(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }

    private static string BuildPayloadJson(int targetBytes)
    {
        string padding = new('x', Math.Max(16, targetBytes - 64));
        return JsonSerializer.Serialize(new
        {
            orderId = "ord-2030-99182",
            revision = 4,
            payload = padding,
        });
    }

    private static string Digest(string value) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private sealed class BenchmarkBindings : IActivatedContinuationBindings
    {
        private static readonly JsonElement PreserializedDeadline = JsonSerializer.SerializeToElement(CapturedAt.AddMinutes(5));
        private static readonly JsonElement PreserializedOperation = JsonSerializer.SerializeToElement("bench-op-0001");

        public BenchmarkBindings(CoordinatorManifest coordinator)
        {
            var requirements = RoleArtifacts.Requirements(coordinator);
            this.ArtifactDigest = Digest("coordinator-bench");
            this.Bindings = requirements.Bindings
                .Select(b => new ActivationComponent(b.Id, Digest(b.Id)))
                .ToImmutableArray();
            this.Readers = requirements.SchemaIds
                .Select(s => new ActivationComponent(s, Digest(s)))
                .ToImmutableArray();
        }

        public string ArtifactDigest { get; }

        public ImmutableArray<ActivationComponent> Bindings { get; }

        public ImmutableArray<ActivationComponent> Readers { get; }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "bench.request" => arguments[0],
                "bench.operation" => PreserializedOperation,
                "bench.deadline" => PreserializedDeadline,
                "bench.reduce" => arguments[0],
                "bench.fail" => arguments[0],
                _ => throw new InvalidOperationException($"Unexpected binding: {binding.Id}"),
            };
    }
}
