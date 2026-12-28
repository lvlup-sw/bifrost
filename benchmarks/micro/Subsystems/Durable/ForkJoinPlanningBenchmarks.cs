// =============================================================================
// <copyright file="ForkJoinPlanningBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using BenchmarkDotNet.Attributes;

using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Benchmarks.Subsystems.Durable;

/// <summary>
/// Benchmarks structured fork plan resolution, multi-arm fan-out cursor and intent preparation,
/// and <c>InvokeJoinMerge</c> fan-in JSON merge serialization across 2, 8, and 16 arms.
/// </summary>
[MemoryDiagnoser]
public class ForkJoinPlanningBenchmarks
{
    private static readonly DateTimeOffset CapturedAt = new(2030, 1, 15, 12, 0, 0, TimeSpan.Zero);

    private WorkflowTransitionTable forkTable8 = null!;
    private ContinuationPlanner dispatchForkPlanner8 = null!;
    private WorkflowRunIdentity dispatchForkRun8 = null!;
    private string[] dispatchArmNodes8 = null!;
    private Guid[] dispatchArmCursors8 = null!;
    private JsonElement seedState;

    private Func<JsonElement> enterImmediateFork2 = null!;
    private Func<JsonElement> enterImmediateFork8 = null!;
    private Func<JsonElement> enterImmediateFork16 = null!;
    private Func<JsonElement> resolveAfterJoin8 = null!;
    private Func<JsonElement> resolveAfterJoin16 = null!;

    /// <summary>
    /// Compiles 2-arm, 8-arm, and 16-arm fork/join workflows and binds coordinator delegates.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        using var seedDoc = JsonDocument.Parse("""{"batchId":"batch-7721","items":16,"region":"us-east-1","total":1024}""");
        this.seedState = seedDoc.RootElement.Clone();

        this.enterImmediateFork2 = BuildImmediateForkInvoker(armCount: 2, this.seedState, out _, out _);
        this.enterImmediateFork8 = BuildImmediateForkInvoker(armCount: 8, this.seedState, out var table8, out var join8);
        this.enterImmediateFork16 = BuildImmediateForkInvoker(armCount: 16, this.seedState, out _, out var join16);

        this.forkTable8 = table8;
        this.resolveAfterJoin8 = join8;
        this.resolveAfterJoin16 = join16;

        this.SetupSuspendedEightArmFork();
    }

    /// <summary>
    /// Measures raw <see cref="WorkflowTransitionTable.FindFork"/> traversal on an 8-arm graph.
    /// </summary>
    /// <returns>The resolved fork plan.</returns>
    [Benchmark]
    public WorkflowForkPlan? FindFork_Raw8Arms() =>
        this.forkTable8.FindFork("split");

    /// <summary>
    /// Measures coordinator fork plan lookup, arm cursor resolution, and join merge across 2 arms.
    /// </summary>
    /// <returns>The merged state after the immediate fork and join.</returns>
    [Benchmark]
    public JsonElement CoordinatorForkAndJoin_2Arms() =>
        this.enterImmediateFork2();

    /// <summary>
    /// Measures coordinator fork plan lookup, arm cursor resolution, and join merge across 8 arms.
    /// </summary>
    /// <returns>The merged state after the immediate fork and join.</returns>
    [Benchmark]
    public JsonElement CoordinatorForkAndJoin_8Arms() =>
        this.enterImmediateFork8();

    /// <summary>
    /// Measures coordinator fork plan lookup, arm cursor resolution, and join merge across 16 arms.
    /// </summary>
    /// <returns>The merged state after the immediate fork and join.</returns>
    [Benchmark]
    public JsonElement CoordinatorForkAndJoin_16Arms() =>
        this.enterImmediateFork16();

    /// <summary>
    /// Measures <c>DurableCoordinator.InvokeJoinMerge</c> fan-in JSON merge serialization across 8 arms.
    /// </summary>
    /// <returns>The post-join state.</returns>
    [Benchmark]
    public JsonElement ResolveAfterJoin_8Arms() =>
        this.resolveAfterJoin8();

    /// <summary>
    /// Measures <c>DurableCoordinator.InvokeJoinMerge</c> fan-in JSON merge serialization across 16 arms.
    /// </summary>
    /// <returns>The post-join state.</returns>
    [Benchmark]
    public JsonElement ResolveAfterJoin_16Arms() =>
        this.resolveAfterJoin16();

    /// <summary>
    /// Measures 8-arm dispatch intent preparation during fork fan-out.
    /// </summary>
    /// <returns>The last prepared dispatch intent.</returns>
    [Benchmark]
    public DispatchIntent FanOutPrepare_8DispatchArms()
    {
        DispatchIntent last = null!;
        for (int i = 0; i < this.dispatchArmNodes8.Length; i++)
        {
            last = this.dispatchForkPlanner8.Prepare(
                this.dispatchForkRun8,
                this.dispatchArmNodes8[i],
                this.dispatchArmCursors8[i],
                this.seedState);
        }

        return last;
    }

    internal static Assembly LoadDurableAssembly() => typeof(DurableCoordinator).Assembly;

    private static Func<JsonElement> BuildImmediateForkInvoker(
        int armCount,
        JsonElement seed,
        out WorkflowTransitionTable table,
        out Func<JsonElement> resolveJoinInvoker)
    {
        var compiled = CompileImmediateForkService(armCount);
        var bindings = new ForkBenchmarkBindings(compiled.Coordinator);
        using var settingsDoc = JsonDocument.Parse("""{"mode":"fork-bench"}""");
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [],
            settingsDoc.RootElement);
        var activation = new WorkflowActivation(manifest, compiled.Coordinator, bindings);
        var catalog = new WorkflowActivationCatalog(activation);
        var wfKey = new VersionedKey("fork-flow", 1);
        var run = new WorkflowRunIdentity("tenant-bench", $"fork-scope-{armCount}", 1, wfKey, manifest.GraphDigest)
        {
            ActivationId = manifest.Identity,
        };
        var inputs = new WorkflowActivationInputs(CapturedAt, "{}");

        var plan = DurableActivationExecutionCache.ResolveCurrent(catalog, activation, run, inputs, CapturedAt, null);
        var execution = new DurableCoordinator.CoordinatorExecution(
            plan.Table, plan.Planner, plan.Bindings, plan.Activation, plan.Inputs, plan.IngressActor);
        table = execution.Table;

        var fork = FindFork(table);
        var fixtures = ImmutableArray.CreateBuilder<KernelForkArmOutcome>(armCount);
        for (int i = 0; i < armCount; i++)
        {
            using var armDoc = JsonDocument.Parse($$"""{"armIndex":{{i}},"delta":{{(i + 1) * 10}},"status":"ready"}""");
            fixtures.Add(new KernelForkArmOutcome(fork.Arms[i].Label, armDoc.RootElement.Clone(), "succeeded"));
        }

        var arms = fixtures.MoveToImmutable();
        resolveJoinInvoker = () => ResolveJoin(execution, fork, seed, arms);
        return () => EnterImmediateFork(execution, seed);
    }

    private static WorkflowForkPlan FindFork(WorkflowTransitionTable table) =>
        DurableCoordinator.FindCachedFork(table, "split")
            ?? throw new InvalidOperationException("The benchmark fork must have a compiled join.");

    private static JsonElement EnterImmediateFork(DurableCoordinator.CoordinatorExecution execution, JsonElement seed)
    {
        var fork = FindFork(execution.Table);
        var arms = ImmutableArray.CreateBuilder<KernelForkArmOutcome>(fork.Arms.Length);
        foreach (var arm in fork.Arms)
        {
            var cursor = DurableCoordinator.ResolveKernelCursorStatic(execution, arm.Entry, seed, ImmutableDictionary<string, int>.Empty);
            if (cursor.Node != fork.Join && cursor.Node is not null)
            {
                throw new InvalidOperationException("An immediate fork arm suspended before the join.");
            }

            arms.Add(new KernelForkArmOutcome(arm.Label, cursor.State, "succeeded"));
        }

        return ResolveJoin(execution, fork, seed, arms.MoveToImmutable());
    }

    private static JsonElement ResolveJoin(
        DurableCoordinator.CoordinatorExecution execution,
        WorkflowForkPlan fork,
        JsonElement seed,
        ImmutableArray<KernelForkArmOutcome> arms)
    {
        var merge = execution.Table.Nodes[fork.Join].Function
            ?? throw new InvalidOperationException("The benchmark join must have a merge binding.");
        var merged = DurableCoordinator.InvokeJoinMerge(execution.Bindings, merge, seed, arms);
        var next = execution.Table.FindEdge(fork.Join, EdgeKind.Next)?.Target;
        return DurableCoordinator.ResolveKernelCursorStatic(
            execution, next, merged, ImmutableDictionary<string, int>.Empty, stateAlreadyCloned: true).State;
    }

    private static CompiledService CompileImmediateForkService(int armCount)
    {
        const string stateSchema = "fork.state.v1";
        string[] arms = Enumerable.Range(0, armCount).Select(i => $"arm-{i:D2}").ToArray();
        var nodes = ImmutableArray.CreateBuilder<NodeDefinition>(armCount + 3);
        nodes.Add(new NodeDefinition(
            "split",
            NodeKind.Fork,
            [.. arms.Select(arm => new EdgeDefinition(EdgeKind.Next, arm, arm))]));
        foreach (string arm in arms)
        {
            nodes.Add(new NodeDefinition(
                arm,
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "next", "join")],
                Function: new BindingReference($"fork.step.{arm}", [stateSchema], stateSchema)));
        }

        nodes.Add(new NodeDefinition(
            "join",
            NodeKind.Join,
            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
            Function: new BindingReference("fork.merge", [stateSchema, PlatformSchemas.JoinArms], stateSchema),
            JoinSources: [.. arms]));
        nodes.Add(new NodeDefinition("done", NodeKind.End, []));

        var workflow = new WorkflowDefinition(new VersionedKey("fork-flow", 1), stateSchema, "split", nodes.ToImmutable());
        var service = new ServiceDefinition($"fork-bench-{armCount}", 1, [], [], [workflow], [], [], [], []);
        var result = ServiceCompiler.Compile(service);
        return result.Service ?? throw new InvalidOperationException(string.Join("; ", result.Diagnostics));
    }

    private static string Digest(string value) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private void SetupSuspendedEightArmFork()
    {
        const string stateSchema = "fork.state.v1";
        var pool = new PoolDefinition("workers", PoolOrdering.TenantRotation, 64, 8, 1, 64);
        var job = new JobDefinition(
            new VersionedKey("arm-job", 1),
            pool.Key,
            stateSchema,
            stateSchema,
            JobRecovery.Reconcile,
            null,
            null,
            new BindingReference("fork.handler", [stateSchema], stateSchema));
        this.dispatchArmNodes8 = Enumerable.Range(0, 8).Select(i => $"arm-dispatch-{i:D2}").ToArray();
        this.dispatchArmCursors8 = Enumerable.Range(1, 8)
            .Select(i => new Guid(i, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1))
            .ToArray();

        var reqBinding = new BindingReference("fork.request", [stateSchema], stateSchema);
        var dlBinding = new BindingReference("fork.deadline", [stateSchema], PlatformSchemas.Instant);
        var redBinding = new BindingReference("fork.reduce", [stateSchema, stateSchema], stateSchema);
        var nodes = ImmutableArray.CreateBuilder<NodeDefinition>(10);
        nodes.Add(new NodeDefinition(
            "split",
            NodeKind.Fork,
            [.. this.dispatchArmNodes8.Select(arm => new EdgeDefinition(EdgeKind.Next, arm, arm))]));
        foreach (string node in this.dispatchArmNodes8)
        {
            nodes.Add(new NodeDefinition(
                node,
                NodeKind.Dispatch,
                [
                    new EdgeDefinition(EdgeKind.Success, "success", "join", redBinding),
                    new EdgeDefinition(EdgeKind.Failure, "failure"),
                    new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                    new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                    new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
                ],
                Dispatch: new DispatchDefinition(job.Key, reqBinding, null, dlBinding)));
        }

        nodes.Add(new NodeDefinition(
            "join",
            NodeKind.Join,
            [new EdgeDefinition(EdgeKind.Next, "next", null)],
            Function: new BindingReference("fork.merge", [stateSchema, PlatformSchemas.JoinArms], stateSchema),
            JoinSources: [.. this.dispatchArmNodes8]));

        var workflow = new WorkflowDefinition(new VersionedKey("fork-dispatch", 1), stateSchema, "split", nodes.ToImmutable());
        var service = new ServiceDefinition("fork-dispatch-bench", 1, [pool], [job], [workflow], [], [], [], []);
        var compilation = ServiceCompiler.Compile(service);
        var compiled = compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics));
        var bindings = new ForkBenchmarkBindings(compiled.Coordinator);
        using var settingsDoc = JsonDocument.Parse("""{"mode":"dispatch"}""");
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            compiled.Worker.Jobs.Select(j => new ActivatedJobExecutable(
                j.Key,
                j.Handler.Id,
                Digest("worker"),
                Digest("handler"),
                Digest("in"),
                Digest("out"))),
            settingsDoc.RootElement);
        var activation = new WorkflowActivation(manifest, compiled.Coordinator, bindings);
        var wfKey = new VersionedKey("fork-dispatch", 1);
        var table = activation.FindWorkflow(wfKey)!;
        this.dispatchForkRun8 = new WorkflowRunIdentity("tenant-bench", "fork-dispatch-scope", 1, wfKey, manifest.GraphDigest)
        {
            ActivationId = manifest.Identity,
        };
        this.dispatchForkPlanner8 = new ContinuationPlanner(
            table,
            activation.Coordinator,
            activation.Bind(new WorkflowActivationInputs(CapturedAt, "{}")),
            activation.Manifest,
            Guid.NewGuid);
    }

    private sealed class ForkBenchmarkBindings : IActivatedContinuationBindings
    {
        private static readonly JsonElement PreserializedDeadline = JsonSerializer.SerializeToElement(CapturedAt.AddMinutes(5));

        public ForkBenchmarkBindings(CoordinatorManifest coordinator)
        {
            var requirements = RoleArtifacts.Requirements(coordinator);
            this.ArtifactDigest = Digest("fork-coordinator");
            this.Bindings = requirements.Bindings.Select(b => new ActivationComponent(b.Id, Digest(b.Id))).ToImmutableArray();
            this.Readers = requirements.SchemaIds.Select(s => new ActivationComponent(s, Digest(s))).ToImmutableArray();
        }

        public string ArtifactDigest { get; }

        public ImmutableArray<ActivationComponent> Bindings { get; }

        public ImmutableArray<ActivationComponent> Readers { get; }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "fork.deadline" => PreserializedDeadline,
                _ => arguments[0],
            };
    }
}
