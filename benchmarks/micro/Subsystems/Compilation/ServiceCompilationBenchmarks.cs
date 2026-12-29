// =============================================================================
// <copyright file="ServiceCompilationBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;

using BenchmarkDotNet.Attributes;

using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Benchmarks.Subsystems.Compilation;

/// <summary>
/// Measures service graph normalization, validation, role artifact emission, and runtime transition lookup.
/// </summary>
[MemoryDiagnoser]
public class ServiceCompilationBenchmarks
{
    private ServiceDefinition _graph = null!;
    private IReadOnlyDictionary<VersionedKey, ServiceDefinition>? _modules;
    private string _portableJson = null!;
    private CompiledService _compiledService = null!;
    private WorkflowTransitionTable _transitionTable = null!;
    private Func<BindingReference, bool> _evaluateGuard = null!;

    /// <summary>
    /// Gets or sets the service graph scale under test.
    /// </summary>
    [Params("Small", "Medium", "Large")]
    public string Scale { get; set; } = "Small";

    /// <summary>
    /// Builds the target service graph, portable JSON representation, and compiled artifacts.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        (_graph, _modules) = CreateServiceGraph(Scale);
        var compilation = ServiceCompiler.Compile(_graph, _modules);
        if (!compilation.IsSuccess || compilation.Service is null)
        {
            var summary = string.Join("; ", compilation.Diagnostics.Select(item => $"{item.Code}@{item.Path}:{item.Message}"));
            throw new InvalidOperationException($"Benchmark fixture '{Scale}' failed compilation: {summary}");
        }

        _compiledService = compilation.Service;
        _portableJson = _compiledService.PortableJson;
        _transitionTable = _compiledService.Transitions[0];
        _evaluateGuard = static binding => binding.Id.Length > 0;
    }

    /// <summary>
    /// Compiles and validates an in-memory <see cref="ServiceDefinition"/> graph and its module imports.
    /// </summary>
    /// <returns>The compilation result.</returns>
    [Benchmark(Baseline = true)]
    public ServiceCompilation CompileServiceDefinition() =>
        ServiceCompiler.Compile(_graph, _modules);

    /// <summary>
    /// Compiles a portable JSON service declaration through the runtime <c>Lazy&lt;CompiledService&gt;</c> startup path.
    /// </summary>
    /// <returns>The compilation result.</returns>
    [Benchmark]
    public ServiceCompilation CompilePortableJson() =>
        ServiceCompiler.CompileJson(_portableJson, _modules);

    /// <summary>
    /// Builds coordinator deployment requirements, compiles the coordinator job catalog, and serializes both artifacts.
    /// </summary>
    /// <returns>Combined serialized character count across both role artifacts.</returns>
    [Benchmark]
    public int BuildRoleRequirementsAndJobCatalog()
    {
        var requirements = RoleArtifacts.Requirements(_compiledService.Coordinator);
        var catalog = _compiledService.JobsFor(ServiceRole.Coordinator);
        var requirementsJson = RoleArtifacts.Write(requirements);
        var catalogJson = RoleArtifacts.Write(catalog);
        return requirementsJson.Length + catalogJson.Length;
    }

    /// <summary>
    /// Resolves dispatch disposition, conditional branch, and bounded loop transitions from the compiled transition table.
    /// </summary>
    /// <returns>Combined target length across the three runtime lookups.</returns>
    [Benchmark]
    public int TransitionTableLookup()
    {
        var dispatch = _transitionTable.FindEdge("dispatch-0", EdgeKind.Success);
        var branch = _transitionTable.SelectBranch("branch-0", _evaluateGuard);
        var loop = _transitionTable.SelectLoop("loop-0", 1, _evaluateGuard);
        return (dispatch?.Target?.Length ?? 0) + (branch.Target?.Length ?? 0) + (loop.Target?.Length ?? 0);
    }

    internal static (ServiceDefinition Graph, IReadOnlyDictionary<VersionedKey, ServiceDefinition>? Modules) CreateServiceGraph(string scale)
    {
        var (poolCount, jobCount, scheduleCount, workflowCount, stageCount, moduleCount) = scale switch
        {
            "Small" => (1, 2, 1, 1, 1, 0),
            "Medium" => (2, 10, 3, 4, 3, 1),
            "Large" => (6, 25, 8, 10, 4, 2),
            _ => throw new ArgumentOutOfRangeException(nameof(scale), scale, "Unsupported benchmark scale."),
        };

        Dictionary<VersionedKey, ServiceDefinition>? modules = null;
        var imports = ImmutableArray.CreateBuilder<ModuleReference>(moduleCount);
        if (moduleCount > 0)
        {
            modules = new Dictionary<VersionedKey, ServiceDefinition>(moduleCount);
            for (var m = 0; m < moduleCount; m++)
            {
                var moduleServiceKey = FormattableString.Invariant($"shared-module-{m}");
                var moduleGraph = BuildCoreService(moduleServiceKey, 1, 2, 1, 1, 1, []);
                var moduleCompiled = ServiceCompiler.Compile(moduleGraph);
                if (!moduleCompiled.IsSuccess || moduleCompiled.Service is null)
                {
                    throw new InvalidOperationException($"Module fixture {m} failed compilation.");
                }

                var key = new VersionedKey(moduleServiceKey, 1);
                modules[key] = moduleGraph;
                imports.Add(new ModuleReference(key, moduleCompiled.Service.Digest));
            }
        }

        var rootKey = string.Create(CultureInfo.InvariantCulture, $"commerce-{scale.ToLowerInvariant()}");
        return (BuildCoreService(rootKey, poolCount, jobCount, scheduleCount, workflowCount, stageCount, imports.ToImmutable()), modules);
    }

    private static ServiceDefinition BuildCoreService(
        string serviceKey,
        int poolCount,
        int jobCount,
        int scheduleCount,
        int workflowCount,
        int stageCount,
        ImmutableArray<ModuleReference> imports)
    {
        var pools = ImmutableArray.CreateBuilder<PoolDefinition>(poolCount);
        for (var p = 0; p < poolCount; p++)
        {
            var poolKey = FormattableString.Invariant($"pool-{p}");
            var itemSchema = FormattableString.Invariant($"{serviceKey}.pool-item-{p}.v1");
            pools.Add(new PoolDefinition(
                poolKey,
                PoolOrdering.TenantRotation,
                Capacity: 16,
                PerTenantConcurrency: 4,
                MinimumCapacity: 2,
                MaximumCapacity: 64,
                Tenant: new BindingReference(FormattableString.Invariant($"{serviceKey}.pool.tenant.{p}"), [itemSchema], PlatformSchemas.Tenant),
                FairnessKey: new BindingReference(FormattableString.Invariant($"{serviceKey}.pool.fairness.{p}"), [itemSchema], PlatformSchemas.FairnessKey)));
        }

        var jobs = ImmutableArray.CreateBuilder<JobDefinition>(jobCount);
        for (var j = 0; j < jobCount; j++)
        {
            var inputSchema = FormattableString.Invariant($"{serviceKey}.job-in-{j}.v1");
            var resultSchema = FormattableString.Invariant($"{serviceKey}.job-out-{j}.v1");
            var poolKey = FormattableString.Invariant($"pool-{j % poolCount}");
            jobs.Add(new JobDefinition(
                new VersionedKey(FormattableString.Invariant($"job-{j}"), 1),
                poolKey,
                inputSchema,
                resultSchema,
                j % 2 == 0 ? JobRecovery.Idempotent : JobRecovery.Reconcile,
                Dependency: FormattableString.Invariant($"dep-cluster-{j % 4}"),
                ReceiptRetention: TimeSpan.FromHours(24),
                Handler: new BindingReference(FormattableString.Invariant($"{serviceKey}.handler.{j}"), [inputSchema], resultSchema))
            {
                StandaloneRetry = new RetryPolicy(3, TimeSpan.FromSeconds(2)),
            });
        }

        var schedules = ImmutableArray.CreateBuilder<ScheduleDefinition>(scheduleCount);
        for (var s = 0; s < scheduleCount; s++)
        {
            var targetJob = jobs[s % jobCount];
            schedules.Add(new ScheduleDefinition(
                FormattableString.Invariant($"schedule-{s}"),
                Generation: 1,
                Job: targetJob.Key,
                Cadence: CadenceDefinition.Every(TimeSpan.FromMinutes(5 + s)),
                TimeZone: "UTC",
                Missed: MissedOccurrencePolicy.Coalesce,
                ReplayLimit: null,
                Input: new BindingReference(
                    FormattableString.Invariant($"{serviceKey}.schedule.in.{s}"),
                    [PlatformSchemas.Occurrence],
                    targetJob.InputSchema)));
        }

        var workflows = ImmutableArray.CreateBuilder<WorkflowDefinition>(workflowCount);
        for (var w = 0; w < workflowCount; w++)
        {
            workflows.Add(BuildWorkflow(serviceKey, w, stageCount, jobs));
        }

        return new ServiceDefinition(
            ServiceKey: serviceKey,
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: pools.ToImmutable(),
            Jobs: jobs.ToImmutable(),
            Workflows: workflows.ToImmutable(),
            Schedules: schedules.ToImmutable(),
            RequiredCapabilities: ["bifrost.durable-store.v1", "bifrost.telemetry.v1"],
            RoleContracts:
            [
                new RoleContractDefinition(ServiceRole.Coordinator, 1, ["bifrost.coordinator-journal.v1"]),
                new RoleContractDefinition(ServiceRole.Dispatcher, 1, ["bifrost.dispatcher-leases.v1"]),
                new RoleContractDefinition(ServiceRole.Worker, 1, ["bifrost.worker-sandbox.v1"]),
            ],
            Imports: imports)
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        };
    }

    private static WorkflowDefinition BuildWorkflow(
        string serviceKey,
        int workflowIndex,
        int stageCount,
        ImmutableArray<JobDefinition>.Builder jobs)
    {
        var stateSchema = FormattableString.Invariant($"{serviceKey}.wf-state-{workflowIndex}.v1");
        var nodes = ImmutableArray.CreateBuilder<NodeDefinition>((stageCount * 8) + 2);

        nodes.Add(new NodeDefinition(
            "entry",
            NodeKind.Step,
            [new EdgeDefinition(EdgeKind.Next, "next", "dispatch-0")],
            Function: new BindingReference(
                FormattableString.Invariant($"{serviceKey}.wf{workflowIndex}.entry"),
                [stateSchema],
                stateSchema),
            Compensation: new CompensationDefinition(
                FormattableString.Invariant($"comp-wf{workflowIndex}-entry"),
                new BindingReference(
                    FormattableString.Invariant($"{serviceKey}.wf{workflowIndex}.entry.comp"),
                    [stateSchema, PlatformSchemas.Compensation],
                    stateSchema))));

        for (var s = 0; s < stageCount; s++)
        {
            var job = jobs[(workflowIndex + s) % jobs.Count];
            var dispatchKey = FormattableString.Invariant($"dispatch-{s}");
            var approvalKey = FormattableString.Invariant($"approval-{s}");
            var forkKey = FormattableString.Invariant($"fork-{s}");
            var leftKey = FormattableString.Invariant($"arm-left-{s}");
            var rightKey = FormattableString.Invariant($"arm-right-{s}");
            var joinKey = FormattableString.Invariant($"join-{s}");
            var branchKey = FormattableString.Invariant($"branch-{s}");
            var loopKey = FormattableString.Invariant($"loop-{s}");
            var nextStageKey = s + 1 < stageCount
                ? FormattableString.Invariant($"dispatch-{s + 1}")
                : "end";
            var prefix = FormattableString.Invariant($"{serviceKey}.wf{workflowIndex}.s{s}");

            nodes.Add(new NodeDefinition(
                dispatchKey,
                NodeKind.Dispatch,
                [
                    new EdgeDefinition(
                        EdgeKind.Success,
                        "ok",
                        forkKey,
                        new BindingReference($"{prefix}.on-ok", [stateSchema, job.ResultSchema], stateSchema)),
                    new EdgeDefinition(
                        EdgeKind.Failure,
                        "fail",
                        "end",
                        new BindingReference($"{prefix}.on-fail", [stateSchema, PlatformSchemas.Failure], stateSchema)),
                    new EdgeDefinition(EdgeKind.Cancelled, "cancelled", "end"),
                    new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                    new EdgeDefinition(
                        EdgeKind.ReviewRequired,
                        "review",
                        approvalKey,
                        new BindingReference($"{prefix}.on-review", [stateSchema, PlatformSchemas.ReviewRequired], stateSchema)),
                ],
                Dispatch: new DispatchDefinition(
                    job.Key,
                    Request: new BindingReference($"{prefix}.req", [stateSchema], job.InputSchema),
                    Operation: new BindingReference($"{prefix}.op", [stateSchema], PlatformSchemas.OperationKey),
                    Deadline: new BindingReference($"{prefix}.dl", [stateSchema], PlatformSchemas.Instant)),
                Retry: new RetryPolicy(job.Recovery == JobRecovery.Idempotent ? 3 : 1, TimeSpan.FromSeconds(1)),
                Timeout: TimeSpan.FromSeconds(30)));

            nodes.Add(new NodeDefinition(
                approvalKey,
                NodeKind.Approval,
                [
                    new EdgeDefinition(EdgeKind.Approved, "approved", forkKey),
                    new EdgeDefinition(EdgeKind.Rejected, "rejected", "end"),
                ],
                ApprovalGrant: FormattableString.Invariant($"ops.approver.{s}")));

            nodes.Add(new NodeDefinition(
                forkKey,
                NodeKind.Fork,
                [
                    new EdgeDefinition(EdgeKind.Next, "left", leftKey),
                    new EdgeDefinition(EdgeKind.Next, "right", rightKey),
                ]));

            nodes.Add(new NodeDefinition(
                leftKey,
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "next", joinKey)],
                Function: new BindingReference($"{prefix}.left", [stateSchema], stateSchema)));

            nodes.Add(new NodeDefinition(
                rightKey,
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "next", joinKey)],
                Function: new BindingReference($"{prefix}.right", [stateSchema], stateSchema)));

            nodes.Add(new NodeDefinition(
                joinKey,
                NodeKind.Join,
                [new EdgeDefinition(EdgeKind.Next, "next", branchKey)],
                Function: new BindingReference($"{prefix}.join", [stateSchema, PlatformSchemas.JoinArms], stateSchema),
                JoinSources: [leftKey, rightKey]));

            nodes.Add(new NodeDefinition(
                branchKey,
                NodeKind.Branch,
                [
                    new EdgeDefinition(
                        EdgeKind.Case,
                        "fast",
                        loopKey,
                        new BindingReference($"{prefix}.branch-fast", [stateSchema], PlatformSchemas.Boolean)),
                    new EdgeDefinition(EdgeKind.Otherwise, "default", loopKey),
                ]));

            nodes.Add(new NodeDefinition(
                loopKey,
                NodeKind.Loop,
                [
                    new EdgeDefinition(
                        EdgeKind.Iterate,
                        "iterate",
                        loopKey,
                        new BindingReference($"{prefix}.loop-cond", [stateSchema], PlatformSchemas.Boolean)),
                    new EdgeDefinition(EdgeKind.Exit, "exit", nextStageKey),
                ],
                MaxIterations: 3));
        }

        nodes.Add(new NodeDefinition("end", NodeKind.End, []));

        return new WorkflowDefinition(
            new VersionedKey(FormattableString.Invariant($"workflow-{workflowIndex}"), 1),
            stateSchema,
            "entry",
            nodes.ToImmutable());
    }
}
