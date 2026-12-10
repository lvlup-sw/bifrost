// =============================================================================
// <copyright file="WorkflowExecutionBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;

using BenchmarkDotNet.Attributes;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Benchmarks.Integration;

/// <summary>
/// Benchmarks for end-to-end canonical workflow execution performance via <see cref="LocalWorkflowRunner"/>.
/// </summary>
[MemoryDiagnoser]
public partial class WorkflowExecutionBenchmarks
{
    private const string StateSchemaId = "bench.workflow.state.v1";

    private CompiledService _service = null!;
    private LocalDispatcher _dispatcher = null!;
    private LocalWorkflowRunner _runner = null!;
    private BenchmarkWorkflowState _initialState = null!;

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(BenchmarkWorkflowState))]
    internal sealed partial class ExecutionBenchJsonContext : JsonSerializerContext;

    /// <summary>
    /// Sets up canonical compiled workflows and local runner before benchmarks run.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _initialState = new BenchmarkWorkflowState(Guid.NewGuid(), 0, 1000.0);

        var noopBinding = new BindingReference("bench.noop", [StateSchemaId], StateSchemaId);
        var incBinding = new BindingReference("bench.increment", [StateSchemaId], StateSchemaId);
        var budgetBinding = new BindingReference("bench.budget", [StateSchemaId], StateSchemaId);

        var definition = new ServiceDefinition(
            "benchmark-workflow-execution",
            FormatVersion: 1,
            Pools: [new PoolDefinition("main", PoolOrdering.TenantRotation, 64, 16, 1, 64)],
            Jobs: [],
            Workflows:
            [
                BuildLinearWorkflow("simple-workflow", 3, noopBinding),
                BuildLinearWorkflow("complex-workflow", 10, incBinding),
                BuildLinearWorkflow("budget-workflow", 4, budgetBinding),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = 2,
        };

        var compiled = ServiceCompiler.Compile(definition);
        _service = compiled.Service ?? throw new InvalidOperationException(string.Join("; ", compiled.Diagnostics));
        var worker = new WorkerBindings(_service.Worker, _service.Digest).Build();
        _dispatcher = new LocalDispatcher(
            _service.Dispatcher,
            worker,
            _service.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 64, PendingPerTenant = 64, Concurrency = 16 },
            });
        _runner = new LocalWorkflowRunner(_service, new BenchContinuationBindings(), _dispatcher, new LocalWorkflowJobs());
    }

    /// <summary>
    /// Disposes the underlying local dispatcher after benchmarks complete.
    /// </summary>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        await _dispatcher.DisposeAsync();
    }

    /// <summary>
    /// Benchmarks execution of a minimal 3-step canonical workflow.
    /// </summary>
    [Benchmark(Baseline = true)]
    public async Task<BenchmarkWorkflowState> ExecuteWorkflow_Simple_3Steps()
    {
        var id = Guid.NewGuid();
        var state = _initialState with { WorkflowId = id, Counter = 0 };
        var result = await _runner.RunAsync(
            new VersionedKey("simple-workflow", 1),
            new LocalWorkflowScope { Tenant = "bench-tenant", Scope = id.ToString("N") },
            state,
            ExecutionBenchJsonContext.Default.BenchmarkWorkflowState);
        return result.State;
    }

    /// <summary>
    /// Benchmarks execution of a 10-step canonical workflow with state accumulation.
    /// </summary>
    [Benchmark]
    public async Task<BenchmarkWorkflowState> ExecuteWorkflow_Complex_10Steps()
    {
        var id = Guid.NewGuid();
        var state = _initialState with { WorkflowId = id, Counter = 0 };
        var result = await _runner.RunAsync(
            new VersionedKey("complex-workflow", 1),
            new LocalWorkflowScope { Tenant = "bench-tenant", Scope = id.ToString("N") },
            state,
            ExecutionBenchJsonContext.Default.BenchmarkWorkflowState);
        return result.State;
    }

    /// <summary>
    /// Benchmarks execution of a canonical workflow with budget constraint checking.
    /// </summary>
    [Benchmark]
    public async Task<BenchmarkWorkflowState> ExecuteWorkflow_WithBudget()
    {
        var id = Guid.NewGuid();
        var state = _initialState with
        {
            WorkflowId = id,
            Counter = 0,
            RemainingBudget = 1000.0,
        };
        var result = await _runner.RunAsync(
            new VersionedKey("budget-workflow", 1),
            new LocalWorkflowScope { Tenant = "bench-tenant", Scope = id.ToString("N") },
            state,
            ExecutionBenchJsonContext.Default.BenchmarkWorkflowState);
        return result.State;
    }

    private static WorkflowDefinition BuildLinearWorkflow(string name, int stepCount, BindingReference binding)
    {
        var nodes = ImmutableArray.CreateBuilder<NodeDefinition>(stepCount + 1);
        for (var i = 1; i <= stepCount; i++)
        {
            var next = i == stepCount ? "done" : $"step-{i + 1}";
            nodes.Add(new NodeDefinition(
                $"step-{i}",
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "next", next)],
                Function: binding));
        }

        nodes.Add(new NodeDefinition("done", NodeKind.End, []));
        return new WorkflowDefinition(new VersionedKey(name, 1), StateSchemaId, "step-1", nodes.MoveToImmutable());
    }

    private sealed class BenchContinuationBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            var state = arguments[0].Deserialize(ExecutionBenchJsonContext.Default.BenchmarkWorkflowState)!;
            var updated = binding.Id switch
            {
                "bench.noop" => state,
                "bench.increment" => state with { Counter = state.Counter + 1 },
                "bench.budget" => state.RemainingBudget < 10.0
                    ? state
                    : state with { Counter = state.Counter + 1, RemainingBudget = state.RemainingBudget - 10.0 },
                _ => throw new InvalidOperationException($"Unknown benchmark binding {binding.Id}."),
            };
            return JsonSerializer.SerializeToElement(updated, ExecutionBenchJsonContext.Default.BenchmarkWorkflowState);
        }
    }
}

/// <summary>
/// Benchmark workflow state for canonical execution benchmarks.
/// </summary>
public sealed record BenchmarkWorkflowState(
    Guid WorkflowId,
    int Counter,
    double RemainingBudget = 1000.0);
