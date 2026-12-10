// =============================================================================
// <copyright file="ConcurrentWorkflowBenchmarks.cs" company="Levelup Software">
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
/// Benchmarks for concurrent canonical workflow execution throughput via <see cref="LocalWorkflowRunner"/>.
/// </summary>
[MemoryDiagnoser]
public partial class ConcurrentWorkflowBenchmarks
{
    private const string StateSchemaId = "bench.concurrent.state.v1";
    private static readonly VersionedKey WorkflowKey = new("concurrent-workflow", 1);

    private LocalDispatcher _dispatcher = null!;
    private LocalWorkflowRunner _runner = null!;

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(ConcurrentWorkflowState))]
    internal sealed partial class ConcurrentBenchJsonContext : JsonSerializerContext;

    /// <summary>
    /// Sets up canonical compiled workflow and runner before benchmarks run.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        var fastBinding = new BindingReference("bench.fast", [StateSchemaId], StateSchemaId);
        var definition = new ServiceDefinition(
            "benchmark-concurrent-workflows",
            FormatVersion: 1,
            Pools: [new PoolDefinition("main", PoolOrdering.TenantRotation, 256, 128, 1, 256)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    WorkflowKey,
                    StateSchemaId,
                    "step-1",
                    [
                        new NodeDefinition("step-1", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "step-2")], Function: fastBinding),
                        new NodeDefinition("step-2", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "step-3")], Function: fastBinding),
                        new NodeDefinition("step-3", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: fastBinding),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = 2,
        };

        var compiled = ServiceCompiler.Compile(definition).Service!;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Build();
        _dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 256, PendingPerTenant = 256, Concurrency = 128 },
            });
        _runner = new LocalWorkflowRunner(compiled, new ConcurrentContinuationBindings(), _dispatcher, new LocalWorkflowJobs());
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
    /// Benchmarks concurrent execution of 10 workflows.
    /// </summary>
    [Benchmark(Baseline = true)]
    public async Task<int> ExecuteWorkflows_Concurrent_10()
    {
        const int workflowCount = 10;
        var tasks = new Task<ConcurrentWorkflowState>[workflowCount];
        for (int i = 0; i < workflowCount; i++)
        {
            tasks[i] = ExecuteSingleWorkflowAsync();
        }

        var results = await Task.WhenAll(tasks);
        return results.Length;
    }

    /// <summary>
    /// Benchmarks concurrent execution of 100 workflows.
    /// </summary>
    [Benchmark]
    public async Task<int> ExecuteWorkflows_Concurrent_100()
    {
        const int workflowCount = 100;
        var tasks = new Task<ConcurrentWorkflowState>[workflowCount];
        for (int i = 0; i < workflowCount; i++)
        {
            tasks[i] = ExecuteSingleWorkflowAsync();
        }

        var results = await Task.WhenAll(tasks);
        return results.Length;
    }

    private async Task<ConcurrentWorkflowState> ExecuteSingleWorkflowAsync()
    {
        var id = Guid.NewGuid();
        var initial = new ConcurrentWorkflowState(id, 0);
        var result = await _runner.RunAsync(
            WorkflowKey,
            new LocalWorkflowScope { Tenant = "bench-tenant", Scope = id.ToString("N") },
            initial,
            ConcurrentBenchJsonContext.Default.ConcurrentWorkflowState);
        return result.State;
    }

    private sealed class ConcurrentContinuationBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            var state = arguments[0].Deserialize(ConcurrentBenchJsonContext.Default.ConcurrentWorkflowState)!;
            var updated = state with { ProcessedSteps = state.ProcessedSteps + 1 };
            return JsonSerializer.SerializeToElement(updated, ConcurrentBenchJsonContext.Default.ConcurrentWorkflowState);
        }
    }
}

/// <summary>
/// State for concurrent canonical workflow benchmarks.
/// </summary>
public sealed record ConcurrentWorkflowState(Guid WorkflowId, int ProcessedSteps);
