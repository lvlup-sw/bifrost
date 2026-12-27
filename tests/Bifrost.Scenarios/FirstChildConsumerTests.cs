using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Routes = Bifrost.Services.Routes;

namespace Bifrost.Scenarios;

[Service("dependency-graph")]
[IncludesWorkflow(typeof(DependencyGraph))]
[IncludesWorkflow(typeof(DependencyTask))]
internal static partial class GraphService
{
    public static Pool Tasks { get; } = new("tasks") { PerTenantConcurrency = 2 };
    public static Job<string, string> Execute { get; } = new("execute", 1) { Pool = Tasks };
}

internal sealed record Vertex(string Name, ImmutableArray<string> After);
internal sealed record GraphState(ImmutableArray<Vertex> Nodes, ImmutableArray<string> Active, ImmutableArray<string> History)
{
    internal static GraphState Create(params Vertex[] nodes)
    {
        var pending = nodes.ToDictionary(n => n.Name, StringComparer.Ordinal);
        var known = new HashSet<string>(StringComparer.Ordinal);
        while (pending.Count > 0)
        {
            var ready = pending.Values.FirstOrDefault(n => n.After.All(known.Contains))
                ?? throw new ArgumentException("Cyclic or missing dependency.", nameof(nodes));
            known.Add(ready.Name);
            pending.Remove(ready.Name);
        }

        return new([.. nodes], [], []);
    }
}

[Workflow("graph", 1, "graph.v1")]
internal sealed class DependencyGraph : Routes.WorkflowDefinition<GraphState>
{
    private const int Slots = 2;

    [Node("ready")]
    public AwaitFirstChild<GraphState, string, DependencyTask> Ready { get; } = new()
    {
        MaxOutstanding = Slots,
        Select = Select,
        OnFirst = Reduce,
    };

    public override void Define(WorkflowRoute<GraphState> flow) => flow.StartWith(Ready).Complete();

    [Binding("graph.ready")]
    public static ChildSelection<string> Select(GraphState state)
    {
        if (state.History.Length == state.Nodes.Length) return new([], [], true);
        var done = state.History.ToHashSet(StringComparer.Ordinal);
        var starts = state.Nodes.Where(n => !done.Contains(n.Name) && !state.Active.Contains(n.Name) && n.After.All(done.Contains))
            .Take(Slots - state.Active.Length).Select(n => new ChildStart<string>(n.Name, n.Name)).ToImmutableArray();
        if (starts.IsEmpty && state.Active.IsEmpty) throw new InvalidOperationException("No eligible dependency can make progress.");
        return new(starts, [.. state.Active, .. starts.Select(n => n.Key)]);
    }

    [Binding("graph.reduce")]
    public static GraphState Reduce(GraphState state, ChildCompletion<string> child)
    {
        if (child.Outcome != EdgeKind.Success || child.State != child.Key) throw new InvalidOperationException("Child task failed.");
        return state with { Active = Select(state).Eligible.Remove(child.Key), History = state.History.Add(child.Key) };
    }
}

[Workflow("task", 1, "task.v1")]
internal sealed class DependencyTask : Routes.WorkflowDefinition<string>
{
    [Node("execute")]
    public Dispatch<string, string, string> Execute { get; } = new()
    {
        Job = GraphService.Execute,
        Request = Identity,
        AdmissionDeadline = Deadline,
        OnSuccess = Result,
        OnReviewRequired = Review,
    };

    public override void Define(WorkflowRoute<string> flow) => flow.StartWith(Execute).Complete();

    [Binding("task.identity")]
    public static string Identity(string state) => state;

    [Binding("task.deadline")]
    public static DateTimeOffset Deadline(string state) => DateTimeOffset.MaxValue;

    [Binding("task.review")]
    public static string Review(string state, DispatchReviewRequired review) => "review-" + state;

    [Binding("task.result")]
    public static string Result(string state, string value) => value;
}

[JsonSerializable(typeof(GraphState))]
[JsonSerializable(typeof(DispatchReviewRequired))]
[JsonSerializable(typeof(ChildCompletion<string>))]
[JsonSerializable(typeof(ChildSelection<string>))]
internal sealed partial class GraphJson : JsonSerializerContext;

public sealed class FirstChildConsumerTests
{
    [Test]
    public async Task RejectCyclesOrUnknownDependenciesBeforeDispatch()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(GraphState.Create(new Vertex("A", ["B"]))));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(GraphState.Create(new Vertex("A", ["B"]), new("B", ["A"]))));
    }

    [Test]
    public async Task ThrowingFoldCancelsAndDrainsItsOutstandingSibling()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = GraphService.CompiledService;
        var job = GraphService.Execute.ToTypedJob();
        var worker = new WorkerBindings(service.Worker, service.Digest).Bind(job, GraphService.Execute.HandlerKey, async (_, key, ct) =>
        {
            if (key == "A")
            {
                await started.Task.WaitAsync(ct);
                return "wrong-key";
            }

            started.TrySetResult();
            try
            {
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(ct);
                return key;
            }
            finally
            {
                stopped.TrySetResult();
            }
        }).Build();
        await using var dispatcher = new LocalDispatcher(service.Dispatcher, worker, service.Digest, new Dictionary<string, LocalPoolLimits>
        {
            ["tasks"] = new() { Concurrency = 2, Pending = 8, PendingPerTenant = 8 },
        });
        var types = GraphJson.Default;
        var runner = new LocalWorkflowRunner(service, new GraphServiceContinuationBindings(types.Options), dispatcher,
            new LocalWorkflowJobs().Bind(job, types.String, types.String));
        var graph = GraphState.Create(new("A", []), new("B", []));
        var run = runner.RunAsync(new("graph", 1), new() { Tenant = "tenant", Scope = "fold" }, graph, types.GraphState, deadline.Token);
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => run.WaitAsync(deadline.Token));
        await Assert.That(failure?.Message ?? string.Empty).Contains("Child task failed");
        await Assert.That(stopped.Task.IsCompletedSuccessfully).IsTrue();
    }

    [Test]
    public async Task RefillAfterFiveSecondsWhileTheMinuteLongSiblingStillRuns()
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var service = GraphService.CompiledService;
        var job = GraphService.Execute.ToTypedJob();
        var starts = new[] { "A", "B", "C" }.ToDictionary(k => k, _ => new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously));
        var finish = starts.Keys.ToDictionary(k => k, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        int second = 0;
        var worker = new WorkerBindings(service.Worker, service.Digest).Bind(job, GraphService.Execute.HandlerKey, async (context, key, ct) =>
        {
            starts[key].SetResult(Volatile.Read(ref second));
            await finish[key].Task.WaitAsync(ct);
            return key;
        }).Build();
        await using var dispatcher = new LocalDispatcher(service.Dispatcher, worker, service.Digest, new Dictionary<string, LocalPoolLimits>
        {
            ["tasks"] = new() { Concurrency = 2, Pending = 8, PendingPerTenant = 8 },
        });
        var types = GraphJson.Default;
        var runner = new LocalWorkflowRunner(service, new GraphServiceContinuationBindings(types.Options), dispatcher,
            new LocalWorkflowJobs().Bind(job, types.String, types.String));
        var graph = GraphState.Create(new("A", []), new("B", []), new("C", ["B"]));
        var run = runner.RunAsync(new("graph", 1), new() { Tenant = "tenant", Scope = "graph" }, graph, types.GraphState, stop.Token);
        try
        {
            var both = Task.WhenAll(starts["A"].Task, starts["B"].Task);
            if (await Task.WhenAny(run, both) == run) await run;
            await both.WaitAsync(stop.Token);
            Volatile.Write(ref second, 5);
            finish["B"].SetResult();
            await Assert.That(await starts["C"].Task.WaitAsync(stop.Token)).IsEqualTo(5);
            await Assert.That(run.IsCompleted).IsFalse();
            Volatile.Write(ref second, 60);
            finish["A"].SetResult();
            finish["C"].SetResult();
            var result = await run.WaitAsync(stop.Token);
            await Assert.That(result.State.History[0]).IsEqualTo("B");
            await Assert.That(result.State.History).IsEquivalentTo(["A", "B", "C"]);
        }
        finally
        {
            foreach (var gate in finish.Values) gate.TrySetResult();
        }
    }
}
