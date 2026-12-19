using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

/// <summary>
/// Defect B-7: a subworkflow node has only a <c>Next</c> edge, but the local runner looked for a <c>Success</c> edge,
/// so the parent stopped at the call. These tests run a parent, a child and a completion fold on the local runner.
/// </summary>
public sealed class LocalWorkflowRunnerSubworkflowTests
{
    private const string NumberSchema = "subworkflow.number.v1";

    /// <summary>
    /// The parent starts at 1. The child gets 1 and returns 11. The fold gives 1 * 100 + 11 = 111, and the step after the call gives 1111.
    /// The baseline returned 1, because it never ran the fold or the step after the call.
    /// </summary>
    [Test]
    public async Task ParentChildAndCompletionFoldGive1111()
    {
        var bindings = new RecordingBindings();
        await using var host = Host.Create(bindings);

        var result = await host.Runner.RunJsonAsync(
            new VersionedKey("main", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-1" },
            JsonSerializer.SerializeToElement(1));

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(result.State.GetInt64()).IsEqualTo(1111);
        await Assert.That(string.Join(",", bindings.Calls))
            .IsEqualTo("sub.input,sub.child-step,sub.completion,sub.after");
    }

    /// <summary>
    /// Two calls in a row each fold their child, so the fold runs once for each call and in call order.
    /// The first call gives 1 * 100 + 11 = 111. The second child gets 111 and returns 1111, and its fold gives 111 * 100 + 1111 = 12211.
    /// </summary>
    [Test]
    public async Task TwoCallsInARowEachFoldTheirChild()
    {
        var bindings = new RecordingBindings();
        await using var host = Host.Create(bindings);

        var result = await host.Runner.RunJsonAsync(
            new VersionedKey("twice", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-2" },
            JsonSerializer.SerializeToElement(1));

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(result.State.GetInt64()).IsEqualTo(12211);
        await Assert.That(string.Join(",", bindings.Calls))
            .IsEqualTo("sub.input,sub.child-step,sub.completion,sub.input,sub.child-step,sub.completion");
    }

    private static int Step(int state) => throw new NotSupportedException();

    private static int Fold(int state, int child) => throw new NotSupportedException();

    private sealed class Host(LocalDispatcher dispatcher, LocalWorkflowRunner runner) : IAsyncDisposable
    {
        public LocalWorkflowRunner Runner { get; } = runner;

        public static Host Create(IContinuationBindings bindings)
        {
            var svc = Service.Create("subworkflow-svc");
            svc.Pool("main");
            var number = new Schema<int>(NumberSchema);

            var child = svc.Workflow("child", 1, number);
            child.Step("c1", "sub.child-step", Step, "cend");
            child.End("cend");
            child.Entry("c1");

            var main = svc.Workflow("main", 1, number);
            main.Subworkflow("call", child, "sub.input", Step, "sub.completion", Fold, "after");
            main.Step("after", "sub.after", Step, "done");
            main.End("done");
            main.Entry("call");

            var twice = svc.Workflow("twice", 1, number);
            twice.Subworkflow("first", child, "sub.input", Step, "sub.completion", Fold, "second");
            twice.Subworkflow("second", child, "sub.input", Step, "sub.completion", Fold, "done");
            twice.End("done");
            twice.Entry("first");

            var compiled = ServiceCompiler.Compile(svc.Build());
            var service = compiled.Service
                ?? throw new InvalidOperationException(string.Join("; ", compiled.Diagnostics));
            var dispatcher = new LocalDispatcher(
                service.Dispatcher,
                new WorkerBindings(service.Worker, service.Digest).Build(),
                service.Digest,
                new Dictionary<string, LocalPoolLimits>
                {
                    ["main"] = new() { Pending = 8, PendingPerTenant = 8, Concurrency = 2 },
                });
            return new Host(dispatcher, new LocalWorkflowRunner(service, bindings, dispatcher, new LocalWorkflowJobs()));
        }

        public ValueTask DisposeAsync() => dispatcher.DisposeAsync();
    }

    /// <summary>Interprets the bindings of the test program and records each call by id.</summary>
    private sealed class RecordingBindings : IContinuationBindings
    {
        private readonly ConcurrentQueue<string> calls = new();

        public IReadOnlyCollection<string> Calls => this.calls.ToArray();

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            this.calls.Enqueue(binding.Id);
            long state = arguments[0].GetInt64();
            return JsonSerializer.SerializeToElement(binding.Id switch
            {
                "sub.input" => state,
                "sub.child-step" or "sub.after" => (state * 10) + 1,
                "sub.completion" => (state * 100) + arguments[1].GetInt64(),
                _ => throw new InvalidOperationException($"Unknown binding '{binding.Id}'."),
            });
        }
    }
}
