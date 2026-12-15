using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

/// <summary>
/// Verifies async compensating job compilation and in-process <see cref="LocalWorkflowRunner"/>
/// reverse-sequence unwind across sequential steps, loops, and parallel fork quiescence.
/// </summary>
public sealed partial class LocalWorkflowRunnerCompensationTests
{
    private const string StateSchemaId = "comp.state.v1";
    private const string IntSchemaId = "comp.int.v1";

    public sealed record SagaState(int Value, ImmutableArray<string> Log);

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(SagaState))]
    [JsonSerializable(typeof(int))]
    [JsonSerializable(typeof(CompensationContext))]
    [JsonSerializable(typeof(ImmutableArray<JoinedWorkflowArm<SagaState>>))]
    internal sealed partial class LocalCompJsonContext : JsonSerializerContext;

    [Test]
    public async Task SequentialAndLoopMultiVisitAsyncCompensationsUnwindInStrictReverseOrder()
    {
        var svc = Service.Create("local-comp-svc");
        var pool = svc.Pool("main");
        var stateSchema = new Schema<SagaState>(StateSchemaId);
        var intSchema = new Schema<int>(IntSchemaId);

        var applyJob = svc.Job("apply", 1, intSchema, intSchema).In(pool).Handler("worker.apply");
        var undoJob = svc.Job("undo", 1, intSchema, intSchema).In(pool).Recovery(JobRecovery.Idempotent).Handler("worker.undo");
        var failJob = svc.Job("fail", 1, intSchema, intSchema).In(pool).Handler("worker.fail");

        svc.Workflow("saga", 1, stateSchema)
            .Dispatch(
                "reserve",
                applyJob,
                static d => d
                    .Request("coord.req10", RequestTen)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.reserve", ApplyReserve, "loop"),
                policy => policy.CompensateJob(
                    "undo-reserve",
                    undoJob,
                    "coord.undo.req10",
                    UndoTenRequest,
                    onSuccessBinding: "coord.undo.reserve",
                    onSuccess: ApplyUndoReserve,
                    retry: new RetryPolicy(2, TimeSpan.Zero)))
            .Loop("loop", 2, "coord.more", HasFewerThanTwoLoopVisits, "charge", "finalize")
            .Dispatch(
                "charge",
                applyJob,
                static d => d
                    .Request("coord.req5", RequestFive)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.charge", ApplyCharge, "loop"),
                policy => policy.CompensateJob(
                    "undo-charge",
                    undoJob,
                    "coord.undo.req5",
                    UndoFiveRequest,
                    onSuccessBinding: "coord.undo.charge",
                    onSuccess: ApplyUndoCharge))
            .Dispatch(
                "finalize",
                failJob,
                static d => d
                    .Request("coord.req1", RequestOne)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.final", ApplyReserve));

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var executedOrder = new ConcurrentQueue<string>();
        int undoReserveAttempts = 0;

        var typedApply = new TypedJob<int, int>(applyJob.Key, intSchema, intSchema);
        var typedUndo = new TypedJob<int, int>(undoJob.Key, intSchema, intSchema);
        var typedFail = new TypedJob<int, int>(failJob.Key, intSchema, intSchema);

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedApply, "worker.apply", (_, input, _) =>
            {
                executedOrder.Enqueue($"forward:{input}");
                return ValueTask.FromResult(input);
            })
            .Bind(typedUndo, "worker.undo", (_, input, _) =>
            {
                if (input == 10 && Interlocked.Increment(ref undoReserveAttempts) == 1)
                {
                    throw new InvalidOperationException("Transient refund failure");
                }

                executedOrder.Enqueue($"undo:{input}");
                return ValueTask.FromResult(input);
            })
            .Bind(typedFail, "worker.fail", (_, _, _) =>
                throw new InvalidOperationException("Downstream settlement failed"))
            .Build();

        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 32, PendingPerTenant = 32, Concurrency = 4 },
            });

        var jobs = new LocalWorkflowJobs()
            .Bind(typedApply, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32)
            .Bind(typedUndo, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32)
            .Bind(typedFail, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32);

        var runner = new LocalWorkflowRunner(compiled, new TestContinuationBindings(), dispatcher, jobs);
        var result = await runner.RunAsync(
            new VersionedKey("saga", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-1" },
            new SagaState(0, []),
            LocalCompJsonContext.Default.SagaState);

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(result.RolledBack).IsTrue();
        await Assert.That(result.State.Value).IsEqualTo(0);
        await Assert.That(result.CompletedVisits.Length).IsEqualTo(3);
        await Assert.That(result.CompletedVisits.All(v => v.RolledBack)).IsTrue();
        await Assert.That(result.State.Log).IsEquivalentTo(
            ["reserve:+10", "charge:+5", "charge:+5", "undo-charge:-5", "undo-charge:-5", "undo-reserve:-10"]);
        await Assert.That(executedOrder.ToArray()).IsEquivalentTo(
            ["forward:10", "forward:5", "forward:5", "undo:5", "undo:5", "undo:10"]);
    }

    [Test]
    public async Task ParallelForkQuiescesInFlightSiblingBeforeUnwindingCompletedVisits()
    {
        var svc = Service.Create("local-fork-comp-svc");
        var pool = svc.Pool("main").PerTenantConcurrency(4);
        var stateSchema = new Schema<SagaState>(StateSchemaId);
        var intSchema = new Schema<int>(IntSchemaId);

        var slowJob = svc.Job("slow", 1, intSchema, intSchema).In(pool).Handler("worker.slow");
        var failJob = svc.Job("fail", 1, intSchema, intSchema).In(pool).Handler("worker.fail");
        var undoJob = svc.Job("undo", 1, intSchema, intSchema).In(pool).Handler("worker.undo");

        svc.Workflow("fork-saga", 1, stateSchema)
            .Fork("split", "left", "right")
            .Dispatch(
                "left",
                slowJob,
                static d => d
                    .Request("coord.req10", RequestTen)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.reserve", ApplyReserve, "left-after"),
                policy => policy.CompensateJob(
                    "undo-left",
                    undoJob,
                    "coord.undo.req10",
                    UndoTenRequest,
                    onSuccessBinding: "coord.undo.reserve",
                    onSuccess: ApplyUndoReserve))
            .Dispatch(
                "left-after",
                slowJob,
                static d => d
                    .Request("coord.req5", RequestFive)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.charge", ApplyCharge, "join"))
            .Dispatch(
                "right",
                failJob,
                static d => d
                    .Request("coord.req1", RequestOne)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.final", ApplyReserve, "join")
                    .OnFailure("coord.right.failed", KeepStateOnFailure))
            .JoinAll("join", null, "coord.merge", MergeArms, "left-after", "right");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var leftStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseLeft = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int slowInvocations = 0;
        var events = new ConcurrentQueue<string>();

        var typedSlow = new TypedJob<int, int>(slowJob.Key, intSchema, intSchema);
        var typedFail = new TypedJob<int, int>(failJob.Key, intSchema, intSchema);
        var typedUndo = new TypedJob<int, int>(undoJob.Key, intSchema, intSchema);

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedSlow, "worker.slow", async (_, input, ct) =>
            {
                Interlocked.Increment(ref slowInvocations);
                leftStarted.TrySetResult();
                await releaseLeft.Task.WaitAsync(ct);
                events.Enqueue($"slow-done:{input}");
                return input;
            })
            .Bind(typedFail, "worker.fail", async (_, _, ct) =>
            {
                await leftStarted.Task.WaitAsync(ct);
                events.Enqueue("right-failing");
                throw new InvalidOperationException("Right arm failed");
            })
            .Bind(typedUndo, "worker.undo", (_, input, _) =>
            {
                events.Enqueue($"undo:{input}");
                return ValueTask.FromResult(input);
            })
            .Build();

        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 32, PendingPerTenant = 32, Concurrency = 4 },
            });

        var jobs = new LocalWorkflowJobs()
            .Bind(typedSlow, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32)
            .Bind(typedFail, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32)
            .Bind(typedUndo, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32);

        var bindings = new ReleasingContinuationBindings("coord.right.failed", releaseLeft);
        var runner = new LocalWorkflowRunner(compiled, bindings, dispatcher, jobs);
        var result = await runner.RunAsync(
            new VersionedKey("fork-saga", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-fork-1" },
            new SagaState(10, []),
            LocalCompJsonContext.Default.SagaState);

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(result.RolledBack).IsTrue();
        await Assert.That(slowInvocations).IsEqualTo(1);
        await Assert.That(result.CompletedVisits.Length).IsEqualTo(1);
        await Assert.That(result.CompletedVisits[0].Node).IsEqualTo("left");
        await Assert.That(result.CompletedVisits[0].RolledBack).IsTrue();
        await Assert.That(result.State.Value).IsEqualTo(0);

        var recorded = events.ToArray();
        int slowDoneIdx = Array.IndexOf(recorded, "slow-done:10");
        int undoIdx = Array.IndexOf(recorded, "undo:10");
        await Assert.That(slowDoneIdx).IsGreaterThanOrEqualTo(0);
        await Assert.That(undoIdx).IsGreaterThan(slowDoneIdx);
    }

    private static int RequestTen(SagaState _) => 10;

    private static int RequestFive(SagaState _) => 5;

    private static int RequestOne(SagaState _) => 1;

    private static DateTimeOffset FutureDeadline(SagaState _) => DateTimeOffset.UtcNow.AddMinutes(10);

    private static SagaState ApplyReserve(SagaState state, int amount) =>
        new(state.Value + amount, state.Log.Add($"reserve:+{amount}"));

    private static SagaState ApplyCharge(SagaState state, int amount) =>
        new(state.Value + amount, state.Log.Add($"charge:+{amount}"));

    private static int UndoTenRequest(SagaState _, CompensationContext __) => 10;

    private static int UndoFiveRequest(SagaState _, CompensationContext __) => 5;

    private static SagaState ApplyUndoReserve(SagaState state, int amount) =>
        new(state.Value - amount, state.Log.Add($"undo-reserve:-{amount}"));

    private static SagaState ApplyUndoCharge(SagaState state, int amount) =>
        new(state.Value - amount, state.Log.Add($"undo-charge:-{amount}"));

    private static bool HasFewerThanTwoLoopVisits(SagaState state) =>
        state.Log.Count(entry => entry.StartsWith("charge:", StringComparison.Ordinal)) < 2;

    private static SagaState MergeArms(SagaState seed, ImmutableArray<JoinedWorkflowArm<SagaState>> arms) =>
        seed with { Value = arms.Sum(a => a.State.Value) };

    private static SagaState KeepStateOnFailure(SagaState state, DispatchFailure _) => state;

    /// <summary>
    /// Releases a held sibling only when the coordinator reduces the failure, so the fork has seen the failure
    /// before the sibling can finish and ask for its next node.
    /// </summary>
    private sealed class ReleasingContinuationBindings(string releasingBinding, TaskCompletionSource release)
        : IContinuationBindings
    {
        private readonly TestContinuationBindings inner = new();

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            if (!string.Equals(binding.Id, releasingBinding, StringComparison.Ordinal))
            {
                return this.inner.Invoke(binding, arguments);
            }

            release.TrySetResult();
            return arguments[0];
        }
    }

    private sealed class TestContinuationBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
            binding.Id switch
            {
                "coord.req10" => JsonSerializer.SerializeToElement(10, LocalCompJsonContext.Default.Int32),
                "coord.req5" => JsonSerializer.SerializeToElement(5, LocalCompJsonContext.Default.Int32),
                "coord.req1" => JsonSerializer.SerializeToElement(1, LocalCompJsonContext.Default.Int32),
                "coord.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(10)),
                "coord.dl.far" => JsonSerializer.SerializeToElement(FarDeadline(default!)),
                "coord.op.long" => JsonSerializer.SerializeToElement(LongOperation(default!).Value),
                "coord.add.reserve" => JsonSerializer.SerializeToElement(
                    ApplyReserve(arguments[0].Deserialize(LocalCompJsonContext.Default.SagaState)!, arguments[1].GetInt32()),
                    LocalCompJsonContext.Default.SagaState),
                "coord.add.charge" => JsonSerializer.SerializeToElement(
                    ApplyCharge(arguments[0].Deserialize(LocalCompJsonContext.Default.SagaState)!, arguments[1].GetInt32()),
                    LocalCompJsonContext.Default.SagaState),
                "coord.add.final" => JsonSerializer.SerializeToElement(
                    ApplyReserve(arguments[0].Deserialize(LocalCompJsonContext.Default.SagaState)!, arguments[1].GetInt32()),
                    LocalCompJsonContext.Default.SagaState),
                "coord.undo.req10" => JsonSerializer.SerializeToElement(10, LocalCompJsonContext.Default.Int32),
                "coord.undo.req5" => JsonSerializer.SerializeToElement(5, LocalCompJsonContext.Default.Int32),
                "coord.undo.reserve" => JsonSerializer.SerializeToElement(
                    ApplyUndoReserve(arguments[0].Deserialize(LocalCompJsonContext.Default.SagaState)!, arguments[1].GetInt32()),
                    LocalCompJsonContext.Default.SagaState),
                "coord.undo.charge" => JsonSerializer.SerializeToElement(
                    ApplyUndoCharge(arguments[0].Deserialize(LocalCompJsonContext.Default.SagaState)!, arguments[1].GetInt32()),
                    LocalCompJsonContext.Default.SagaState),
                "coord.more" => JsonSerializer.SerializeToElement(
                    HasFewerThanTwoLoopVisits(arguments[0].Deserialize(LocalCompJsonContext.Default.SagaState)!)),
                "coord.merge" => JsonSerializer.SerializeToElement(
                    MergeArms(
                        arguments[0].Deserialize(LocalCompJsonContext.Default.SagaState)!,
                        arguments[1].Deserialize(LocalCompJsonContext.Default.ImmutableArrayJoinedWorkflowArmSagaState)),
                    LocalCompJsonContext.Default.SagaState),
                _ => throw new InvalidOperationException($"Unknown binding '{binding.Id}'."),
            };
    }
}
