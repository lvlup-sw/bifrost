using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

/// <summary>Verifies the work class a local run dispatches its forward, fork-arm and compensating jobs in.</summary>
public sealed partial class LocalWorkflowRunnerCompensationTests
{
    [Test]
    public async Task InteractiveRunDispatchesForwardAndForkArmJobsInteractiveAndCompensationsAsBatch()
    {
        var svc = Service.Create("local-class-svc");
        var pool = svc.Pool("main");
        var stateSchema = new Schema<SagaState>(StateSchemaId);
        var intSchema = new Schema<int>(IntSchemaId);

        var applyJob = svc.Job("apply", 1, intSchema, intSchema).In(pool).Handler("worker.apply");
        var failJob = svc.Job("fail", 1, intSchema, intSchema).In(pool).Handler("worker.fail");
        var undoJob = svc.Job("undo", 1, intSchema, intSchema).In(pool).Handler("worker.undo");

        svc.Workflow("class-saga", 1, stateSchema)
            .Dispatch(
                "reserve",
                applyJob,
                static d => d
                    .Request("coord.req10", RequestTen)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.reserve", ApplyReserve, "split"),
                policy => policy.CompensateJob(
                    "undo-reserve",
                    undoJob,
                    "coord.undo.req10",
                    UndoTenRequest,
                    onSuccessBinding: "coord.undo.reserve",
                    onSuccess: ApplyUndoReserve))
            .Fork("split", "left", "right")
            .Dispatch(
                "left",
                applyJob,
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
                    .OnSuccess("coord.add.final", ApplyReserve, "join"))
            .JoinAll("join", null, "coord.merge", MergeArms, "left", "right");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var typedApply = new TypedJob<int, int>(applyJob.Key, intSchema, intSchema);
        var typedFail = new TypedJob<int, int>(failJob.Key, intSchema, intSchema);
        var typedUndo = new TypedJob<int, int>(undoJob.Key, intSchema, intSchema);

        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedApply, "worker.apply", (_, input, _) => ValueTask.FromResult(input))
            .Bind(typedFail, "worker.fail", (_, _, _) => throw new InvalidOperationException("Right arm failed"))
            .Bind(typedUndo, "worker.undo", (_, input, _) => ValueTask.FromResult(input))
            .Build();

        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                ["main"] = new() { Pending = 32, PendingPerTenant = 32, Concurrency = 4, TerminalHistoryCapacity = 64 },
            });

        var jobs = new LocalWorkflowJobs()
            .Bind(typedApply, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32)
            .Bind(typedFail, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32)
            .Bind(typedUndo, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32);

        var runner = new LocalWorkflowRunner(compiled, new TestContinuationBindings(), dispatcher, jobs);
        var result = await runner.RunAsync(
            new VersionedKey("class-saga", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-class-1" },
            new SagaState(0, []),
            LocalCompJsonContext.Default.SagaState,
            PoolWorkClass.Interactive);

        var forward = Admitted(dispatcher, applyJob.Key).Concat(Admitted(dispatcher, failJob.Key)).ToArray();
        var compensations = Admitted(dispatcher, undoJob.Key);

        await Assert.That(result.RolledBack).IsTrue();
        await Assert.That(forward.Length).IsGreaterThanOrEqualTo(3);
        await Assert.That(forward.Any(w => w.Job == failJob.Key)).IsTrue();
        await Assert.That(forward.All(w => w.Class == PoolWorkClass.Interactive)).IsTrue();
        await Assert.That(compensations.Count).IsEqualTo(1);
        await Assert.That(compensations[0].Class).IsEqualTo(PoolWorkClass.Batch);
    }

    [Test]
    public async Task RunWithUnknownWorkClassIsRefused()
    {
        var svc = Service.Create("local-class-refuse");
        var pool = svc.Pool("main");
        var intSchema = new Schema<int>(IntSchemaId);
        var applyJob = svc.Job("apply", 1, intSchema, intSchema).In(pool).Handler("worker.apply");
        svc.Workflow("one", 1, new Schema<SagaState>(StateSchemaId))
            .Dispatch(
                "reserve",
                applyJob,
                static d => d
                    .Request("coord.req10", RequestTen)
                    .Deadline("coord.dl", FutureDeadline)
                    .OnSuccess("coord.add.reserve", ApplyReserve));

        var compiled = ServiceCompiler.Compile(svc.Build()).Service!;
        var typedApply = new TypedJob<int, int>(applyJob.Key, intSchema, intSchema);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedApply, "worker.apply", (_, input, _) => ValueTask.FromResult(input))
            .Build();
        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits> { ["main"] = new() { Pending = 32, PendingPerTenant = 32, Concurrency = 4 } });
        var runner = new LocalWorkflowRunner(
            compiled,
            new TestContinuationBindings(),
            dispatcher,
            new LocalWorkflowJobs().Bind(typedApply, LocalCompJsonContext.Default.Int32, LocalCompJsonContext.Default.Int32));

        await Assert.That(async () => await runner.RunAsync(
                new VersionedKey("one", 1),
                new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-refused" },
                new SagaState(0, []),
                LocalCompJsonContext.Default.SagaState,
                (PoolWorkClass)99))
            .Throws<ArgumentOutOfRangeException>();
    }

    private static IReadOnlyList<LocalWorkSnapshot> Admitted(LocalDispatcher dispatcher, VersionedKey job) =>
        dispatcher.SearchAdmissions("main", "tenant-a", new LocalWorkQuery(job), null, 0, null, 64, newestFirst: true)!;
}
