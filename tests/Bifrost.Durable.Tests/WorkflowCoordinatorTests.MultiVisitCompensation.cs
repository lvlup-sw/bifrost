using System.Collections.Immutable;
using System.Text.Json;

using Marten;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task MultiVisitLoopAndAsyncCompensateJobUnwindsInReverseSequenceWithRetryAndFaultRecovery()
    {
        var compiled = CompileLoopAsyncCompensationWorkflow();
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeMultiVisitBindings);
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        var reserve1 = (await fixture.Coordinator.StartAsync(run, Json(0), inputs))!;
        await Assert.That(reserve1.Node).IsEqualTo("reserve");
        var reserve1Proof = await CompleteDispatchAsync(fixture, reserve1, succeeded: true, resultValue: 10);
        fixture.ProveEffect(reserve1Proof, "reserve-effect-1");

        var resumed1 = await fixture.Coordinator.ResumeAsync(reserve1Proof);
        var reserve2 = resumed1.Mutation!.NextIntent!;
        await Assert.That(reserve2.Node).IsEqualTo("reserve");
        var reserve2Proof = await CompleteDispatchAsync(fixture, reserve2, succeeded: true, resultValue: 20);
        fixture.ProveEffect(reserve2Proof, "reserve-effect-2");

        var resumed2 = await fixture.Coordinator.ResumeAsync(reserve2Proof);
        var charge = resumed2.Mutation!.NextIntent!;
        await Assert.That(charge.Node).IsEqualTo("charge");
        var storedBeforeFailure = (await fixture.ReadRunAsync(run))!;
        await Assert.That(storedBeforeFailure.State.GetInt32()).IsEqualTo(30);
        await Assert.That(storedBeforeFailure.CompletedVisits.Count).IsEqualTo(2);
        await Assert.That(storedBeforeFailure.CompletedVisits[0].Sequence).IsEqualTo(1);
        await Assert.That(storedBeforeFailure.CompletedVisits[1].Sequence).IsEqualTo(2);

        var chargeFailedProof = await CompleteDispatchAsync(fixture, charge, succeeded: false, resultValue: 0);

        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.ResumeAsync(chargeFailedProof));
        var afterCut = (await fixture.ReadRunAsync(run))!;
        await Assert.That(afterCut.Rollback).IsNull();

        var rollbackStarted = await fixture.Coordinator.ResumeAsync(chargeFailedProof);
        await Assert.That(rollbackStarted.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        var undoSeq2Attempt1 = rollbackStarted.Mutation!.NextIntent!;
        await Assert.That(undoSeq2Attempt1.Job).IsEqualTo(new VersionedKey("undo-reserve", 1));
        using (var reqDoc = JsonDocument.Parse(undoSeq2Attempt1.InputBytes.AsMemory()))
        {
            await Assert.That(reqDoc.RootElement.GetInt32()).IsEqualTo(2);
        }

        var undoSeq2Attempt1Failed = await CompleteDispatchAsync(fixture, undoSeq2Attempt1, succeeded: false, resultValue: 0);
        var retryResumed = await fixture.Coordinator.ResumeAsync(undoSeq2Attempt1Failed);
        var undoSeq2Attempt2 = retryResumed.Mutation!.NextIntent!;
        await Assert.That(undoSeq2Attempt2.Job).IsEqualTo(new VersionedKey("undo-reserve", 1));
        await Assert.That(undoSeq2Attempt2.OperationKey).IsNotEqualTo(undoSeq2Attempt1.OperationKey);

        var undoSeq2Succeeded = await CompleteDispatchAsync(fixture, undoSeq2Attempt2, succeeded: true, resultValue: 2);
        var nextCompResumed = await fixture.Coordinator.ResumeAsync(undoSeq2Succeeded);
        var undoSeq1 = nextCompResumed.Mutation!.NextIntent!;
        await Assert.That(undoSeq1.Job).IsEqualTo(new VersionedKey("undo-reserve", 1));
        using (var reqDoc = JsonDocument.Parse(undoSeq1.InputBytes.AsMemory()))
        {
            await Assert.That(reqDoc.RootElement.GetInt32()).IsEqualTo(1);
        }

        var undoSeq1Succeeded = await CompleteDispatchAsync(fixture, undoSeq1, succeeded: true, resultValue: 1);
        var finished = await fixture.Coordinator.ResumeAsync(undoSeq1Succeeded);
        await Assert.That(finished.Mutation!.NextIntent).IsNull();

        var settled = (await fixture.ReadRunAsync(run))!;
        await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(settled.NextNode).IsNull();
        await Assert.That(settled.State.GetInt32()).IsEqualTo(3021);
        await Assert.That(settled.Rollback!.Completed).IsTrue();
        await Assert.That(settled.CompletedVisits.All(v => v.RolledBack)).IsTrue();
    }

    [Test]
    public async Task ParallelForkUnhandledFailureQuiescesInFlightCompensableSiblingAndUnwindsAllCompletedVisitsInReverse()
    {
        var compiled = CompileForkQuiescenceWorkflow();
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            fork: true,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeMultiVisitBindings);
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        var seed = (await fixture.Coordinator.StartAsync(run, Json(5), inputs))!;
        await Assert.That(seed.Node).IsEqualTo("seed");
        var seedProof = await CompleteDispatchAsync(fixture, seed, succeeded: true, resultValue: 10);
        fixture.ProveEffect(seedProof, "seed-effect");
        await fixture.Coordinator.ResumeAsync(seedProof);

        WorkflowForkDocument frame;
        using (var documents = fixture.Documents.QuerySession())
        {
            frame = await documents.Query<WorkflowForkDocument>().SingleAsync();
        }

        var leftArm = frame.Arms.Single(arm => arm.Label == "left-work");
        var rightArm = frame.Arms.Single(arm => arm.Label == "right-work");
        var leftIntent = (await fixture.ReadVisitAsync(leftArm.Invocation!.Value))!.Visit.Intent;
        var rightIntent = (await fixture.ReadVisitAsync(rightArm.Invocation!.Value))!.Visit.Intent;

        var leftReceipt = (await fixture.Dispatcher.AdmitAsync(new(leftIntent.Address))).Receipt!;
        var leftLease = (await fixture.ClaimAsync(run.Tenant, leftReceipt.WorkId))!;

        var rightFailedProof = await CompleteDispatchAsync(fixture, rightIntent, succeeded: false, resultValue: 0);
        var quiescing = await fixture.Coordinator.ResumeAsync(rightFailedProof);
        await Assert.That(quiescing.Mutation!.NextIntent).IsNull();

        var duringQuiescence = (await fixture.ReadRunAsync(run))!;
        await Assert.That(duringQuiescence.Rollback).IsNotNull();
        await Assert.That(duringQuiescence.Rollback!.QuiescingForkId).IsEqualTo(frame.Id);
        await Assert.That(duringQuiescence.TerminalOutcome).IsNull();

        var leftSettled = await fixture.Writer.CompleteAsync(
            leftIntent.Address,
            leftReceipt.WorkId,
            leftLease.LeaseId,
            new(AllocationOutcomeKind.Succeeded),
            new(Schema, Json(100)));
        var leftProof = new OutcomeNotification(leftIntent.Address, leftReceipt.WorkId, leftSettled.Receipt!.Revision);
        fixture.ProveEffect(leftProof, "left-effect");

        var afterQuiescence = await fixture.Coordinator.ResumeAsync(leftProof);
        var compLeft = afterQuiescence.Mutation!.NextIntent!;
        await Assert.That(compLeft.Job).IsEqualTo(new VersionedKey("undo-reserve", 1));
        using (var reqDoc = JsonDocument.Parse(compLeft.InputBytes.AsMemory()))
        {
            await Assert.That(reqDoc.RootElement.GetInt32()).IsEqualTo(2);
        }

        var compLeftProof = await CompleteDispatchAsync(fixture, compLeft, succeeded: true, resultValue: 2);
        var afterCompLeft = await fixture.Coordinator.ResumeAsync(compLeftProof);
        var compSeed = afterCompLeft.Mutation!.NextIntent!;
        await Assert.That(compSeed.Job).IsEqualTo(new VersionedKey("undo-reserve", 1));
        using (var reqDoc = JsonDocument.Parse(compSeed.InputBytes.AsMemory()))
        {
            await Assert.That(reqDoc.RootElement.GetInt32()).IsEqualTo(1);
        }

        var compSeedProof = await CompleteDispatchAsync(fixture, compSeed, succeeded: true, resultValue: 1);
        var completed = await fixture.Coordinator.ResumeAsync(compSeedProof);
        await Assert.That(completed.Mutation!.NextIntent).IsNull();

        var settled = (await fixture.ReadRunAsync(run))!;
        await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(settled.Rollback!.QuiescingForkId).IsNull();
        await Assert.That(settled.Rollback.Completed).IsTrue();
        await Assert.That(settled.CompletedVisits.Count).IsEqualTo(2);
        await Assert.That(settled.CompletedVisits.All(v => v.RolledBack)).IsTrue();
        await Assert.That(settled.State.GetInt32()).IsEqualTo(1521);
    }

    [Test]
    public async Task OperatorRollbackWorkflowEnforcesGrantCancelsActiveVisitSkipsUnappliedVisitsAndIsIdempotent()
    {
        var compiled = CompileThreeStepRollbackWorkflow();
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeMultiVisitBindings);
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        var step1 = (await fixture.Coordinator.StartAsync(run, Json(0), inputs))!;
        var step1Proof = await CompleteDispatchAsync(fixture, step1, succeeded: true, resultValue: 10);
        fixture.ProveEffect(step1Proof, "step1-applied");

        var step2 = (await fixture.Coordinator.ResumeAsync(step1Proof)).Mutation!.NextIntent!;
        var step2UnprovedProof = await CompleteDispatchAsync(fixture, step2, succeeded: true, resultValue: 20);

        var step3 = (await fixture.Coordinator.ResumeAsync(step2UnprovedProof)).Mutation!.NextIntent!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(step3.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);

        var activeRun = (await fixture.ReadRunAsync(run))!;
        await Assert.That(activeRun.CompletedVisits.Count).IsEqualTo(1);
        await Assert.That(activeRun.CompletedVisits[0].Node).IsEqualTo("step-1");
        await Assert.That(activeRun.CompletedVisits[0].EffectId).IsEqualTo("step1-applied");

        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            fixture.Coordinator.RollbackWorkflowAsync(
                activeRun.Run,
                new(Guid.NewGuid(), "operator", new HashSet<string>(), "missing grant")));

        var decisionId = Guid.NewGuid();
        var grants = new HashSet<string> { DurableCoordinator.CompensationGrant };
        var rollback = await fixture.Coordinator.RollbackWorkflowAsync(
            activeRun.Run,
            new(decisionId, "operator", grants, "abort order"));
        await Assert.That(rollback.Accepted).IsTrue();
        await Assert.That(rollback.NextCompensationIntent).IsNotNull();
        await Assert.That((await fixture.ReadVisitAsync(step3.InvocationId))!.Visit.CancellationRequested).IsTrue();

        var replay = await fixture.Coordinator.RollbackWorkflowAsync(
            activeRun.Run,
            new(decisionId, "operator", grants, "abort order"));
        await Assert.That(replay.Accepted).IsFalse();
        await Assert.That(replay.NextCompensationIntent).IsNull();
        await Assert.That(replay.Rollback!.RollbackId).IsEqualTo(rollback.Rollback!.RollbackId);

        var compStep1 = rollback.NextCompensationIntent!;
        var compProof = await CompleteDispatchAsync(fixture, compStep1, succeeded: true, resultValue: 1);
        var finished = await fixture.Coordinator.ResumeAsync(compProof);
        await Assert.That(finished.Mutation!.NextIntent).IsNull();

        var settled = (await fixture.ReadRunAsync(run))!;
        await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
        await Assert.That(settled.Rollback!.Completed).IsTrue();
        await Assert.That(settled.CompletedVisits.Count).IsEqualTo(1);
        await Assert.That(settled.CompletedVisits[0].RolledBack).IsTrue();
        await Assert.That(settled.State.GetInt32()).IsEqualTo(301);
    }

    private static async Task<OutcomeNotification> CompleteDispatchAsync(
        Fixture fixture,
        DispatchIntent intent,
        bool succeeded,
        int resultValue)
    {
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(intent.Run.Tenant, receipt.WorkId))!;
        var outcome = succeeded
            ? new AllocationOutcome(AllocationOutcomeKind.Succeeded)
            : new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "simulated failure");
        var payload = succeeded ? new DurableTypedResult(Schema, Json(resultValue)) : null;
        var committed = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome, payload);
        return new OutcomeNotification(intent.Address, receipt.WorkId, committed.Receipt!.Revision);
    }

    private static JsonElement InvokeMultiVisitBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "mv.request" => args[0],
            "mv.deadline" => context.Facts,
            "mv.add" => Json(args[0].GetInt32() + args[1].GetInt32()),
            "mv.loop.guard" => JsonSerializer.SerializeToElement(args[0].GetInt32() < 30),
            "mv.comp.request" => Json(args[1].GetProperty("sequence").GetInt32()),
            "mv.comp.deadline" => context.Facts,
            "mv.comp.apply" => Json((args[0].GetInt32() * 10) + args[1].GetInt32()),
            "mv.merge" => args[0],
            _ => throw new InvalidOperationException($"Unknown multi-visit fixture binding {binding.Id}."),
        };

    private static int MvIdentity(int state) => state;

    private static DateTimeOffset MvEpoch(int _) => DateTimeOffset.UnixEpoch;

    private static int MvAdd(int state, int delta) => state + delta;

    private static bool MvUnderThirty(int state) => state < 30;

    private static int MvCompRequest(int _, CompensationContext context) => (int)context.Sequence;

    private static DateTimeOffset MvCompEpoch(int _, CompensationContext __) => DateTimeOffset.UnixEpoch;

    private static int MvCompApply(int state, int sequence) => (state * 10) + sequence;

    private static int MvMerge(int seed, ImmutableArray<JoinedWorkflowArm<int>> _) => seed;

    private static CompiledService CompileLoopAsyncCompensationWorkflow()
    {
        var definition = Service.Create("durable-multivisit-loop");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical").PerTenantConcurrency(4);
        var forward = definition.Job("execute", 1, number, number).In(pool).Handler("mv.execute");
        var undo = definition.Job("undo-reserve", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("mv.undo");

        definition.Workflow("flow", 1, number)
            .Loop("reserve-loop", 4, "mv.loop.guard", MvUnderThirty, "reserve", "charge")
            .Dispatch(
                "reserve",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "reserve-loop"),
                policy => policy.CompensateJob(
                    "undo-reserve-step",
                    undo,
                    "mv.comp.request",
                    MvCompRequest,
                    onSuccessBinding: "mv.comp.apply",
                    onSuccess: MvCompApply,
                    deadlineBinding: "mv.comp.deadline",
                    deadline: MvCompEpoch,
                    retry: new RetryPolicy(2, TimeSpan.Zero)))
            .Dispatch(
                "charge",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "done"))
            .End("done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static CompiledService CompileForkQuiescenceWorkflow()
    {
        var definition = Service.Create("durable-multivisit-fork");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical").PerTenantConcurrency(4);
        var forward = definition.Job("execute", 1, number, number).In(pool).Handler("mv.execute");
        var undo = definition.Job("undo-reserve", 1, number, number).In(pool).Handler("mv.undo");

        definition.Workflow("flow", 1, number)
            .Dispatch(
                "seed",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "split"),
                policy => policy.CompensateJob(
                    "undo-seed",
                    undo,
                    "mv.comp.request",
                    MvCompRequest,
                    onSuccessBinding: "mv.comp.apply",
                    onSuccess: MvCompApply,
                    deadlineBinding: "mv.comp.deadline",
                    deadline: MvCompEpoch))
            .Fork("split", "left-work", "right-work")
            .Dispatch(
                "left-work",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "left-after"),
                policy => policy.CompensateJob(
                    "undo-left",
                    undo,
                    "mv.comp.request",
                    MvCompRequest,
                    onSuccessBinding: "mv.comp.apply",
                    onSuccess: MvCompApply,
                    deadlineBinding: "mv.comp.deadline",
                    deadline: MvCompEpoch))
            .Dispatch(
                "left-after",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "join"))
            .Dispatch(
                "right-work",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "join"))
            .JoinAll("join", "done", "mv.merge", MvMerge, "left-after", "right-work")
            .End("done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static CompiledService CompileThreeStepRollbackWorkflow()
    {
        var definition = Service.Create("durable-multivisit-rollback");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical").PerTenantConcurrency(4);
        var forward = definition.Job("execute", 1, number, number).In(pool).Handler("mv.execute");
        var undo = definition.Job("undo-reserve", 1, number, number).In(pool).Handler("mv.undo");

        definition.Workflow("flow", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "step-2"),
                policy => policy.CompensateJob(
                    "undo-step-1",
                    undo,
                    "mv.comp.request",
                    MvCompRequest,
                    onSuccessBinding: "mv.comp.apply",
                    onSuccess: MvCompApply,
                    deadlineBinding: "mv.comp.deadline",
                    deadline: MvCompEpoch))
            .Dispatch(
                "step-2",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "step-3"),
                policy => policy.CompensateJob(
                    "undo-step-2",
                    undo,
                    "mv.comp.request",
                    MvCompRequest,
                    onSuccessBinding: "mv.comp.apply",
                    onSuccess: MvCompApply,
                    deadlineBinding: "mv.comp.deadline",
                    deadline: MvCompEpoch))
            .Dispatch(
                "step-3",
                forward,
                d => d
                    .Request("mv.request", MvIdentity)
                    .Deadline("mv.deadline", MvEpoch)
                    .OnSuccess("mv.add", MvAdd, "done"))
            .End("done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }
}
