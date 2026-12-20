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
    public async Task CompensationRollsBackAndRecoversOneReceiptAcrossDecisionAndGenerationRetries()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), inputs))!;
        var active = (await fixture.ReadRunAsync(run))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var proof = new OutcomeNotification(intent.Address, receipt.WorkId, 1);
        var request = CompensationRequest(proof);
        fixture.ProveEffect(proof);
        await Assert.That((await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request)).Receipt).IsNull();

        var committed = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(9)));
        await Assert.That(committed.Receipt!.Revision).IsEqualTo(proof.Revision);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            fixture.Coordinator.CancelAndCompensateAsync(active.Run, request with { Grants = new HashSet<string>() }));

        fixture.Fault.Cut(ExecutionTransaction.Resume, "workflow-compensation");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.CancelAndCompensateAsync(active.Run, request));
        var rolledBack = (await fixture.ReadRunAsync(run))!;
        await Assert.That(rolledBack.State.GetInt32()).IsEqualTo(0);
        await Assert.That(rolledBack.Revision).IsEqualTo(active.Revision);
        await Assert.That(rolledBack.CurrentInvocation).IsEqualTo(intent.InvocationId);
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.CancellationRequested).IsFalse();
        var counts = await CompensationCountsAsync(fixture);
        await Assert.That(counts.Receipts).IsEqualTo(0);
        await Assert.That(counts.Decisions).IsEqualTo(0);

        var applied = await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request);
        await Assert.That(applied.Applied).IsTrue();
        await Assert.That(applied.Receipt!.DecisionId).IsEqualTo(request.DecisionId);
        await Assert.That(applied.Receipt.Id).IsNotEqualTo(intent.InvocationId);
        await Assert.That(applied.Receipt.Effect).IsEqualTo("fixture-effect");

        var repeat = await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request with { DecisionId = Guid.NewGuid() });
        await Assert.That(repeat.Applied).IsFalse();
        await Assert.That(repeat.Receipt!.Id).IsEqualTo(applied.Receipt.Id);
        var mismatched = await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request with { Proof = proof with { Revision = 2 } });
        await Assert.That(mismatched.Applied).IsFalse();
        await Assert.That(mismatched.Receipt).IsNull();

        var canceled = (await fixture.ReadRunAsync(run))!;
        await Assert.That(canceled.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
        await Assert.That(canceled.State.GetInt32()).IsEqualTo(-9);
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.CancellationRequested).IsTrue();
        await Assert.That((await fixture.Coordinator.ResumeAsync(proof)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, receipt.WorkId, 1)).IsEqualTo(committed.Receipt);

        var replacement = (await fixture.Coordinator.StartAsync(run with { Generation = run.Generation + 1 }, Json(101), inputs))!;
        var oldReceipt = await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request);
        await Assert.That(oldReceipt.Applied).IsFalse();
        await Assert.That(oldReceipt.Receipt!.Id).IsEqualTo(applied.Receipt.Id);
        var current = (await fixture.ReadRunAsync(replacement.Run))!;
        await Assert.That(current.State.GetInt32()).IsEqualTo(101);
        await Assert.That(current.CurrentInvocation).IsEqualTo(replacement.InvocationId);
        await Assert.That((await CompensationCountsAsync(fixture)).Receipts).IsEqualTo(1);
    }

    [Test]
    public async Task CompensationRequiresAPendingVisitMatchingThePinnedJobContract()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, work.WorkId))!;
        var outcome = await fixture.Writer.CompleteAsync(intent.Address, work.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(9)));
        var proof = new OutcomeNotification(intent.Address, work.WorkId, outcome.Receipt!.Revision);
        fixture.ProveEffect(proof);

        var original = (await fixture.ReadVisitAsync(intent.InvocationId))!;
        using (var change = fixture.Documents.LightweightSession())
        {
            change.Store(original with { Visit = original.Visit with { Intent = intent with { InputSchema = "different.input" } } });
            await change.SaveChangesAsync();
        }

        var denied = await fixture.Coordinator.CancelAndCompensateAsync(intent.Run, CompensationRequest(proof));
        await Assert.That(denied.Receipt).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.CurrentInvocation).IsEqualTo(intent.InvocationId);
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.CancellationRequested).IsFalse();
    }

    [Test]
    public async Task NewerGenerationFencesTheFirstCompensationOfItsPriorVisit()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var original = (await fixture.Coordinator.StartAsync(run, Json(1), inputs))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(original.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var outcome = await fixture.Writer.CompleteAsync(original.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(10)));
        var proof = new OutcomeNotification(original.Address, receipt.WorkId, outcome.Receipt!.Revision);
        fixture.ProveEffect(proof);
        var replacement = (await fixture.Coordinator.StartAsync(run with { Generation = run.Generation + 1 }, Json(101), inputs))!;

        var stale = await fixture.Coordinator.CancelAndCompensateAsync(original.Run, CompensationRequest(proof));
        await Assert.That(stale.Applied).IsFalse();
        await Assert.That(stale.Receipt).IsNull();
        await Assert.That((await fixture.ReadVisitAsync(replacement.InvocationId))!.Visit.CancellationRequested).IsFalse();
        await Assert.That((await CompensationCountsAsync(fixture)).Receipts).IsEqualTo(0);
        var current = (await fixture.ReadRunAsync(replacement.Run))!;
        await Assert.That(current.State.GetInt32()).IsEqualTo(101);
    }

    [Test]
    public async Task ChildOwnedSuccessRejectsDirectCompensationAndResumesItsParent()
    {
        await using var fixture = await Fixture.StartAsync(service: CompileChildCompensationWorkflow());
        var parentRun = fixture.NewRun();
        var child = (await fixture.Coordinator.StartAsync(parentRun, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var parent = (await fixture.ReadRunAsync(parentRun))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(child.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(child.Run.Tenant, receipt.WorkId))!;
        var outcome = await fixture.Writer.CompleteAsync(child.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(17)));
        var proof = new OutcomeNotification(child.Address, receipt.WorkId, outcome.Receipt!.Revision);
        fixture.ProveEffect(proof);

        var direct = await fixture.Coordinator.CancelAndCompensateAsync(child.Run, CompensationRequest(proof));
        await Assert.That(direct.Applied).IsFalse();
        await Assert.That(direct.Receipt).IsNull();
        await Assert.That((await fixture.ReadVisitAsync(child.InvocationId))!.Visit.CancellationRequested).IsFalse();
        await Assert.That((await fixture.Coordinator.ResumeAsync(proof)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
        var wake = new DurableChildOutcomeMessage(parent.Run, parent.CursorId!.Value);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(wake)).IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(wake)).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That((await fixture.ReadRunAsync(parentRun))!.State.GetInt32()).IsEqualTo(19);
        await Assert.That((await CompensationCountsAsync(fixture)).Receipts).IsEqualTo(0);
    }

    private static async Task<(int Receipts, int Decisions)> CompensationCountsAsync(Fixture fixture)
    {
        await using var command = fixture.Database.CreateCommand(
            """
            SELECT count(compensation_id)::int, count(DISTINCT decision_id)::int
            FROM bifrost_server.workflow_compensation_receipt WHERE service_schema = $1
            """);
        command.Parameters.AddWithValue(fixture.Documents.SchemaName);
        await using var row = await command.ExecuteReaderAsync();
        await row.ReadAsync();
        return (row.GetInt32(0), row.GetInt32(1));
    }

    private static DurableCompensationRequest CompensationRequest(OutcomeNotification proof) =>
        new(Guid.NewGuid(), "authorized-operator", new HashSet<string> { DurableCoordinator.CompensationGrant }, proof);

    private static CompiledService CompileChildCompensationWorkflow()
    {
        var definition = Service.Create("durable-child-compensation");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var child = definition.Workflow("child", 1, number);
        child.Dispatch("child-work", job, dispatch => dispatch.Request("durable.request", Project)
            .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce),
            policy => policy.Compensate("reverse-write", "durable.compensate", Compensate));
        definition.Workflow("flow", 1, number)
            .Subworkflow("call-child", child, "durable.child.input", ChildInput,
                "durable.child.completion", ChildCompletion, "done")
            .End("done");
        var compilation = ServiceCompiler.Compile(definition.Build());
        return compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
    }
}
