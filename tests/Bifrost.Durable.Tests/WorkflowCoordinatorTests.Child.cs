using System.Text.Json;

using Marten;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task DurableChildCallSurvivesRollbackAndSelectsOneParentContinuation()
    {
        await using var fixture = await Fixture.StartAsync(service: CompileChildWorkflow());
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "original-actor" };
        fixture.Fault.Cut(ExecutionTransaction.Request, "workflow-child-start");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2), inputs));
        using (var documents = fixture.Documents.QuerySession())
        {
            await Assert.That(await documents.Query<WorkflowRunDocument>().CountAsync()).IsEqualTo(0);
            await Assert.That(await documents.Query<WorkflowChildCallDocument>().CountAsync()).IsEqualTo(0);
        }

        var childIntent = (await fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2), inputs))!;
        var replay = (await fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2), inputs))!;
        await Assert.That(replay.InvocationId).IsEqualTo(childIntent.InvocationId);
        await Assert.That(replay.OperationKey).IsEqualTo(childIntent.OperationKey);
        await Assert.That(replay.AdmissionDeadline).IsEqualTo(childIntent.AdmissionDeadline);
        await Assert.ThrowsAsync<WorkflowStartConflictException>(() =>
            fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(3), inputs));
        await Assert.ThrowsAsync<ArgumentException>(() => fixture.Coordinator.StartAsync(childIntent.Run, Json(3), inputs));

        var parent = (await fixture.ReadRunAsync(run))!;
        var child = (await fixture.ReadRunAsync(childIntent.Run))!;
        await Assert.That(child.IngressActor).IsEqualTo(principal.ActorId);
        await Assert.That(child.Run.Tenant).IsEqualTo(parent.Run.Tenant);
        await Assert.That(child.Run.Scope).IsNotEqualTo(parent.Run.Scope);
        await Assert.That(child.Run.ActivationId).IsEqualTo(parent.Run.ActivationId);
        await Assert.That(child.ActivationManifest).IsEqualTo(parent.ActivationManifest);
        await Assert.That(child.Inputs).IsEqualTo(inputs);
        await Assert.That(child.InitialState).IsEqualTo(string.Empty);
        using (var checkDocs = fixture.Documents.QuerySession())
        {
            var childSeed = await checkDocs.LoadAsync<WorkflowRunSeedDocument>(child.Id);
            await Assert.That(childSeed).IsNotNull();
            await Assert.That(childSeed!.InitialState.GetRawText()).IsEqualTo("12");
        }

        await Assert.That(child.ParentCallId).IsEqualTo(parent.CursorId);
        var wake = new DurableChildOutcomeMessage(parent.Run, parent.CursorId!.Value);
        var forged = wake with { Parent = parent.Run with { Tenant = "other-tenant" } };
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(forged)).IsEqualTo(ContinuationDisposition.Reconcile);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(wake)).IsEqualTo(ContinuationDisposition.Reconcile);

        var receipt = (await fixture.Dispatcher.AdmitAsync(new(childIntent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(childIntent.Run.Tenant, receipt.WorkId))!;
        var outcome = await fixture.Writer.CompleteAsync(childIntent.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(17)));
        var notice = new OutcomeNotification(childIntent.Address, receipt.WorkId, outcome.Receipt!.Revision);

        fixture.Fault.Cut(ExecutionTransaction.Resume, "workflow-child-result");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.ResumeAsync(notice));
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(wake)).IsEqualTo(ContinuationDisposition.Reconcile);
        await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);

        fixture.Fault.Cut(ExecutionTransaction.Resume, "workflow-child-continuation");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.ResumeChildAsync(wake));
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);
        var replayedWakes = await Task.WhenAll(fixture.Coordinator.ResumeChildAsync(wake), fixture.Coordinator.ResumeChildAsync(wake));
        await Assert.That(replayedWakes).IsEquivalentTo([ContinuationDisposition.Selected, ContinuationDisposition.Ignored]);
        var resumed = (await fixture.ReadRunAsync(run))!;
        await Assert.That(resumed.Revision).IsEqualTo(2L);
        await Assert.That(resumed.State.GetInt32()).IsEqualTo(19);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        var successor = (await fixture.ReadVisitAsync(resumed.CurrentInvocation!.Value))!.Visit.Intent;
        using var request = JsonDocument.Parse(successor.InputBytes.AsMemory());
        await Assert.That(request.RootElement.GetInt32()).IsEqualTo(19);
        await Assert.That(successor.AdmissionDeadline).IsEqualTo(childIntent.AdmissionDeadline);
    }

    [Test]
    public async Task ChildApprovalCompletesThroughTheNormalCoordinatorInbox()
    {
        await using var fixture = await Fixture.StartAsync(listen: true, service: CompileChildWorkflow(approval: true));
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await Assert.That(await fixture.Coordinator.StartAsync(run, Json(4), inputs)).IsNull();
        var parent = (await fixture.ReadRunAsync(run))!;
        using var documents = fixture.Documents.QuerySession();
        var call = (await documents.LoadAsync<WorkflowChildCallDocument>(parent.CursorId!.Value))!;
        var child = (await fixture.ReadRunAsync(call.Child))!;
        using var noGrants = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => fixture.Coordinator.DecideApprovalAsync(call.Child, child.CursorId!.Value,
            new(Guid.NewGuid(), "operator", true, new HashSet<string>()), noGrants.Token));
        var approved = await fixture.Coordinator.DecideApprovalAsync(call.Child, child.CursorId!.Value,
            new(Guid.NewGuid(), "operator", true, new HashSet<string> { "review.accept" }));
        await Assert.That(approved.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);
        var next = await fixture.WaitForAsync("child terminal continuation delivery", async () => (await fixture.ReadRunAsync(run))?.CurrentInvocation);
        var resumed = (await fixture.ReadRunAsync(run))!;
        await Assert.That(resumed.State.GetInt32()).IsEqualTo(18);
        await Assert.That(resumed.FirstInvocation).IsEqualTo(next);
        await Assert.That((await fixture.ReadVisitAsync(next))!.Visit.Intent.Node).IsEqualTo("after-child");
        var retried = await fixture.Coordinator.StartAsync(run, Json(4), inputs);
        await Assert.That(retried?.InvocationId).IsEqualTo(next);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(new(parent.Run, call.Id))).IsEqualTo(ContinuationDisposition.Ignored);
    }

    [Test]
    public async Task ChildResultDoesNotAdvanceASupersededParent()
    {
        await using var fixture = await Fixture.StartAsync(service: CompileChildWorkflow(approval: true));
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.Coordinator.StartAsync(run, Json(1), inputs);
        var parent = (await fixture.ReadRunAsync(run))!;
        using var documents = fixture.Documents.QuerySession();
        var call = (await documents.LoadAsync<WorkflowChildCallDocument>(parent.CursorId!.Value))!;
        var child = (await fixture.ReadRunAsync(call.Child))!;
        await fixture.Coordinator.StartAsync(run with { Generation = run.Generation + 1 }, Json(9), inputs);

        var decided = await fixture.Coordinator.DecideApprovalAsync(call.Child, child.CursorId!.Value,
            new(Guid.NewGuid(), "operator", true, new HashSet<string> { "review.accept" }));
        await Assert.That(decided.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(new(parent.Run, call.Id))).IsEqualTo(ContinuationDisposition.Superseded);
        var old = (await documents.LoadAsync<WorkflowRunDocument>(parent.Id))!;
        var replacement = (await documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run with { Generation = run.Generation + 1 })))!;
        await Assert.That(old.Revision).IsEqualTo(1L);
        await Assert.That(replacement.Revision).IsEqualTo(1L);
        await Assert.That(replacement.CursorId).IsNotEqualTo(old.CursorId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedChildStartRecordsTheIndependentChildScopeAndWorkloadReceipt()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"child-permits-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(service: CompileChildWorkflow(), recovery: new(gate, epoch));
        var run = fixture.NewRun();
        var child = (await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var parent = (await fixture.ReadRunAsync(run))!;

        await using var observed = control.CreateCommand("""
            SELECT id FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND tenant = $2 AND scope = $3 AND operation_id = $4
              AND mutation = 2 AND workload_receipt AND disposition = 1
            """);
        observed.Parameters.AddWithValue(epoch.Installation);
        observed.Parameters.AddWithValue(run.Tenant);
        observed.Parameters.AddWithValue(child.Run.Scope);
        observed.Parameters.AddWithValue(parent.CursorId!.Value);
        var verifiedPermit = await observed.ExecuteScalarAsync();
        await Assert.That(verifiedPermit).IsNotNull();
        var permit = (Guid)verifiedPermit!;

        await using var retained = workload.CreateCommand("""
            SELECT scope FROM bifrost_allocation.workload_receipt WHERE permit_id = $1 AND operation_id = $2
            """);
        retained.Parameters.AddWithValue(permit);
        retained.Parameters.AddWithValue(parent.CursorId.Value);
        await Assert.That((string?)await retained.ExecuteScalarAsync()).IsEqualTo(child.Run.Scope);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedChildResumeUsesTheSavedParentForItsIndependentPermit()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"child-resume-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(service: CompileChildWorkflow(approval: true), recovery: new(gate, epoch));
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var parent = (await fixture.ReadRunAsync(run))!;
        using var documents = fixture.Documents.QuerySession();
        var call = (await documents.LoadAsync<WorkflowChildCallDocument>(parent.CursorId!.Value))!;
        var child = (await fixture.ReadRunAsync(call.Child))!;
        var decided = await fixture.Coordinator.DecideApprovalAsync(call.Child, child.CursorId!.Value,
            new(Guid.NewGuid(), "operator", true, new HashSet<string> { "review.accept" }));
        await Assert.That(decided.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);

        var foreign = parent.Run with { Tenant = "unrelated-tenant", Scope = "unrelated-parent" };
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(new(foreign, call.Id)))
            .IsEqualTo(ContinuationDisposition.Reconcile);
        await Assert.That(await CountPermitsAsync(foreign, false)).IsEqualTo(0L);
        await Assert.That(await CountPermitsAsync(parent.Run, false)).IsEqualTo(0L);

        await Assert.That(await fixture.Coordinator.ResumeChildAsync(new(parent.Run, call.Id)))
            .IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That(await CountPermitsAsync(parent.Run, true)).IsEqualTo(1L);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);

        async Task<long> CountPermitsAsync(WorkflowRunIdentity target, bool committedOnly)
        {
            await using var query = control.CreateCommand("""
                SELECT count(*) FROM bifrost_recovery_control.permit
                WHERE installation = $1 AND tenant = $2 AND scope = $3 AND operation_id = $4
                  AND mutation = 2 AND workload_receipt AND (NOT $5 OR disposition = 1)
                """);
            query.Parameters.AddWithValue(epoch.Installation);
            query.Parameters.AddWithValue(target.Tenant);
            query.Parameters.AddWithValue(target.Scope);
            query.Parameters.AddWithValue(call.Id);
            query.Parameters.AddWithValue(committedOnly);
            return (long)(await query.ExecuteScalarAsync())!;
        }
    }

    private static CompiledService CompileChildWorkflow(bool approval = false, TimeSpan? delay = null)
    {
        var definition = Service.Create("durable-child-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var child = definition.Workflow("child", 1, number);
        if (approval)
        {
            child.Approval("approve-child", "review.accept", "done", "done").End("done");
        }
        else
        {
            child.Dispatch("child-work", job, dispatch => dispatch.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce));
        }

        var parent = definition.Workflow("flow", 1, number);
        if (delay is { } duration)
        {
            parent.Sleep("defer-child", duration, "call-child");
        }

        parent.Subworkflow("call-child", child, "durable.child.input", ChildInput,
                "durable.child.completion", ChildCompletion, "after-child")
            .Dispatch("after-child", job, dispatch => dispatch.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce));
        var compilation = ServiceCompiler.Compile(definition.Build());
        return compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
    }

    private static int ChildInput(int parent) => parent + 10;

    private static int ChildCompletion(int parent, int child) => parent + child;
}
