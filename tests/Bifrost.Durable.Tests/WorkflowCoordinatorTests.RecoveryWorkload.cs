using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ManualKernelOverloadRecoversOnlyTheOriginalAdmissionAndRejectsExpiry()
    {
        await using var fixture = await Fixture.StartAsync(
            useWorkflowKernel: true, pending: new WorkflowPendingLimits { Pool = 2, PerTenant = 1 });
        var reader = fixture.Services.GetRequiredService<DurableWorkflowRunReader>();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), inputs))!;
        var parked = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), inputs))!;
        var expired = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(3), inputs))!;
        var grants = new HashSet<string> { DurableCoordinator.RecoverPendingGrant };
        await Assert.That(await fixture.CountIntentsAsync(parked.Run)).IsEqualTo(0L);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(parked.Address))).Status)
            .IsEqualTo(AdmissionStatus.PendingOverloaded);
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(parked.Run, parked.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.Full);
        await Assert.That(await fixture.CountIntentsAsync(parked.Run)).IsEqualTo(0L);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(first.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);
        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            UPDATE bifrost_server.workflow_admission_hold
            SET parked_at = clock_timestamp() - interval '1 day'
            WHERE tenant = $1 AND invocation_id = $2
            """, expired.Run.Tenant, expired.InvocationId);
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(expired.Run, expired.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.Expired);
        await Assert.That(await fixture.CountIntentsAsync(expired.Run)).IsEqualTo(0L);

        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(parked.Run, parked.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.Queued);
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(parked.Run, parked.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.AlreadyQueued);
        await Assert.That(await fixture.CountIntentsAsync(parked.Run)).IsEqualTo(1L);
        var retained = (await reader.ReadDispatchAsync(parked.Run.Tenant, parked.InvocationId))!.Intent;
        await Assert.That(retained.Address).IsEqualTo(parked.Address);
        await Assert.That(retained.OperationKey).IsEqualTo(parked.OperationKey);
        await Assert.That(retained.AdmissionDeadline).IsEqualTo(parked.AdmissionDeadline);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task RequeuedPendingAdmissionRecordsItsOriginalScopeAsAWorkflowWrite()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"pending-recovery-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits { Pool = 2, PerTenant = 1 }, recovery: new(gate, epoch));
        var input = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var available = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), input))!;
        var overloaded = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), input))!;
        await Assert.That(await fixture.CountIntentsAsync(overloaded.Run)).IsEqualTo(0L);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(available.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);

        var grants = new HashSet<string> { DurableCoordinator.RecoverPendingGrant };
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(overloaded.Run, overloaded.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.Queued);
        await Assert.That(await fixture.CountIntentsAsync(overloaded.Run)).IsEqualTo(1L);
        var retained = (await fixture.ReadVisitAsync(overloaded.InvocationId))!.Visit.Intent;
        await Assert.That(retained.OperationKey).IsEqualTo(overloaded.OperationKey);
        await Assert.That(retained.AdmissionDeadline).IsEqualTo(overloaded.AdmissionDeadline);

        await using var permit = control.CreateCommand("""
            SELECT id, mutation FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND tenant = $2 AND scope = $3 AND operation_id = $4
              AND workload_receipt AND disposition = 1
            """);
        permit.Parameters.AddWithValue(epoch.Installation);
        permit.Parameters.AddWithValue(overloaded.Run.Tenant);
        permit.Parameters.AddWithValue(overloaded.Run.Scope);
        permit.Parameters.AddWithValue(overloaded.InvocationId);
        Guid permitId;
        await using (var row = await permit.ExecuteReaderAsync())
        {
            await Assert.That(await row.ReadAsync()).IsTrue();
            permitId = row.GetGuid(0);
            await Assert.That(row.GetInt16(1)).IsEqualTo((short)RecoveryMutation.WorkflowWrite);
            await Assert.That(await row.ReadAsync()).IsFalse();
        }

        await using var receipt = workload.CreateCommand("""
            SELECT operation_id FROM bifrost_allocation.workload_receipt
            WHERE permit_id = $1 AND tenant = $2 AND scope = $3 AND mutation = 2
            """);
        receipt.Parameters.AddWithValue(permitId);
        receipt.Parameters.AddWithValue(overloaded.Run.Tenant);
        receipt.Parameters.AddWithValue(overloaded.Run.Scope);
        await Assert.That(await receipt.ExecuteScalarAsync()).IsEqualTo(overloaded.InvocationId);
    }

    // Model a lost acknowledgment while preserving the actual workload commit.
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedOutcomeRequiresItsExactReceiptAfterRewind()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var original = await gate.InitializeAsync($"workload-receipts-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(recovery: new(gate, original));
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var admission = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, admission.WorkId))!;
        var scope = new RecoveryScope(run.Tenant, run.Scope);
        var restore = await ControlTimeAsync();

        var outcome = await fixture.Writer.CompleteAsync(intent.Address, admission.WorkId, lease.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded), new DurableTypedResult(Schema, Json(17)));
        await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);

        await using var uncertain = control.CreateCommand("""
            UPDATE bifrost_recovery_control.permit SET disposition = 3
            WHERE installation = $1 AND tenant = $2 AND scope = $3 AND operation_id = $4
              AND mutation = 2 AND workload_receipt AND disposition = 1
            RETURNING id
            """);
        uncertain.Parameters.AddWithValue(original.Installation);
        uncertain.Parameters.AddWithValue(scope.Tenant);
        uncertain.Parameters.AddWithValue(scope.Scope);
        uncertain.Parameters.AddWithValue(intent.InvocationId);
        var permit = (Guid)(await uncertain.ExecuteScalarAsync())!;

        await gate.PauseClaimsAsync(original);
        const string restorePoint = "protected-outcome-restore";
        var current = await gate.FenceAsync(new(original, "effect-revoked", restorePoint, restore));
        var retained = await ReconcileAsync("retained");
        await Assert.That(retained.Cleared).IsTrue();
        await Assert.That(await gate.ReadUnsettledScopeAsync(current, scope)).IsEmpty();

        await using var corrupt = workload.CreateCommand("""
            UPDATE bifrost_allocation.workload_receipt SET mutation = 1 WHERE permit_id = $1
            """);
        corrupt.Parameters.AddWithValue(permit);
        await Assert.That(await corrupt.ExecuteNonQueryAsync()).IsEqualTo(1);
        var changed = await ReconcileAsync("changed-mutation");
        await Assert.That(changed.Cleared).IsFalse();
        await Assert.That(changed.Reasons).Contains("The restored workload mutation receipt differs from its independent permit.");

        await using var rewind = workload.CreateCommand("""
            DELETE FROM bifrost_allocation.workload_receipt WHERE permit_id = $1
            """);
        rewind.Parameters.AddWithValue(permit);
        await Assert.That(await rewind.ExecuteNonQueryAsync()).IsEqualTo(1);

        var missing = await ReconcileAsync("missing");
        await Assert.That(missing.Cleared).IsFalse();
        var claimedMatch = await ReconcileAsync("claimed", new RecoveryMutationEvidence(intent.InvocationId,
            "provider-claims-match", RecoveryEvidenceDisposition.Applied, true, permit, RecoveryMutation.WorkflowWrite));
        await Assert.That(claimedMatch.Cleared).IsFalse();
        await Assert.That(claimedMatch.Reasons).Contains("An acknowledged workload mutation permit has no exact receipt in the restored workload.");

        async Task<DateTimeOffset> ControlTimeAsync()
        {
            await using var clock = control.CreateCommand("SELECT clock_timestamp()");
            return new((DateTime)(await clock.ExecuteScalarAsync())!);
        }

        async Task<RecoveryScopeReconciliation> ReconcileAsync(string id, params RecoveryMutationEvidence[] mutations)
        {
            var through = await ControlTimeAsync();
            return await gate.ReconcileScopeAsync(current, scope, new EffectReconciliationAuthority(new(
                current, scope, id, restorePoint, restore, through,
                [], [new("ingress", restore, through, true), new("workload", restore, through, true)], mutations, [])));
        }
    }
}
