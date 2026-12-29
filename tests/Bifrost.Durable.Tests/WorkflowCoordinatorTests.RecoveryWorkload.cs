using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Model a lost acknowledgment while preserving the actual workload commit.
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedOutcomeRequiresItsExactReceiptAfterRewind()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var original = await gate.InitializeAsync($"workload-receipts-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(recovery: new(gate, original), dispatcherOnly: true);
        var run = fixture.NewRun();
        var intent = (await fixture.StageDispatchAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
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
        PgParamBuilder.For(uncertain.Parameters)
            .Text(original.Installation)
            .Text(scope.Tenant)
            .Text(scope.Scope)
            .Uuid(intent.InvocationId);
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
        PgParamBuilder.For(corrupt.Parameters).Uuid(permit);
        await Assert.That(await corrupt.ExecuteNonQueryAsync()).IsEqualTo(1);
        var changed = await ReconcileAsync("changed-mutation");
        await Assert.That(changed.Cleared).IsFalse();
        await Assert.That(changed.Reasons).Contains("The restored workload mutation receipt differs from its independent permit.");

        await using var rewind = workload.CreateCommand("""
            DELETE FROM bifrost_allocation.workload_receipt WHERE permit_id = $1
            """);
        PgParamBuilder.For(rewind.Parameters).Uuid(permit);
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
