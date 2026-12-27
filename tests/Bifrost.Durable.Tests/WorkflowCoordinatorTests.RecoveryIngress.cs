using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task AuthenticatedWorkflowIngressCommitsItsExactIndependentReceiptWithTheRun()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new SupervisorRevocationAuthority());
        var epoch = await gate.InitializeAsync($"workflow-receipts-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(recovery: new(gate, epoch));
        var run = fixture.NewRun();
        var actor = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "workflow-source" };
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        fixture.Fault.Cut(ExecutionTransaction.Request);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.StartAuthenticatedAsync(actor, run, Json(0), inputs));

        var scope = new RecoveryScope(run.Tenant, run.Scope);
        var failed = (await gate.ReadUnsettledScopeAsync(epoch, scope)).Single();
        await Assert.That(await CountAsync(failed.PermitId, failed.OperationId)).IsEqualTo(0L);

        await fixture.Coordinator.StartAuthenticatedAsync(actor, run, Json(0), inputs);
        await using var committed = control.CreateCommand("""
            SELECT id FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND epoch = $2 AND tenant = $3 AND scope = $4
              AND operation_id = $5 AND mutation = 0 AND disposition = 1
            """);
        committed.Parameters.AddWithValue(epoch.Installation);
        committed.Parameters.AddWithValue(epoch.Value);
        committed.Parameters.AddWithValue(run.Tenant);
        committed.Parameters.AddWithValue(run.Scope);
        committed.Parameters.AddWithValue(failed.OperationId);
        var committedPermit = (Guid)((await committed.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(committedPermit).IsNotEqualTo(failed.PermitId);
        await Assert.That(await CountAsync(committedPermit, failed.OperationId)).IsEqualTo(1L);

        async Task<long> CountAsync(Guid permit, Guid operation)
        {
            await using var receipt = workload.CreateCommand("""
                SELECT count(*) FROM bifrost_allocation.ingress_receipt
                WHERE permit_id = $1 AND operation_id = $2 AND installation = $3 AND epoch = $4 AND tenant = $5 AND scope = $6
                """);
            receipt.Parameters.AddWithValue(permit);
            receipt.Parameters.AddWithValue(operation);
            receipt.Parameters.AddWithValue(epoch.Installation);
            receipt.Parameters.AddWithValue(epoch.Value);
            receipt.Parameters.AddWithValue(run.Tenant);
            receipt.Parameters.AddWithValue(run.Scope);
            return (long)((await receipt.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        }
    }
}
