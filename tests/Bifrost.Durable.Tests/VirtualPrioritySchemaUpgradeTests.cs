using System.Data;
using System.Diagnostics;

using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Schema;

namespace Bifrost.Durable.Tests;

public sealed class VirtualPrioritySchemaUpgradeTests
{
    private const string Ef14Connection = "SCHEMA_TEST_EF14_CONNECTION";
    private const string CurrentConnection = "SCHEMA_TEST_HANDOVER_CURRENT_CONNECTION";

    // Seed the historical grant and journal in the EF14 schema before the current allocator opens it.
    [Test]
    [InstalledUpgradeFixture(Ef14Connection)]
    public async Task PopulatedEf14HandsOverPendingWorkReceiptAndLiveLeaseToEf15()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        string connectionString = Environment.GetEnvironmentVariable(Ef14Connection)!;
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, ct);
        var connection = connectionScope.Connection;
        var allocator = new PostgresAllocator();
        var work = Guid.NewGuid();
        var invocation = Guid.NewGuid();
        AllocationReceipt before;
        var leaseId = Guid.NewGuid();
        await using (var old = await connection.BeginTransactionAsync(ct))
        {
            await using var seed = new NpgsqlCommand("""
                INSERT INTO bifrost_allocation.generation VALUES ('old-tenant','handover',1);
                INSERT INTO bifrost_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity) VALUES ('old-pool',64,16);
                """, connection, old);
            await seed.ExecuteNonQueryAsync(ct);
            await using var pending = new NpgsqlCommand("""
                INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline)
                VALUES ('old-tenant',$1,'handover',1,'old-pool','pending',decode(repeat('aa',32),'hex'),'pending',now()+interval '1 hour')
                """, connection, old);
            PgParamBuilder.For(pending.Parameters).Uuid(invocation);
            await pending.ExecuteNonQueryAsync(ct);
            await using var queue = new NpgsqlCommand("""
                INSERT INTO bifrost_allocation.workflow_pending(tenant,invocation_id,pool,priority)
                VALUES ('old-tenant',$1,'old-pool',17)
                """, connection, old);
            PgParamBuilder.For(queue.Parameters).Uuid(invocation);
            await queue.ExecuteNonQueryAsync(ct);
            await using var admitted = new NpgsqlCommand("""
                INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline,work_id,admitted_at)
                VALUES ('old-tenant',$1,'handover',1,'old-pool','accepted',decode(repeat('ab',32),'hex'),'original',now()+interval '1 hour',$2,now())
                """, connection, old);
            PgParamBuilder.For(admitted.Parameters)
                .Uuid(Guid.NewGuid())
                .Uuid(work);
            await admitted.ExecuteNonQueryAsync(ct);
            before = (await allocator.FindReceiptAsync(old, "old-tenant", "handover", "old-pool", "accepted", ct))!;
            await using var grant = new NpgsqlCommand("""
                WITH tick AS (SELECT clock_timestamp() AS at), claimed AS (
                    UPDATE bifrost_allocation.intent SET lease_id=$2, lease_expires_at=tick.at+interval '5 minutes' FROM tick
                    WHERE tenant='old-tenant' AND work_id=$1 RETURNING tick.at)
                INSERT INTO bifrost_allocation.attempt_event(tenant,work_id,sequence,attempt,kind,recorded_at,lease_fingerprint)
                SELECT 'old-tenant',$1,1,1,1,at,sha256(uuid_send($2)) FROM claimed
                """, connection, old);
            PgParamBuilder.For(grant.Parameters)
                .Uuid(work)
                .Uuid(leaseId);
            await Assert.That(await grant.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
            await FencedCommit.CommitOnceAsync(old, ct);
        }

        await connection.CloseAsync();
        NpgsqlConnection.ClearPool(connection);
        await Assert.That(await ApplyAllocatorAsync(connectionString, "20261204000015_VirtualPriority", ct)).IsEqualTo(0);
        await connection.OpenAsync(ct);

        await using (var handover = await connection.BeginTransactionAsync(ct))
        {
            await using var verify = new NpgsqlCommand("""
                SELECT pending.priority=17 AND pending.virtual_time IS NULL AND pool.virtual_policy IS NULL
                    AND i.payload='pending' AND i.work_id IS NULL
                    AND EXISTS (SELECT 1 FROM bifrost_allocation.intent leased WHERE leased.work_id=$2 AND leased.lease_id=$3)
                FROM bifrost_allocation.workflow_pending pending
                JOIN bifrost_allocation.pool pool USING (pool)
                JOIN bifrost_allocation.intent i USING (tenant,invocation_id)
                WHERE pending.invocation_id=$1
                """, connection, handover);
            PgParamBuilder.For(verify.Parameters)
                .Uuid(invocation)
                .Uuid(work)
                .Uuid(leaseId);
            await Assert.That(await verify.ExecuteScalarAsync(ct) is true).IsTrue();
            await Assert.That(await allocator.FindReceiptAsync(handover, "old-tenant", "handover", "old-pool", "accepted", ct)).IsEqualTo(before);
        }
    }

    // The current allocator writes only to a current store, so the matrix migrates the EF15 handover forward first.
    [Test]
    [InstalledUpgradeFixture(CurrentConnection)]
    public async Task HandedOverEf14LeaseCompletesOnlyWithItsOwnLeaseOnTheCurrentStore()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Environment.GetEnvironmentVariable(CurrentConnection)!, ct);
        var connection = connectionScope.Connection;
        var allocator = new PostgresAllocator();
        await using var current = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
        await Assert.That((await SchemaMigrator.PlanAsync("allocator", current, ct)).State).IsEqualTo("current");
        await using var handedOver = new NpgsqlCommand("""
            SELECT work_id, lease_id FROM bifrost_allocation.intent
            WHERE tenant='old-tenant' AND operation_key='accepted' AND lease_id IS NOT NULL
            """, connection, current);
        Guid work;
        Guid leaseId;
        await using (var row = await handedOver.ExecuteReaderAsync(ct))
        {
            await Assert.That(await row.ReadAsync(ct)).IsTrue();
            work = row.GetGuid(0);
            leaseId = row.GetGuid(1);
        }

        var stale = await allocator.CompleteAsync(current, "old-tenant", work, Guid.NewGuid(), new(AllocationOutcomeKind.Succeeded, ResultReference: "retained-result"), ct);
        await Assert.That(stale.Status == OutcomeStatus.Applied).IsFalse();
        var complete = await allocator.CompleteAsync(current, "old-tenant", work, leaseId, new(AllocationOutcomeKind.Succeeded, ResultReference: "retained-result"), ct);
        await Assert.That(complete.Status).IsEqualTo(OutcomeStatus.Applied);
        await FencedCommit.CommitOnceAsync(current, ct);
    }

    /// <summary>Runs the installed schema tool, which owns migration, rather than the runtime under test.</summary>
    private static async Task<int> ApplyAllocatorAsync(string connectionString, string target, CancellationToken ct)
    {
        var apply = new ProcessStartInfo(Environment.GetEnvironmentVariable("SCHEMA_TEST_TOOL")!) { UseShellExecute = false };
        apply.ArgumentList.Add("apply");
        apply.ArgumentList.Add("allocator");
        apply.ArgumentList.Add(target);
        apply.Environment["BIFROST_SCHEMA_CONNECTION"] = connectionString;
        using var tool = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(apply) ?? throw new InvalidOperationException("The installed schema tool must start.");
        await tool.WaitForExitAsync(ct);
        return tool.ExitCode;
    }

    internal sealed class InstalledUpgradeFixtureAttribute(string variable) : SkipAttribute("Run the installed EF 14 to 15 upgrade fixture.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable(variable)));
    }
}
