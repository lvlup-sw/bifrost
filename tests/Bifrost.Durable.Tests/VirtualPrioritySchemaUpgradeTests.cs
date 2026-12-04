using System.Diagnostics;

using Npgsql;
using Strategos.Durable.Allocation;

namespace Strategos.Durable.Tests;

[VirtualPrioritySchemaUpgradeTests.InstalledUpgradeFixture]
public sealed class VirtualPrioritySchemaUpgradeTests
{
    [Test]
    public async Task PopulatedEf14HandsOverPendingWorkReceiptAndLiveLeaseToEf15()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        string connectionString = Environment.GetEnvironmentVariable("SCHEMA_TEST_EF14_CONNECTION")!;
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        var allocator = new PostgresAllocator();
        var work = Guid.NewGuid();
        var invocation = Guid.NewGuid();
        AllocationReceipt before;
        var leaseId = Guid.NewGuid();
        await using (var old = await connection.BeginTransactionAsync(ct))
        {
            await using var seed = new NpgsqlCommand("""
                INSERT INTO strategos_allocation.generation VALUES ('old-tenant','handover',1);
                INSERT INTO strategos_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity) VALUES ('old-pool',64,16);
                """, connection, old);
            await seed.ExecuteNonQueryAsync(ct);
            await using var pending = new NpgsqlCommand("""
                INSERT INTO strategos_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline)
                VALUES ('old-tenant',$1,'handover',1,'old-pool','pending',decode(repeat('aa',32),'hex'),'pending',now()+interval '1 hour')
                """, connection, old);
            pending.Parameters.AddWithValue(invocation);
            await pending.ExecuteNonQueryAsync(ct);
            await using var queue = new NpgsqlCommand("""
                INSERT INTO strategos_allocation.workflow_pending(tenant,invocation_id,pool,priority)
                VALUES ('old-tenant',$1,'old-pool',17)
                """, connection, old);
            queue.Parameters.AddWithValue(invocation);
            await queue.ExecuteNonQueryAsync(ct);
            await using var admitted = new NpgsqlCommand("""
                INSERT INTO strategos_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline,work_id,admitted_at)
                VALUES ('old-tenant',$1,'handover',1,'old-pool','accepted',decode(repeat('ab',32),'hex'),'original',now()+interval '1 hour',$2,now())
                """, connection, old);
            admitted.Parameters.AddWithValue(Guid.NewGuid());
            admitted.Parameters.AddWithValue(work);
            await admitted.ExecuteNonQueryAsync(ct);
            before = (await allocator.FindReceiptAsync(old, "old-tenant", "handover", "old-pool", "accepted", ct))!;
            // Seed the historical grant and journal in the EF14 schema before the current allocator opens it.
            await using var grant = new NpgsqlCommand("""
                WITH tick AS (SELECT clock_timestamp() AS at), claimed AS (
                    UPDATE strategos_allocation.intent SET lease_id=$2, lease_expires_at=tick.at+interval '5 minutes' FROM tick
                    WHERE tenant='old-tenant' AND work_id=$1 RETURNING tick.at)
                INSERT INTO strategos_allocation.attempt_event(tenant,work_id,sequence,attempt,kind,recorded_at,lease_fingerprint)
                SELECT 'old-tenant',$1,1,1,1,at,sha256(uuid_send($2)) FROM claimed
                """, connection, old);
            grant.Parameters.AddWithValue(work);
            grant.Parameters.AddWithValue(leaseId);
            await Assert.That(await grant.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
            await old.CommitAsync(ct);
        }

        var apply = new ProcessStartInfo(Environment.GetEnvironmentVariable("SCHEMA_TEST_TOOL")!) { UseShellExecute = false };
        apply.ArgumentList.Add("apply");
        apply.ArgumentList.Add("allocator");
        apply.ArgumentList.Add("20261204000015_VirtualPriority");
        apply.Environment["BIFROST_SCHEMA_CONNECTION"] = connectionString;
        using var tool = Process.Start(apply) ?? throw new InvalidOperationException("The installed schema tool must start.");
        await tool.WaitForExitAsync(ct);
        await Assert.That(tool.ExitCode).IsEqualTo(0);

        await using var current = await connection.BeginTransactionAsync(ct);
        await using var verify = new NpgsqlCommand("""
            SELECT pending.priority=17 AND pending.virtual_time IS NULL AND pool.virtual_policy IS NULL
                AND i.payload='pending' AND i.work_id IS NULL
            FROM strategos_allocation.workflow_pending pending
            JOIN strategos_allocation.pool pool USING (pool)
            JOIN strategos_allocation.intent i USING (tenant,invocation_id)
            WHERE pending.invocation_id=$1
            """, connection, current);
        verify.Parameters.AddWithValue(invocation);
        await Assert.That(await verify.ExecuteScalarAsync(ct)).IsEqualTo(true);
        await Assert.That(await allocator.FindReceiptAsync(current, "old-tenant", "handover", "old-pool", "accepted", ct)).IsEqualTo(before);
        var stale = await allocator.CompleteAsync(current, "old-tenant", work, Guid.NewGuid(), new(AllocationOutcomeKind.Succeeded, ResultReference: "retained-result"), ct);
        await Assert.That(stale.Status == OutcomeStatus.Applied).IsFalse();
        var complete = await allocator.CompleteAsync(current, "old-tenant", work, leaseId, new(AllocationOutcomeKind.Succeeded, ResultReference: "retained-result"), ct);
        await Assert.That(complete.Status).IsEqualTo(OutcomeStatus.Applied);
        await current.CommitAsync(ct);
    }

    internal sealed class InstalledUpgradeFixtureAttribute() : SkipAttribute("Run the installed EF 14 to 15 upgrade fixture.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("SCHEMA_TEST_EF14_CONNECTION")));
    }
}
