using System.Text.Json;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    /// <remarks>
    /// A bulk decision reads one intent per member. Before automatic analysis samples a new
    /// pool, the planner can treat it as empty and scan all 10,000 members for each lookup.
    /// Keep the fixture uncommitted so that a statistics refresh cannot hide that plan.
    /// </remarks>
    [Test]
    public async Task ColdQueueMemberLookupReadsOnlyTheMatchingWork()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = deadline.Token;
        await using var db = await PrivateDatabase.CreateAsync(ConnectionOrSkip());
        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var connection = scope.Connection;
        await using var tx = await connection.BeginTransactionAsync(token);
        await using var fixture = new NpgsqlCommand("""
            INSERT INTO bifrost_allocation.pool(pool) VALUES ('earlier'),('bulk');
            INSERT INTO bifrost_allocation.generation(tenant,scope,generation)
            VALUES ('previous','incident',1),('operator','incident',1);
            INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,
                request_fingerprint,payload,deadline,work_id,admitted_at,outcome_kind,revision,ever_leased)
            SELECT 'previous',gen_random_uuid(),'incident',1,'earlier',n::text,sha256('x'::bytea),'{}',
                now()+interval '1 hour',gen_random_uuid(),now(),2,1,true
            FROM generate_series(1,1721) n;
            ANALYZE bifrost_allocation.intent;
            INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,
                request_fingerprint,payload,deadline,work_id,admitted_at,outcome_kind,revision,ever_leased)
            SELECT 'operator',gen_random_uuid(),'incident',1,'bulk',n::text,sha256('x'::bytea),'{}',
                now()+interval '1 hour',gen_random_uuid(),now(),2,1,true
            FROM generate_series(1,10000) n;
            SELECT work_id FROM bifrost_allocation.intent WHERE tenant='operator' AND operation_key='1';
            """, connection, tx);
        var work = (Guid)TestValue.Required(await fixture.ExecuteScalarAsync(token));

        foreach (var locked in new[] { false, true })
        {
            const string explain = "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ";
            await using var lookup = new NpgsqlCommand(
                locked ? explain + OperationsStore.LockedQueueIntentSql : explain + OperationsStore.QueueIntentSql, connection, tx);
            PgParamBuilder.For(lookup.Parameters).Text("operator").Text("bulk").Uuid(work);
            var result = await lookup.ExecuteScalarAsync(token);
            using var plan = JsonDocument.Parse((string)TestValue.Required(result));
            var root = plan.RootElement[0].GetProperty("Plan");
            await Assert.That(root.GetProperty("Actual Rows").GetDouble()).IsEqualTo(1.0);
            await Assert.That(root.GetProperty("Node Type").GetString() == "LockRows").IsEqualTo(locked);
            double touches = root.GetProperty("Shared Hit Blocks").GetDouble() + root.GetProperty("Shared Read Blocks").GetDouble();
            await Assert.That(touches).IsLessThan(48.0);
        }
    }
}
