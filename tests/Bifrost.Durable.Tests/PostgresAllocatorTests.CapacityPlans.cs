using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    /// <remarks>
    /// The first capacity batch can run before PostgreSQL has sampled the new store.
    /// Keep the rows uncommitted so that automatic analysis cannot change the plan.
    /// A 550-slot batch once read hundreds of thousands of buffers per turn.
    /// A slow batch can exhaust the first leases before handoff.
    /// </remarks>
    [Test]
    public async Task ColdCapacityLookupsAvoidRescanningTheTenantForEachIntent()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.ConnectionString, ct);
        var connection = scope.Connection;
        await using var tx = await connection.BeginTransactionAsync(ct);
        await this.allocator.InitializeAsync(tx, ct);
        await ExecuteAsync(connection, tx, """
            INSERT INTO bifrost_allocation.pool(pool) VALUES ('budget');
            INSERT INTO bifrost_allocation.generation(tenant, scope, generation) VALUES ('A', 'main', 1);
            INSERT INTO bifrost_allocation.intent(
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                work_id, admitted_at, lease_id, lease_expires_at)
            SELECT 'A', gen_random_uuid(), 'main', 1, 'budget', n::text, decode(repeat('33', 32), 'hex'), '{}', now() + interval '1 hour',
                CASE WHEN n > 951 THEN gen_random_uuid() END, CASE WHEN n > 951 THEN now() END,
                CASE WHEN n > 951 THEN gen_random_uuid() END, CASE WHEN n > 951 THEN now() + interval '3 minutes' END
            FROM generate_series(1, 1501) n;
            INSERT INTO bifrost_allocation.workflow_pending(
                pool, tenant, invocation_id, dispatch_deadline, dispatch_generation, dispatch_key, dispatch_rank,
                dispatch_scope, dispatch_stripe, priority)
            SELECT pool, tenant, invocation_id, deadline, generation, '', -7, scope, 0, 7
            FROM bifrost_allocation.intent WHERE work_id IS NULL;
            """);

        const string explain = "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ";
        var selection = await ExecuteAsync(connection, tx, explain + PostgresAllocator.SelectCapacitySql, "budget", "A", 0);
        var claim = await ExecuteAsync(connection, tx, explain + PostgresAllocator.ClaimCapacitySql, "budget");
        await CheckCapacityPlanAsync((string)TestValue.Required(selection), 951, 1);
        await CheckCapacityPlanAsync((string)TestValue.Required(claim), 550, 550);
    }

    private static async Task CheckCapacityPlanAsync(string json, int entries, int rows)
    {
        using var plan = JsonDocument.Parse(json);
        var root = plan.RootElement[0].GetProperty("Plan");
        await Assert.That(root.GetProperty("Actual Rows").GetDouble()).IsEqualTo((double)rows);
        double touches = root.GetProperty("Shared Hit Blocks").GetDouble() + root.GetProperty("Shared Read Blocks").GetDouble();
        await Assert.That(touches).IsLessThan(24.0 * entries);
    }
}
