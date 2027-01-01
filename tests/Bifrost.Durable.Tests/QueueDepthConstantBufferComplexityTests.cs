// =============================================================================
// <copyright file="QueueDepthConstantBufferComplexityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Deterministic PostgreSQL complexity and conservation guards for PR 1.1 (#770 Rank 2):
/// verifies that admission buffer work is O(1) independent of queue depth (D=64 vs D=4096 <= 1.2x)
/// for both bounded and unbounded limits, that maintained workflow pending counters conserve exact
/// counts (PG005), and that tenant run search stays O(1) via HOT-safe covering indexes.
/// </summary>
public sealed class QueueDepthConstantBufferComplexityTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    [NotInParallel]
    public async Task AdmissionAndPendingCountersStayConstantBufferAtDepth64Vs4096ForBoundedAndUnboundedLimits(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string pool = "qdepth-" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "t-" + pool;
        string serviceSchema = "s_" + pool.Replace('-', '_');

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        try
        {
            await SeedPoolRowAsync(source, pool, poolPendingCap: 100_000, tenantPendingCap: 100_000, ct);

            await SeedQueueRowsAsync(source, pool, tenant, serviceSchema, count: 64, offset: 0, ct);
            await AnalyzeTablesAsync(source, ct);
            await AssertPendingCountersExactAsync(source, pool, tenant, expected: 64, ct);

            long boundedAt64 = await MeasureAdvanceLeasesBuffersAsync(source, pool, tenant, serviceSchema, poolPendingCap: 100_000, tenantPendingCap: 100_000, tag: "b64", ct);
            long unboundedAt64 = await MeasureAdvanceLeasesBuffersAsync(source, pool, tenant, serviceSchema, poolPendingCap: int.MaxValue, tenantPendingCap: int.MaxValue, tag: "u64", ct);

            await SeedQueueRowsAsync(source, pool, tenant, serviceSchema, count: 4096 - 64, offset: 64, ct);
            await AnalyzeTablesAsync(source, ct);
            await AssertPendingCountersExactAsync(source, pool, tenant, expected: 4096, ct);

            long boundedAt4096 = await MeasureAdvanceLeasesBuffersAsync(source, pool, tenant, serviceSchema, poolPendingCap: 100_000, tenantPendingCap: 100_000, tag: "b4096", ct);
            long unboundedAt4096 = await MeasureAdvanceLeasesBuffersAsync(source, pool, tenant, serviceSchema, poolPendingCap: int.MaxValue, tenantPendingCap: int.MaxValue, tag: "u4096", ct);

            double boundedRatio = (double)boundedAt4096 / Math.Max(1L, boundedAt64);
            double unboundedRatio = (double)unboundedAt4096 / Math.Max(1L, unboundedAt64);

            await Assert.That(boundedRatio).IsLessThanOrEqualTo(1.20)
                .Because($"Bounded admission buffers must stay O(1) across queue depth (D=64: {boundedAt64}, D=4096: {boundedAt4096}, ratio: {boundedRatio:F2}x).");
            await Assert.That(unboundedRatio).IsLessThanOrEqualTo(1.20)
                .Because($"Unbounded admission buffers must stay O(1) across queue depth (D=64: {unboundedAt64}, D=4096: {unboundedAt4096}, ratio: {unboundedRatio:F2}x).");

            await MutateAndDeleteQueueRowsAndVerifyConservationAsync(source, pool, tenant, ct);
        }
        finally
        {
            await CleanupPoolAsync(source, pool, tenant, serviceSchema, ct);
        }
    }

    [Test]
    [NotInParallel]
    public async Task TenantRunSearchStaysConstantBufferAt64Vs4096RunsUsingCoveringIndex(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string suffix = Guid.NewGuid().ToString("N")[..12];
        string serviceSchema = "srch_" + suffix;
        string targetTenant = "tenant-00-" + suffix;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        try
        {
            await SeedCompletedRunsAsync(source, serviceSchema, suffix, totalRuns: 64, tenantCount: 4, offset: 0, ct);
            await AnalyzeTablesAsync(source, ct);
            var (buffers64, _) = await ExplainTenantRunSearchAsync(source, serviceSchema, targetTenant, ct);

            await SeedCompletedRunsAsync(source, serviceSchema, suffix, totalRuns: 4096 - 64, tenantCount: 4, offset: 64, ct);
            await AnalyzeTablesAsync(source, ct);
            var (buffers4096, plan4096) = await ExplainTenantRunSearchAsync(source, serviceSchema, targetTenant, ct);

            double ratio = (double)buffers4096 / Math.Max(1L, buffers64);
            long maxAllowed = Math.Max((long)Math.Ceiling(buffers64 * 1.20), buffers64 + 3);
            await Assert.That(plan4096).Contains("workflow_run_tenant_search_idx");
            await Assert.That(ExtractRowsRemovedByFilter(plan4096)).IsEqualTo(0L);
            await Assert.That(buffers4096).IsLessThanOrEqualTo(maxAllowed)
                .Because($"Tenant run search buffers must stay O(1) across history size (N=64: {buffers64}, N=4096: {buffers4096}, ratio: {ratio:F2}x, allowed: <= {maxAllowed}).");
        }
        finally
        {
            await CleanupSearchRunsAsync(source, serviceSchema, ct);
        }
    }

    [Test]
    [NotInParallel]
    public async Task QuietTenantClaimBehind5000CappedNoisyRunsStaysConstantBufferAndRotatesFairly(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string suffix = Guid.NewGuid().ToString("N")[..12];
        string pool = "tturn-" + suffix;
        string serviceSchema = "tt_" + suffix;
        string noisy = "a-noisy-" + suffix;
        string quiet = "z-quiet-" + suffix;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        try
        {
            await SeedPoolRowAsync(source, pool, poolPendingCap: 100_000, tenantPendingCap: 100_000, ct);
            await SetActiveTenantCountAsync(source, pool, noisy, activeCount: 4, ct);

            await SeedQueuedRunsWithRunsAsync(source, pool, noisy, serviceSchema, count: 64, offset: 0, ct);
            await SeedQueuedRunsWithRunsAsync(source, pool, quiet, serviceSchema, count: 1, offset: 0, ct);
            await AnalyzeTablesAsync(source, ct);

            var (buffers64, claimed64) = await MeasureClaimQueuedBuffersAsync(source, pool, serviceSchema, poolCap: 16, tenantCap: 4, maxClaims: 4, ct);
            await Assert.That(claimed64).IsEqualTo(quiet);

            await SeedQueuedRunsWithRunsAsync(source, pool, noisy, serviceSchema, count: 5000 - 64, offset: 64, ct);
            await AnalyzeTablesAsync(source, ct);

            var (buffers5000, claimed5000) = await MeasureClaimQueuedBuffersAsync(source, pool, serviceSchema, poolCap: 16, tenantCap: 4, maxClaims: 4, ct);
            await Assert.That(claimed5000).IsEqualTo(quiet);

            double ratio = (double)buffers5000 / Math.Max(1L, buffers64);
            await Assert.That(ratio).IsLessThanOrEqualTo(1.20)
                .Because($"Claiming quiet tenant behind 5000 capped noisy rows must stay O(active_tenants) (D=64: {buffers64}, D=5000: {buffers5000}, ratio: {ratio:F2}x).");

            await VerifyMultiTenantTurnRotationAsync(source, pool, serviceSchema, suffix, ct);
        }
        finally
        {
            await CleanupTurnPoolAsync(source, pool, serviceSchema, ct);
        }
    }

    private static async Task EnsureStoresAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using (var tx = await connScope.BeginRepeatableAttemptAsync(System.Data.IsolationLevel.ReadCommitted, ct))
        {
            await new PostgresAllocator().InitializeAsync(tx.Transaction, ct);
            await FencedCommit.CommitAsync(tx, ct);
        }

        await using var wfTx = await connScope.BeginRepeatableAttemptAsync(System.Data.IsolationLevel.ReadCommitted, ct);
        await Bifrost.Schema.SchemaMigrator.ApplyAsync(
            "workflow",
            Bifrost.Schema.SchemaMigrator.CurrentTarget("workflow"),
            wfTx.Transaction,
            ct);
        await FencedCommit.CommitAsync(wfTx, ct);
    }

    private static async Task SeedPoolRowAsync(NpgsqlDataSource source, string pool, int poolPendingCap, int tenantPendingCap, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            """
            INSERT INTO bifrost_allocation.pool (pool, active_count, workflow_capacity, workflow_tenant_capacity, virtual_policy, relaxed_version)
            VALUES ($1, 1, $2, $3, 'fifo:1', 0)
            ON CONFLICT (pool) DO UPDATE
            SET active_count = 1,
                workflow_capacity = EXCLUDED.workflow_capacity,
                workflow_tenant_capacity = EXCLUDED.workflow_tenant_capacity
            """);
        PgParamBuilder.For(cmd.Parameters).Text(pool).Int(poolPendingCap).Int(tenantPendingCap);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedQueueRowsAsync(
        NpgsqlDataSource source,
        string pool,
        string tenant,
        string serviceSchema,
        int count,
        int offset,
        CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            """
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT $1, $2, 'bench_wf', 1, 'seed-' || g::text, gen_random_uuid(), clock_timestamp(), NULL, 0::smallint
            FROM generate_series($3, $4) AS g
            ON CONFLICT DO NOTHING
            """);
        PgParamBuilder.For(cmd.Parameters).Text(pool).Text(tenant).Int(offset + 1).Int(offset + count);
        await cmd.ExecuteNonQueryAsync(ct);
        _ = serviceSchema;
    }

    private static async Task AnalyzeTablesAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            """
            ANALYZE bifrost_server.workflow_queue;
            ANALYZE bifrost_server.workflow_run;
            ANALYZE bifrost_server.workflow_pool_pending_count;
            ANALYZE bifrost_server.workflow_pool_tenant_pending_count;
            """);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task AssertPendingCountersExactAsync(NpgsqlDataSource source, string pool, string tenant, int expected, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            """
            SELECT greatest(0, COALESCE((SELECT sum(pending_count)::integer FROM bifrost_server.workflow_pool_pending_count WHERE pool = $1), 0)),
                   greatest(0, COALESCE((SELECT sum(pending_count)::integer FROM bifrost_server.workflow_pool_tenant_pending_count WHERE pool = $1 AND tenant = $2), 0)),
                   (SELECT count(*)::int FROM bifrost_server.workflow_queue WHERE pool = $1 AND not_before IS NULL AND queue_kind = 0),
                   (SELECT count(*)::int FROM bifrost_server.workflow_queue WHERE pool = $1 AND tenant = $2 AND not_before IS NULL AND queue_kind = 0)
            """);
        PgParamBuilder.For(cmd.Parameters).Text(pool).Text(tenant);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        int poolCount = reader.GetInt32(0);
        int tenantCount = reader.GetInt32(1);
        int actualPool = reader.GetInt32(2);
        int actualTenant = reader.GetInt32(3);
        await Assert.That(poolCount).IsEqualTo(expected);
        await Assert.That(tenantCount).IsEqualTo(expected);
        await Assert.That(poolCount).IsEqualTo(actualPool);
        await Assert.That(tenantCount).IsEqualTo(actualTenant);
    }

    private static async Task<long> MeasureAdvanceLeasesBuffersAsync(
        NpgsqlDataSource source,
        string pool,
        string tenant,
        string serviceSchema,
        int poolPendingCap,
        int tenantPendingCap,
        string tag,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);
        await using (var setCap = new NpgsqlCommand(
            "UPDATE bifrost_allocation.pool SET workflow_capacity = $2, workflow_tenant_capacity = $3 WHERE pool = $1",
            conn,
            tx))
        {
            PgParamBuilder.For(setCap.Parameters).Text(pool).Int(poolPendingCap).Int(tenantPendingCap);
            await setCap.ExecuteNonQueryAsync(ct);
        }

        string scope = $"probe-{tag}-{Guid.NewGuid():N}";
        Guid runId = Guid.NewGuid();
        Guid invId = Guid.NewGuid();
        Guid workId = Guid.NewGuid();
        Guid leaseId = Guid.NewGuid();
        const string sql = """
            EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
            SELECT * FROM bifrost_server.advance_leases_v2(
                ARRAY[]::int[], ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::int[], ARRAY[]::text[],
                ARRAY[]::bigint[], ARRAY[]::int[], ARRAY[]::uuid[], ARRAY[]::uuid[],
                ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[],
                ARRAY[0]::int[], ARRAY[$1]::text[], ARRAY['bench_wf']::text[], ARRAY[1]::int[], ARRAY[$2]::text[],
                ARRAY[$3]::uuid[], ARRAY['dep-1']::text[], ARRAY['aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa']::text[],
                ARRAY['Running']::text[], ARRAY['step1']::text[], ARRAY['0']::text[], ARRAY['{}']::text[],
                ARRAY['op-1']::text[], ARRAY['eff-1']::text[], ARRAY['{}']::text[],
                ARRAY[true]::bool[], ARRAY[$4]::uuid[], ARRAY[$5]::uuid[], ARRAY[$6]::uuid[],
                $7::text, $8::int, $9::int, 1::int, 1::int, interval '30 seconds', 1::int,
                true, $10::text, NULL, 'fifo:1', false)
            """;

        string json;
        await using (var cmd = new NpgsqlCommand(sql, conn, tx))
        {
            PgParamBuilder.For(cmd.Parameters)
                .Text(tenant)
                .Text(scope)
                .Uuid(runId)
                .Uuid(invId)
                .Uuid(workId)
                .Uuid(leaseId)
                .Text(pool)
                .Int(poolPendingCap)
                .Int(tenantPendingCap)
                .Text(serviceSchema);
            json = (string)(await cmd.ExecuteScalarAsync(ct))!;
        }

        await tx.RollbackAsync(ct);
        return ExtractTotalSharedBuffers(json);
    }

    private static async Task MutateAndDeleteQueueRowsAndVerifyConservationAsync(
        NpgsqlDataSource source,
        string pool,
        string tenant,
        CancellationToken ct)
    {
        await using (var upd = source.CreateCommand(
            """
            UPDATE bifrost_server.workflow_queue
            SET not_before = clock_timestamp() + interval '1 hour'
            WHERE pool = $1 AND scope IN ('seed-1', 'seed-2', 'seed-3')
            """))
        {
            PgParamBuilder.For(upd.Parameters).Text(pool);
            await upd.ExecuteNonQueryAsync(ct);
        }

        await AssertPendingCountersExactAsync(source, pool, tenant, expected: 4093, ct);

        await using (var del = source.CreateCommand(
            "DELETE FROM bifrost_server.workflow_queue WHERE pool = $1 AND scope IN ('seed-4', 'seed-5')"))
        {
            PgParamBuilder.For(del.Parameters).Text(pool);
            await del.ExecuteNonQueryAsync(ct);
        }

        await AssertPendingCountersExactAsync(source, pool, tenant, expected: 4091, ct);
    }

    private static async Task SeedCompletedRunsAsync(
        NpgsqlDataSource source,
        string serviceSchema,
        string suffix,
        int totalRuns,
        int tenantCount,
        int offset,
        CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            """
            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                started_at, updated_at, service_schema, format
            )
            SELECT 'tenant-' || lpad((g % $3)::text, 2, '0') || '-' || $2,
                   'search_wf', 1, 'run-' || g::text, gen_random_uuid(),
                   'dep-1', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                   1, 2, 'Succeeded', NULL,
                   timestamptz '2026-01-01 00:00:00Z' + (g * interval '1 second'),
                   timestamptz '2026-01-01 00:00:00Z' + (g * interval '1 second'),
                   $1, 0::smallint
            FROM generate_series($4, $5) AS g
            ON CONFLICT DO NOTHING
            """);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(suffix)
            .Int(tenantCount)
            .Int(offset + 1)
            .Int(offset + totalRuns);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<(long Buffers, string PlanJson)> ExplainTenantRunSearchAsync(
        NpgsqlDataSource source,
        string serviceSchema,
        string tenant,
        CancellationToken ct)
    {
        const string sql = """
            EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
            SELECT wr.run_id, wr.scope, wr.started_at
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant COLLATE "C" >= $1
              AND wr.tenant COLLATE "C" <= $1
              AND wr.workflow_name COLLATE "C" = 'search_wf'
              AND wr.workflow_version = 1
              AND wr.service_schema = $2
              AND wr.scope NOT LIKE E'%\x1ffork:%'
              AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
            ORDER BY wr.tenant COLLATE "C" DESC, wr.workflow_name COLLATE "C" DESC, wr.workflow_version DESC, wr.started_at DESC
            LIMIT 10
            """;
        await using var cmd = source.CreateCommand(sql);
        PgParamBuilder.For(cmd.Parameters).Text(tenant).Text(serviceSchema);
        string json = (string)(await cmd.ExecuteScalarAsync(ct))!;
        return (ExtractTotalSharedBuffers(json), json);
    }

    private static long ExtractTotalSharedBuffers(string explainJson)
    {
        using var doc = JsonDocument.Parse(explainJson);
        var plan = doc.RootElement[0].GetProperty("Plan");
        long hit = plan.TryGetProperty("Shared Hit Blocks", out var hitEl) ? hitEl.GetInt64() : 0;
        long read = plan.TryGetProperty("Shared Read Blocks", out var readEl) ? readEl.GetInt64() : 0;
        return hit + read;
    }

    private static long ExtractRowsRemovedByFilter(string explainJson)
    {
        using var doc = JsonDocument.Parse(explainJson);
        return SumRowsRemovedByFilter(doc.RootElement[0].GetProperty("Plan"));
    }

    private static long SumRowsRemovedByFilter(JsonElement node)
    {
        long total = node.TryGetProperty("Rows Removed by Filter", out var removedEl) ? removedEl.GetInt64() : 0;
        if (!node.TryGetProperty("Plans", out var children))
        {
            return total;
        }

        foreach (var child in children.EnumerateArray())
        {
            total += SumRowsRemovedByFilter(child);
        }

        return total;
    }

    private static async Task CleanupPoolAsync(NpgsqlDataSource source, string pool, string tenant, string serviceSchema, CancellationToken ct)
    {
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_run WHERE service_schema = $1", serviceSchema, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_queue WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_pool_tenant_pending_count WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_pool_pending_count WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_allocation.pool_tenant_active WHERE pool = $1 AND tenant = $2", pool, tenant, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_allocation.pool WHERE pool = $1", pool, ct);
    }

    private static async Task ExecuteCleanupAsync(NpgsqlDataSource source, string sql, string p1, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(sql);
        PgParamBuilder.For(cmd.Parameters).Text(p1);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecuteCleanupAsync(NpgsqlDataSource source, string sql, string p1, string p2, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(sql);
        PgParamBuilder.For(cmd.Parameters).Text(p1).Text(p2);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task CleanupSearchRunsAsync(NpgsqlDataSource source, string serviceSchema, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand("DELETE FROM bifrost_server.workflow_run WHERE service_schema = $1");
        PgParamBuilder.For(cmd.Parameters).Text(serviceSchema);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SetActiveTenantCountAsync(NpgsqlDataSource source, string pool, string tenant, int activeCount, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            """
            INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
            VALUES ($1, $2, $3)
            ON CONFLICT (pool, tenant) DO UPDATE SET active_count = EXCLUDED.active_count
            """);
        PgParamBuilder.For(cmd.Parameters).Text(pool).Text(tenant).Int(activeCount);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedQueuedRunsWithRunsAsync(
        NpgsqlDataSource source,
        string pool,
        string tenant,
        string serviceSchema,
        int count,
        int offset,
        CancellationToken ct)
    {
        await using (var gen = source.CreateCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT $1, 'turn-' || $1 || '-' || g::text, 1
            FROM generate_series($2, $3) AS g
            ON CONFLICT DO NOTHING
            """))
        {
            PgParamBuilder.For(gen.Parameters).Text(tenant).Int(offset + 1).Int(offset + count);
            await gen.ExecuteNonQueryAsync(ct);
        }

        await using (var run = source.CreateCommand(
            """
            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                started_at, updated_at, service_schema, format
            )
            SELECT $1, 'turn_wf', 1, 'turn-' || $1 || '-' || g::text, gen_random_uuid(),
                   'dep-1', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                   1, 1, 'Running', 'step1', clock_timestamp(), clock_timestamp(), $2, 0::smallint
            FROM generate_series($3, $4) AS g
            ON CONFLICT DO NOTHING
            """))
        {
            PgParamBuilder.For(run.Parameters).Text(tenant).Text(serviceSchema).Int(offset + 1).Int(offset + count);
            await run.ExecuteNonQueryAsync(ct);
        }

        await using (var q = source.CreateCommand(
            """
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT $1, $2, 'turn_wf', 1, 'turn-' || $2 || '-' || g::text, gen_random_uuid(), clock_timestamp(), NULL, 0::smallint
            FROM generate_series($3, $4) AS g
            ON CONFLICT DO NOTHING
            """))
        {
            PgParamBuilder.For(q.Parameters).Text(pool).Text(tenant).Int(offset + 1).Int(offset + count);
            await q.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task<(long Buffers, string? FirstClaimedTenant)> MeasureClaimQueuedBuffersAsync(
        NpgsqlDataSource source,
        string pool,
        string serviceSchema,
        int poolCap,
        int tenantCap,
        int maxClaims,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);

        const string claimSql = """
            SELECT o_tenant
            FROM bifrost_server.claim_queued_leases_v2(
                $1::text, 100000::int, 100000::int, $2::int, $3::int, interval '30 seconds', $4::int, 'fifo:1', false, $5::text)
            """;
        string? claimedTenant;
        await using (var claimCmd = new NpgsqlCommand(claimSql, conn, tx))
        {
            PgParamBuilder.For(claimCmd.Parameters).Text(pool).Int(poolCap).Int(tenantCap).Int(maxClaims).Text(serviceSchema);
            claimedTenant = (string?)await claimCmd.ExecuteScalarAsync(ct);
        }

        await tx.RollbackAsync(ct);

        await using var explainTx = await conn.BeginTransactionAsync(ct);
        const string explainSql = """
            EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
            SELECT *
            FROM bifrost_server.claim_queued_leases_v2(
                $1::text, 100000::int, 100000::int, $2::int, $3::int, interval '30 seconds', $4::int, 'fifo:1', false, $5::text)
            """;
        string json;
        await using (var explainCmd = new NpgsqlCommand(explainSql, conn, explainTx))
        {
            PgParamBuilder.For(explainCmd.Parameters).Text(pool).Int(poolCap).Int(tenantCap).Int(maxClaims).Text(serviceSchema);
            json = (string)(await explainCmd.ExecuteScalarAsync(ct))!;
        }

        await explainTx.RollbackAsync(ct);
        return (ExtractTotalSharedBuffers(json), claimedTenant);
    }

    private static async Task VerifyMultiTenantTurnRotationAsync(
        NpgsqlDataSource source,
        string pool,
        string serviceSchema,
        string suffix,
        CancellationToken ct)
    {
        string rotPool = "rot-" + suffix;
        string[] tenants = ["t-1-" + suffix, "t-2-" + suffix, "t-3-" + suffix];
        try
        {
            await SeedPoolRowAsync(source, rotPool, poolPendingCap: 100_000, tenantPendingCap: 100_000, ct);
            for (int i = 0; i < tenants.Length; i++)
            {
                await SeedQueuedRunsWithRunsAsync(source, rotPool, tenants[i], serviceSchema, count: 2, offset: 0, ct);
            }

            var claimedOrder = new List<string>(6);
            for (int step = 0; step < 6; step++)
            {
                string? picked = await ClaimOneTenantCommitAsync(source, rotPool, serviceSchema, ct);
                await Assert.That(picked).IsNotNull();
                claimedOrder.Add(picked!);
            }

            await Assert.That(claimedOrder).IsEquivalentTo(
                [tenants[0], tenants[1], tenants[2], tenants[0], tenants[1], tenants[2]],
                TUnit.Assertions.Enums.CollectionOrdering.Matching);
        }
        finally
        {
            await CleanupTurnPoolAsync(source, rotPool, serviceSchema, ct);
            _ = pool;
        }
    }

    private static async Task<string?> ClaimOneTenantCommitAsync(NpgsqlDataSource source, string pool, string serviceSchema, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await connScope.BeginRepeatableAttemptAsync(System.Data.IsolationLevel.ReadCommitted, ct);
        const string sql = """
            SELECT o_tenant
            FROM bifrost_server.claim_queued_leases_v2(
                $1::text, 100000::int, 100000::int, 16::int, 4::int, interval '30 seconds', 1::int, 'fifo:1', false, $2::text)
            """;
        await using var cmd = new NpgsqlCommand(sql, connScope.Connection, tx.Transaction);
        PgParamBuilder.For(cmd.Parameters).Text(pool).Text(serviceSchema);
        string? claimed = (string?)await cmd.ExecuteScalarAsync(ct);
        await FencedCommit.CommitAsync(tx, ct);
        return claimed;
    }

    private static async Task CleanupTurnPoolAsync(NpgsqlDataSource source, string pool, string serviceSchema, CancellationToken ct)
    {
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_run WHERE service_schema = $1", serviceSchema, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_slot WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_queue WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_pool_tenant_turn WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_pool_tenant_pending_count WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_server.workflow_pool_pending_count WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_allocation.pool_tenant_active WHERE pool = $1", pool, ct);
        await ExecuteCleanupAsync(source, "DELETE FROM bifrost_allocation.pool WHERE pool = $1", pool, ct);
    }
}
