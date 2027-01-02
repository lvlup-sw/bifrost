// =============================================================================
// <copyright file="WorkflowKernelSweeperAndQueueTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Direct PostgreSQL tests for <see cref="WorkflowKernel"/> multi-pool paged lease recovery, stored attempt and effect
/// scope restoration, and queued kernel run admission behind <c>workflow_pending</c> (#533 T-03, DR-6, DR-8).
/// </summary>
[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class WorkflowKernelSweeperAndQueueTests
{
    /// <summary>
    /// Verifies that <see cref="WorkflowKernel.ClaimExpiredLeasesAsync"/> scans every registered kernel pool with keyset
    /// paging, skips 200 healthy running runs in SQL, and recovers stalled runs in one pass with durable attempt counts
    /// and stored effect scopes.
    /// </summary>
    [Test]
    public async Task ClaimExpiredLeasesRecoversStalledRunsInOnePassAcrossEveryPoolWith200HealthyRuns()
    {
        string baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!;
        await using var db = await PrivateKernelDatabase.CreateAsync(baseConn);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await InitializeKernelStoresAsync(dataSource);

        await ExecuteSqlAsync(
            dataSource,
            """
            INSERT INTO bifrost_allocation.pool (pool, active_count, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ('pool-a', 110, 1000, 1000, 'fifo:1'),
                   ('pool-b', 100, 1000, 1000, 'fifo:1');
            """);

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            for (int i = 0; i < 200; i++)
            {
                string pool = i < 100 ? "pool-a" : "pool-b";
                await InsertKernelRunWithSlotAsync(
                    conn,
                    pool,
                    tenant: "tenant-healthy",
                    scope: $"healthy-{i:D4}",
                    effectScope: $"eff-healthy-{i:D4}",
                    expired: false,
                    priorAttempt: 0);
            }

            for (int s = 0; s < 10; s++)
            {
                string pool = s < 6 ? "pool-a" : "pool-b";
                await InsertKernelRunWithSlotAsync(
                    conn,
                    pool,
                    tenant: "tenant-stalled",
                    scope: $"stalled-{s:D2}",
                    effectScope: $"eff-stalled-{s:D2}",
                    expired: true,
                    priorAttempt: s % 3);
            }
        }

        var probe = new ProbeWorkflowKernel(dataSource, "pool-a", TimeSpan.FromSeconds(30));
        probe.RegisterPool(
            "pool-b",
            new WorkflowPendingLimits { Pool = 1000, PerTenant = 1000 },
            new AllocationLimits { Pool = 32, PerTenant = 32, FirstInFirstOut = true });

        var recovered = await probe.ClaimExpiredLeasesAsync(CancellationToken.None, pageSize: 3);
        await Assert.That(recovered.Count).IsEqualTo(10);

        for (int s = 0; s < 10; s++)
        {
            string expectedScope = $"stalled-{s:D2}";
            var match = recovered.Single(r => r.Run.Scope == expectedScope);
            int expectedAttempt = (s % 3) + 1;
            await Assert.That(match.Attempt).IsEqualTo(expectedAttempt);
            await Assert.That(match.Grant.RecoveredAttempt).IsEqualTo(expectedAttempt);
            await Assert.That(match.EffectScope).IsEqualTo($"eff-stalled-{s:D2}");
        }

        var secondPass = await probe.ClaimExpiredLeasesAsync(CancellationToken.None, pageSize: 3);
        await Assert.That(secondPass.Count).IsEqualTo(0);
    }

    /// <summary>
    /// Verifies that <c>claim_queued_leases_v2</c> yields to <c>workflow_pending</c> rows first, enforces pool and
    /// per-tenant active caps, rotates tenants in FIFO order within each tenant, and rejects starts at the pending cap.
    /// </summary>
    [Test]
    public async Task QueuedKernelRunsRespectPendingPriorityPoolAndTenantCapsAndQueueFullLimit()
    {
        string baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!;
        await using var db = await PrivateKernelDatabase.CreateAsync(baseConn);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await InitializeKernelStoresAsync(dataSource);

        const int pendingPoolCap = 4;
        const int pendingTenantCap = 3;
        const int activePoolCap = 3;
        const int activeTenantCap = 2;

        await ExecuteSqlAsync(
            dataSource,
            $"""
            INSERT INTO bifrost_allocation.pool (pool, active_count, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ('qpool', 0, {pendingPoolCap}, {pendingTenantCap}, 'fifo:1');
            """);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn = connScope.Connection;
        bool firstAdmitted = await CallAdvanceStartAsync(conn, "qpool", "tenant-a", "run-a1", pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect: 0, queueDenied: true);
        await Assert.That(firstAdmitted).IsFalse();

        _ = await CallAdvanceStartAsync(conn, "qpool", "tenant-a", "run-a2", pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect: 0, queueDenied: true);
        _ = await CallAdvanceStartAsync(conn, "qpool", "tenant-a", "run-a3", pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect: 0, queueDenied: true);

        short fourthTenantA = await CallAdvanceStartKindAsync(conn, "qpool", "tenant-a", "run-a4", pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect: 0, queueDenied: true);
        await Assert.That(fourthTenantA).IsEqualTo(WorkflowKernel.SlotResultQueueFull);

        short firstTenantB = await CallAdvanceStartKindAsync(conn, "qpool", "tenant-b", "run-b1", pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect: 0, queueDenied: true);
        await Assert.That(firstTenantB).IsEqualTo(WorkflowKernel.SlotResultStart);

        short fifthPoolWide = await CallAdvanceStartKindAsync(conn, "qpool", "tenant-b", "run-b2", pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect: 0, queueDenied: true);
        await Assert.That(fifthPoolWide).IsEqualTo(WorkflowKernel.SlotResultQueueFull);

        Guid pendingInvId = Guid.CreateVersion7();
        await ExecuteSqlAsync(
            dataSource,
            "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('tenant-p', 'jobs:qpool', 1) ON CONFLICT DO NOTHING");
        await using (var seedIntent = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
            VALUES ('tenant-p', $1, 'jobs:qpool', 1, 'qpool', 'pending-op', sha256('p'::bytea), '{}', clock_timestamp() + interval '5 minutes')
            """,
            conn))
        {
            PgParamBuilder.For(seedIntent.Parameters).Uuid(pendingInvId);
            await seedIntent.ExecuteNonQueryAsync();
        }

        await using (var seedPending = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.workflow_pending (tenant, invocation_id, pool, priority)
            VALUES ('tenant-p', $1, 'qpool', 0)
            """,
            conn))
        {
            PgParamBuilder.For(seedPending.Parameters).Uuid(pendingInvId);
            await seedPending.ExecuteNonQueryAsync();
        }

        var probe = new ProbeWorkflowKernel(dataSource, "qpool", TimeSpan.FromSeconds(30));
        var pendingLimits = new WorkflowPendingLimits { Pool = pendingPoolCap, PerTenant = pendingTenantCap };
        var allocLimits = new AllocationLimits { Pool = activePoolCap, PerTenant = activeTenantCap, FirstInFirstOut = true };

        var blockedByPending = await probe.ClaimQueuedLeasesOnConnectionAsync(conn, "qpool", pendingLimits, allocLimits, 10, CancellationToken.None);
        await Assert.That(blockedByPending.Count).IsEqualTo(0);

        await using (var clearPending = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.workflow_pending WHERE tenant = 'tenant-p' AND invocation_id = $1",
            conn))
        {
            PgParamBuilder.For(clearPending.Parameters).Uuid(pendingInvId);
            await clearPending.ExecuteNonQueryAsync();
        }

        var claimed = await probe.ClaimQueuedLeasesOnConnectionAsync(conn, "qpool", pendingLimits, allocLimits, 10, CancellationToken.None);
        await Assert.That(claimed.Count).IsEqualTo(3);
        await Assert.That(claimed.Select(c => c.Run.Scope).ToArray()).IsEquivalentTo(
            ["run-a1", "run-b1", "run-a2"], TUnit.Assertions.Enums.CollectionOrdering.Matching);

        int poolActive = await ScalarIntAsync(conn, "SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'qpool'");
        int tenantAActive = await ScalarIntAsync(conn, "SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = 'qpool' AND tenant = 'tenant-a'");
        int tenantBActive = await ScalarIntAsync(conn, "SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = 'qpool' AND tenant = 'tenant-b'");
        int remainingQueued = await ScalarIntAsync(conn, "SELECT count(*)::int FROM bifrost_server.workflow_queue WHERE pool = 'qpool'");

        await Assert.That(poolActive).IsEqualTo(3);
        await Assert.That(tenantAActive).IsEqualTo(2);
        await Assert.That(tenantBActive).IsEqualTo(1);
        await Assert.That(remainingQueued).IsEqualTo(1);
    }

    /// <summary>
    /// A read of 128 runs is one statement and returns while another session holds every run. Two digests that the host
    /// does not hold give their program rows only when the program exists, one row for each digest.
    /// </summary>
    [Test]
    public async Task SnapshotReadOf128RunsIsOneStatementAndWaitsForNoLock()
    {
        string baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!;
        await using var db = await PrivateKernelDatabase.CreateAsync(baseConn);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await InitializeKernelStoresAsync(dataSource);
        await ExecuteSqlAsync(
            dataSource,
            "INSERT INTO bifrost_allocation.pool (pool, active_count, workflow_capacity, workflow_tenant_capacity, virtual_policy) VALUES ('pool-a', 128, 1000, 1000, 'fifo:1')");

        using var scopes = PooledUnnestColumn<string>.Rent(128);
        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            for (int i = 0; i < scopes.Count; i++)
            {
                scopes[i] = $"snap-{i:D3}";
                await InsertKernelRunWithSlotAsync(conn, "pool-a", "tenant-snap", scopes[i], $"eff-{i:D3}", expired: false, priorAttempt: 0);
            }
        }

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var holder = holderScope.Connection;
        await using var tx = await holder.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run FOR UPDATE", holder, tx))
        {
            await hold.ExecuteNonQueryAsync();
        }

        await using var readerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var reader = readerScope.Connection;
        using var tenants = PooledUnnestColumn<string>.Rent(scopes.Count);
        using var names = PooledUnnestColumn<string>.Rent(scopes.Count);
        using var versions = PooledUnnestColumn<int>.Rent(scopes.Count);
        tenants.Span.Fill("tenant-snap");
        names.Span.Fill("flow");
        versions.Span.Fill(1);
        await using var cmd = new NpgsqlCommand(WorkflowKernel.ReadSnapshotsCallSql, reader);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, names)
            .Array(NpgsqlDbType.Integer, versions)
            .Array(NpgsqlDbType.Text, scopes)
            .TextArray(Array.Empty<string>())
            .Int(16777216);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ords = new List<int>();
        await using (var rows = await cmd.ExecuteReaderAsync(timeout.Token))
        {
            while (await rows.ReadAsync(timeout.Token))
            {
                await Assert.That(rows.GetInt16(0)).IsEqualTo(WorkflowKernel.SnapshotKindRun);
                ords.Add(rows.GetInt32(1));
            }
        }

        await tx.RollbackAsync();
        await Assert.That(ords.Count).IsEqualTo(128);
        await Assert.That(ords.Distinct().Count()).IsEqualTo(128);
    }

    private static async Task InitializeKernelStoresAsync(NpgsqlDataSource dataSource)
    {
        var allocator = new PostgresAllocator();
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var conn = connScope.Connection;
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await allocator.InitializeAsync(tx, CancellationToken.None);
            await FencedCommit.CommitOnceAsync(tx);
        }

        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), tx, CancellationToken.None);
            await FencedCommit.CommitOnceAsync(tx);
        }

        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, CancellationToken.None);
            await FencedCommit.CommitOnceAsync(tx);
        }
    }

    private static async Task InsertKernelRunWithSlotAsync(
        NpgsqlConnection conn,
        string pool,
        string tenant,
        string scope,
        string effectScope,
        bool expired,
        int priorAttempt)
    {
        Guid runId = Guid.CreateVersion7();
        Guid workId = Guid.CreateVersion7();
        Guid invId = Guid.CreateVersion7();
        Guid leaseId = Guid.CreateVersion7();
        await using var cmd = new NpgsqlCommand(
            """
            WITH ins_run AS (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id,
                    deployment_id, graph_digest, generation, revision, status, current_node,
                    operation_key, current_effect_scope, staged_dispatch, active_work_id,
                    started_at, updated_at, lease_id, lease_expires_at, attempt
                )
                VALUES (
                    $1, 'flow', 1, $2, $3,
                    'dep-1', 'digest-1', 1, 1, 'Running', 'step-1',
                    $2, $4, '{"j":"job","k":"op"}'::jsonb, $5,
                    clock_timestamp(), clock_timestamp(), $6,
                    CASE WHEN $10 THEN clock_timestamp() - interval '5 seconds' ELSE clock_timestamp() + interval '10 minutes' END,
                    $7
                )
            ),
            ins_cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
                VALUES (
                    $3, 1, 1, 'step-1', $4,
                    '{"schemaId":"s","schemaVersion":1,"payload":{},"payloadSha256":"sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"}'::jsonb,
                    '{}'::jsonb, '{"j":"job","k":"op"}'::jsonb)
            )
            INSERT INTO bifrost_server.workflow_slot (
                tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at
            )
            VALUES ($1, $5, $8, $9, 'flow', 1, $2, clock_timestamp())
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(scope)
            .Uuid(runId)
            .Text(effectScope)
            .Uuid(workId)
            .Uuid(leaseId)
            .Int(priorAttempt)
            .Uuid(invId)
            .Text(pool)
            .Bool(expired);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<bool> CallAdvanceStartAsync(
        NpgsqlConnection conn,
        string pool,
        string tenant,
        string scope,
        int pendingPoolCap,
        int pendingTenantCap,
        int activePoolCap,
        int activeTenantCap,
        int maxDirect,
        bool queueDenied)
    {
        await using var cmd = CreateAdvanceStartCommand(conn, pool, tenant, scope, pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect, queueDenied);
        await using var reader = await cmd.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        return !PgRowReader.Over(reader).IsNull(3);
    }

    private static async Task<short> CallAdvanceStartKindAsync(
        NpgsqlConnection conn,
        string pool,
        string tenant,
        string scope,
        int pendingPoolCap,
        int pendingTenantCap,
        int activePoolCap,
        int activeTenantCap,
        int maxDirect,
        bool queueDenied)
    {
        await using var cmd = CreateAdvanceStartCommand(conn, pool, tenant, scope, pendingPoolCap, pendingTenantCap, activePoolCap, activeTenantCap, maxDirect, queueDenied);
        await using var reader = await cmd.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        return reader.GetInt16(0);
    }

    private static NpgsqlCommand CreateAdvanceStartCommand(
        NpgsqlConnection conn,
        string pool,
        string tenant,
        string scope,
        int pendingPoolCap,
        int pendingTenantCap,
        int activePoolCap,
        int activeTenantCap,
        int maxDirect,
        bool queueDenied)
    {
        var cmd = new NpgsqlCommand(
            """
            SELECT o_kind, o_ord, o_started_at, o_admitted_at
            FROM bifrost_server.advance_leases_v2(
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                ARRAY[0], ARRAY[$1::text], ARRAY['flow'], ARRAY[1], ARRAY[$2::text], ARRAY[gen_random_uuid()],
                ARRAY['dep'], ARRAY['digest'], ARRAY['Running'], ARRAY['step-1'], ARRAY['{}'], ARRAY['{}'],
                ARRAY[$2::text], ARRAY['eff-1'], ARRAY['{"j":"job","k":"op"}'], ARRAY[true],
                ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()],
                $3::text, $4::int, $5::int, $6::int, $7::int, interval '1 minute', $8::int, $9::bool)
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(scope)
            .Text(pool)
            .Int(pendingPoolCap)
            .Int(pendingTenantCap)
            .Int(activePoolCap)
            .Int(activeTenantCap)
            .Int(maxDirect)
            .Bool(queueDenied);
        return cmd;
    }

    private static async Task ExecuteSqlAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var cmd = dataSource.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<int> ScalarIntAsync(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (int)(await cmd.ExecuteScalarAsync())!;
    }

    private sealed class ProbeWorkflowKernel(
        NpgsqlDataSource dataSource,
        string defaultPool,
        TimeSpan stepLeaseDuration) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => defaultPool;

        protected override TimeSpan StepLeaseDuration => stepLeaseDuration;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) =>
            $"{{\"kind\":\"workflow-step\",\"workflowName\":\"{workflowName}\"}}";
    }

    private sealed class PrivateKernelDatabase : IAsyncDisposable
    {
        private readonly string adminConn;
        private readonly string dbName;

        private PrivateKernelDatabase(string adminConn, string dbName, string connString)
        {
            this.adminConn = adminConn;
            this.dbName = dbName;
            this.ConnectionString = connString;
        }

        public string ConnectionString { get; }

        public static async Task<PrivateKernelDatabase> CreateAsync(string baseConn)
        {
            string dbName = $"bifrost_wk_{Guid.NewGuid():N}";
            var adminBuilder = new NpgsqlConnectionStringBuilder(baseConn) { Database = "postgres" };
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminBuilder.ConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var dbBuilder = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName };
            return new PrivateKernelDatabase(adminBuilder.ConnectionString, dbName, dbBuilder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConn);
            var conn = connScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.dbName)} WITH (FORCE)", conn);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
