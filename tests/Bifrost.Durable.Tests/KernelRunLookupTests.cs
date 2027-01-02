// =============================================================================
// <copyright file="KernelRunLookupTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Schema;

using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The two reads of a run before a start in the transaction of the caller (#657): by delivery id and by key. Each read uses
/// its index and a bounded number of blocks on a store with many runs, with and without statistics.
/// </summary>
/// <remarks>
/// Each case uses a private database, because the statistics of a shared table hide the plan of a new store. The session
/// reads one time on the empty store, so a kept plan comes from that moment.
/// </remarks>
[NotInParallel(nameof(KernelRunLookupTests))]
public sealed class KernelRunLookupTests
{
    private const string Service = "svc";
    private const string Tenant = "t";
    private const string Workflow = "flow";

    /// <summary>The most blocks of <c>workflow_run</c> and its indexes that one read may use.</summary>
    private const long BlockBound = 10;

    private const string Load = """
        INSERT INTO bifrost_server.workflow_run
            (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, service_schema, run_origin)
        SELECT 't', 'flow', 1, 'run-' || g, gen_random_uuid(), 'dep', 'digest', 1, 1, 'Completed', 'svc',
               CASE WHEN g % 2 = 0 THEN jsonb_build_object('s', 'orders', 'd', '00000000-0000-0000-0000-' || lpad(g::text, 12, '0')) END
        FROM generate_series(1, 5000) AS g
        """;

    private const string Reads = """
        SELECT COALESCE(sum(pg_stat_get_xact_numscans(c.oid)) FILTER (WHERE c.relkind = 'r' OR c.relname = 'workflow_run_by_workflow_idx'), 0)::bigint,
               COALESCE(sum(pg_stat_get_xact_numscans(c.oid)) FILTER (WHERE c.relname = $1), 0)::bigint,
               COALESCE(sum(pg_stat_get_xact_blocks_fetched(c.oid)), 0)::bigint
        FROM pg_class AS c
        WHERE c.oid = 'bifrost_server.workflow_run'::regclass
           OR c.oid IN (SELECT i.indexrelid FROM pg_index AS i WHERE i.indrelid = 'bifrost_server.workflow_run'::regclass)
        """;

    /// <summary>A read uses its index and few blocks with each kind of plan, before and after an <c>ANALYZE</c>.</summary>
    /// <param name="byDelivery">True for the read by delivery id, false for the read by key.</param>
    /// <param name="planMode">The value of <c>plan_cache_mode</c>.</param>
    /// <param name="analyzed">True when the store has statistics after the load.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [MatrixDataSource]
    public async Task AReadBeforeAStartUsesItsIndexOnAStoreWithManyRuns(
        [Matrix(true, false)] bool byDelivery,
        [Matrix("force_generic_plan", "force_custom_plan")] string planMode,
        [Matrix(true, false)] bool analyzed)
    {
        await using var db = await LookupDatabase.CreateAsync();
        await using var sessionScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var session = sessionScope.Connection;
        await ExecuteAsync(session, $"ALTER TABLE bifrost_server.workflow_run SET (autovacuum_enabled = false); SET plan_cache_mode = {planMode}");
        await using var read = Command(session, byDelivery);
        await read.PrepareAsync();
        await Assert.That(await read.ExecuteScalarAsync()).IsNull();
        await ExecuteAsync(session, Load);
        if (analyzed)
        {
            await ExecuteAsync(session, "ANALYZE bifrost_server.workflow_run");
        }

        await using var transaction = await session.BeginTransactionAsync();
        string index = byDelivery ? "workflow_run_delivery_idx" : "workflow_run_pkey";
        long[] before = await ReadCountsAsync(session, index);
        object? runId = await read.ExecuteScalarAsync();
        long[] after = await ReadCountsAsync(session, index);

        await Assert.That(runId).IsNotNull();
        await Assert.That(after[0] - before[0]).IsEqualTo(0L).Because("the read scans neither the table nor the index of the workflow version");
        await Assert.That(after[1] - before[1]).IsEqualTo(1L).Because($"the read uses {index}");
        await Assert.That(after[2] - before[2]).IsLessThanOrEqualTo(BlockBound);
    }

    /// <summary>
    /// Two runs may hold one delivery id, because the receipt decides which start wins and not this index (U-17). The read
    /// finds only the run of its own service, tenant and workflow, and an update of a run with a delivery id stays HOT.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ADeliveryIdIsNoUniqueKeyAndTheReadChecksTheOwnerOfTheRun()
    {
        var delivery = Guid.Parse("00000000-0000-0000-0000-0000000000d1");
        await using var db = await LookupDatabase.CreateAsync();
        await using var sessionScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var session = sessionScope.Connection;
        await ExecuteAsync(session, """
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, service_schema, run_origin)
            SELECT r.tenant, r.name, r.version, r.scope, gen_random_uuid(), 'dep', 'digest', 1, 1, 'Running', r.service,
                   '{"d":"00000000-0000-0000-0000-0000000000d1"}'::jsonb
            FROM (VALUES ('t', 'flow', 1, 'other-service', 'svc-2'), ('t-2', 'flow', 1, 'other-tenant', 'svc'), ('t', 'flow', 2, 'other-version', 'svc'),
                         ('t', 'flow-2', 1, 'other-name', 'svc')) AS r(tenant, name, version, scope, service)
            """);

        await Assert.That(await ReadScopeAsync()).IsNull();
        await ExecuteAsync(session, """
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, service_schema, run_origin)
            SELECT 't', 'flow', 1, 'mine', gen_random_uuid(), 'dep', 'digest', 1, 1, 'Running', 'svc', '{"d":"00000000-0000-0000-0000-0000000000d1"}'::jsonb
            """);
        await Assert.That(await ReadScopeAsync()).IsEqualTo("mine");

        await using var transaction = await session.BeginTransactionAsync();
        await ExecuteAsync(session, "UPDATE bifrost_server.workflow_run SET revision = 2, lease_id = gen_random_uuid(), updated_at = now() WHERE scope = 'mine'");
        await using var hot = new NpgsqlCommand("SELECT pg_stat_get_xact_tuples_hot_updated('bifrost_server.workflow_run'::regclass)", session, transaction);
        await Assert.That(await hot.ExecuteScalarAsync()).IsEqualTo(1L);

        async Task<string?> ReadScopeAsync() =>
            (await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdAsync(
                db.Source, Service, Tenant, Workflow, 1, delivery, CancellationToken.None))?.Scope;
    }

    /// <summary>The first slot, a later grant and a durable wait expose one run at its original start time.</summary>
    /// <param name="truncate">Exercise both ways of releasing the first slot.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OneOpenRunSurvivesReleaseWaitAndReacquisition(bool truncate)
    {
        var delivery = Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        const string scope = "workflow-start-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        await using var db = await LookupDatabase.CreateAsync();
        await using var sessionScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var session = sessionScope.Connection;
        await ExecuteAsync(session, """
            WITH slot AS (
                INSERT INTO bifrost_server.workflow_slot
                    (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                VALUES ('t', gen_random_uuid(), gen_random_uuid(), 'pool', 'flow', 1,
                        'workflow-start-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', now())
                RETURNING *)
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest,
                 generation, revision, status, service_schema, run_origin, active_work_id, started_at)
            SELECT tenant, workflow_name, workflow_version, scope, gen_random_uuid(), 'dep', 'digest',
                   1, 1, 'Running', 'svc', '{"d":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}'::jsonb, work_id, taken_at
            FROM slot
            """);
        var delivered = await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdAsync(
            db.Source, Service, Tenant, Workflow, 1, delivery, CancellationToken.None);
        await Assert.That(delivered?.Scope).IsEqualTo(scope);
        await CheckAsync(1, 0);
        await ExecuteAsync(session, truncate ? "TRUNCATE bifrost_server.workflow_slot" : "DELETE FROM bifrost_server.workflow_slot");
        await CheckAsync(1, 1);
        await ExecuteAsync(session, "UPDATE bifrost_server.workflow_run SET status = 'Waiting', active_work_id = NULL");
        await CheckAsync(1, 1);
        await ExecuteAsync(session, """
            WITH again AS (
                INSERT INTO bifrost_server.workflow_slot
                    (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                SELECT tenant, gen_random_uuid(), gen_random_uuid(), 'pool', workflow_name, workflow_version,
                       scope, started_at + interval '10 seconds'
                FROM bifrost_server.workflow_run RETURNING work_id)
            UPDATE bifrost_server.workflow_run SET status = 'Running', active_work_id = again.work_id FROM again
            """);
        await CheckAsync(1, 1);
        await ExecuteAsync(session, """
            UPDATE bifrost_server.workflow_run SET status = 'Succeeded', active_work_id = NULL;
            DELETE FROM bifrost_server.workflow_slot
            """);
        await CheckAsync(0, 0);

        async Task CheckAsync(int visible, int stored)
        {
            await using var keys = new NpgsqlCommand("""
                SELECT (SELECT count(*)::int FROM bifrost_server.workflow_open_run),
                       (SELECT count(*)::int FROM bifrost_server.workflow_open_run_keys),
                       (SELECT count(*)::int FROM bifrost_server.workflow_open_run_keys
                        WHERE started_at = (SELECT started_at FROM bifrost_server.workflow_run))
                """, session);
            await using (var reader = await keys.ExecuteReaderAsync())
            {
                await reader.ReadAsync();
                await Assert.That(reader.GetInt32(0)).IsEqualTo(stored);
                await Assert.That(reader.GetInt32(1)).IsEqualTo(visible);
                await Assert.That(reader.GetInt32(2)).IsEqualTo(visible);
            }

            await using var page = new NpgsqlCommand(EmbeddedWorkflowKernelStore.ReadOpenInspectedKernelRunsByTenantSql, session);
            PgParamBuilder.For(page.Parameters).Text(Service).Text(Workflow).Int(1).Text(Tenant).Int(10);
            await using var rows = await page.ExecuteReaderAsync();
            await Assert.That(await rows.ReadAsync()).IsEqualTo(visible == 1);
            if (visible == 0)
            {
                return;
            }

            await Assert.That(rows.GetString(4)).IsEqualTo(scope);
            await Assert.That(await rows.ReadAsync()).IsFalse();
        }
    }

    private static NpgsqlCommand Command(NpgsqlConnection session, bool byDelivery)
    {
        var command = new NpgsqlCommand(
            byDelivery ? EmbeddedWorkflowKernelStore.ReadKernelRunByDeliveryIdSql : EmbeddedWorkflowKernelStore.ReadKernelRunByKeySql, session);
        if (byDelivery)
        {
            PgParamBuilder.For(command.Parameters).Text(Service);
        }

        PgParamBuilder.For(command.Parameters)
            .Text(Tenant)
            .Text(Workflow)
            .Int(1)
            .Text(byDelivery ? "00000000-0000-0000-0000-000000004000" : "run-4000");
        return command;
    }

    private static async Task<long[]> ReadCountsAsync(NpgsqlConnection session, string index)
    {
        await using var command = new NpgsqlCommand(Reads, session);
        PgParamBuilder.For(command.Parameters).Text(index);
        await using var reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return [reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2)];
    }

    private static async Task ExecuteAsync(NpgsqlConnection session, string sql)
    {
        await using var command = new NpgsqlCommand(sql, session);
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>A private database with the allocator, effects and workflow stores.</summary>
    private sealed class LookupDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string name;

        private LookupDatabase(string adminConnectionString, string name)
        {
            this.adminConnectionString = adminConnectionString;
            this.name = name;
            this.Source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(adminConnectionString) { Database = name }.ConnectionString);
        }

        public NpgsqlDataSource Source { get; }

        public static async Task<LookupDatabase> CreateAsync()
        {
            string adminConnectionString = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } value
                ? value
                : throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN: a database case that does not run is a failure.");
            var (name, _, admin) = await PostgresTestTemplateDatabase.CreateFromTemplateAsync(
                adminConnectionString,
                "coordinator-all-stores-v1",
                "bifrost_rl",
                WorkflowTransactionTests.OwnedDatabase.InstallCoreStoresAsync);
            return new LookupDatabase(admin, name);
        }

        public async ValueTask DisposeAsync()
        {
            await this.Source.DisposeAsync();
            await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var admin = adminScope.Connection;
            await ExecuteAsync(admin, $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)");
        }
    }
}
