// =============================================================================
// <copyright file="WorkflowStoreTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The server's tables and lane functions are the versioned <c>workflow</c> store (#533 DR-1): the server applies it
/// through the migrator, adopts an unversioned schema of the same shape, and stops on any other shape.
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class WorkflowStoreTests
{
    [Test]
    public async Task FreshDatabaseGetsTheWorkflowStoreAndASecondStartChangesNothing()
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");

        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);

        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);
        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);

        var plan = await PlanAsync(dataSource);
        await Assert.That(plan.State).IsEqualTo("current");
        await Assert.That(await ScalarAsync<long>(dataSource, "SELECT count(*) FROM bifrost_workflow_history.history")).IsEqualTo(14L);
        await Assert.That(await ScalarAsync<long>(
            dataSource,
            "SELECT count(*) FROM pg_proc WHERE pronamespace = 'bifrost_server'::regnamespace AND proname IN (" +
            "'hand_off_v2', 'finish_carriers_v2', 'hand_off_lease_v2', 'advance_leases_v2', 'release_slot_v2', " +
            "'claim_expired_leases_v2', 'claim_queued_leases_v2', 'park_timed_wait_v1', " +
            "'claim_due_waits_v1', 'materialize_carrier_v2', 'lower_pool_counts_v1', " +
            "'read_workflow_snapshots_v1', 'register_wait_v1', 'start_children_v1', 'apply_wait_inputs_v1', 'commit_transition_v1', " +
            "'renew_leases_v1', 'hand_off_cross_pool_v1', 'migrate_run_v1', 'abandon_run_v1', " +
            "'claim_emission_relays_v1', 'settle_emission_relays_v1', 'publish_program_v1', 'activate_program_v1', " +
            "'retire_program_v1', 'publish_adapter_v1', 'claim_workflow_names_v1', 'read_program_catalog_v1', " +
            "'raise_catalog_epoch_v1', 'require_recovery_epoch_v1', 'read_wake_plan_v1')"))
            .IsEqualTo(31L);
        await Assert.That(await ScalarAsync<long>(
            dataSource,
            "SELECT count(*) FROM pg_proc WHERE pronamespace = 'bifrost_server'::regnamespace AND proname IN (" +
            "'advance_waiting_run_v1', 'park_or_consume_signal_v1', 'deliver_signal_v1', 'open_approval_v1', 'decide_approval_v1', " +
            "'hand_off_v1', 'finish_carriers_v1', 'hand_off_lease_v1', 'advance_leases_v1', 'release_slot_v1', " +
            "'claim_expired_leases_v1', 'claim_queued_leases_v1', 'materialize_carrier_v1', 'claim_due_sleeps_v1')"))
            .IsEqualTo(0L);
        await Assert.That(await ScalarAsync<long>(dataSource, "SELECT count(*) FROM bifrost_server.workflow_slot")).IsEqualTo(0L);
    }

    [Test]
    public async Task UnversionedSchemaOfTheSameShapeIsAdoptedWithItsRows()
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");

        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);
        await ExecuteAsync(
            dataSource,
            """
            INSERT INTO bifrost_server.deployment (tenant, deployment_id, deployment_name, base_uri, protocol_version, graph_digest, manifest)
            VALUES ('tenant-a', 'dep-1', 'orders', 'https://worker.test', '1', 'digest', '{}'::jsonb);
            DROP SCHEMA bifrost_workflow_history CASCADE;
            """);

        var before = await PlanAsync(dataSource);
        await Assert.That(before.State).IsEqualTo("legacy");
        await Assert.That(before.Adopt.Count).IsEqualTo(14);
        await Assert.That(before.Apply.Count).IsEqualTo(0);

        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);

        var after = await PlanAsync(dataSource);
        await Assert.That(after.State).IsEqualTo("current");
        await Assert.That(await ScalarAsync<string>(
            dataSource,
            "SELECT deployment_name FROM bifrost_server.deployment WHERE tenant = 'tenant-a' AND deployment_id = 'dep-1'"))
            .IsEqualTo("orders");
    }

    [Test]
    [Arguments("ALTER TABLE bifrost_server.workflow_run ADD COLUMN extra integer NULL")]
    [Arguments("CREATE FUNCTION bifrost_server.extra() RETURNS integer LANGUAGE sql AS 'SELECT 1'")]
    [Arguments("ALTER FUNCTION bifrost_server.lower_pool_counts_v1(text[], text[]) RESET jit")]
    [Arguments("CREATE INDEX workflow_run_later_idx ON bifrost_server.workflow_run (run_id)")]
    [Arguments("DROP INDEX bifrost_server.workflow_run_delivery_idx")]
    public async Task UnknownSchemaShapeStopsTheServer(string change)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");

        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);
        await ExecuteAsync(dataSource, change);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ServerWorkflowRuntime.InitializeStorageAsync(dataSource));

        await Assert.That(error!.Message).Contains("Unrecognized workflow schema shape");
    }

    /// <summary>A waiting host must see the other host's committed slot before admitting the same tenant.</summary>
    [Test]
    public async Task WaitingHostRechecksTenantCapacityAfterThePoolLock()
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");

        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(source);
        await ExecuteAsync(source, """
            INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ('race', 10, 10, 'fifo:1')
            """);
        const string admit = """
            SELECT o_admitted_at IS NOT NULL FROM bifrost_server.advance_leases_v2(
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                ARRAY[0], ARRAY['tenant'], ARRAY['flow'], ARRAY[1], ARRAY[$1::text], ARRAY[gen_random_uuid()],
                ARRAY['dep'], ARRAY['digest'], ARRAY['Running'], ARRAY['first'], ARRAY['{}'], ARRAY['{}'],
                ARRAY['op'], ARRAY['effect'], ARRAY['{}'], ARRAY[true],
                ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()],
                'race', 10, 10, 2, 1, interval '1 minute', 1)
            """;
        await using var firstScope = await WorkflowConnectionScope.OpenAsync(source);
        var first = firstScope.Connection;
        await using var secondScope = await WorkflowConnectionScope.OpenAsync(source);
        var second = secondScope.Connection;
        await using var tx = await first.BeginTransactionAsync();
        await using var owner = new NpgsqlCommand(admit, first, tx);
        PgParamBuilder.For(owner.Parameters).Text("run-one");
        await Assert.That(await owner.ExecuteScalarAsync() is true).IsTrue();
        await using var waiter = new NpgsqlCommand(admit, second);
        PgParamBuilder.For(waiter.Parameters).Text("run-two");
        var pending = waiter.ExecuteScalarAsync();
        await using var blocked = source.CreateCommand("SELECT $1 = ANY(pg_blocking_pids($2))");
        PgParamBuilder.For(blocked.Parameters)
            .Int(first.ProcessID)
            .Int(second.ProcessID);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (await blocked.ExecuteScalarAsync(timeout.Token) is not true)
        {
            await Task.Delay(10, timeout.Token);
        }

        await FencedCommit.CommitOnceAsync(tx);
        await Assert.That(await pending is false).IsTrue();
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_server.workflow_slot")).IsEqualTo(1L);
        await Assert.That(await ScalarAsync<int>(source, "SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'race'")).IsEqualTo(1);
    }

    private static async Task<SchemaPlan> PlanAsync(NpgsqlDataSource dataSource)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        return await SchemaMigrator.PlanAsync("workflow", transaction);
    }

    private static async Task ExecuteAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        return (T)(await command.ExecuteScalarAsync())!;
    }

    private sealed class PrivateDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string dbName;

        private PrivateDatabase(string adminConnectionString, string dbName, string connectionString)
        {
            this.adminConnectionString = adminConnectionString;
            this.dbName = dbName;
            this.ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async Task<PrivateDatabase> CreateAsync(string baseConnectionString)
        {
            string dbName = $"bifrost_srv_{Guid.NewGuid():N}";
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnectionString)
            {
                Database = dbName,
            };
            return new PrivateDatabase(baseConnectionString, dbName, builder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var conn = connScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.dbName)} WITH (FORCE)", conn);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
