// =============================================================================
// <copyright file="WorkflowStoreUpgradeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// Task 3.2: a populated workflow store of v4.1.0 (migrations 1 to 3) keeps its runs, signals, checkpoints and
/// deployments through the upgrade to the current store, and the exchange gate fails a code path that sends one more
/// query than it is allowed. Since task 5.10 a server start refuses the older store, and the migrator upgrades it.
/// </summary>
public sealed class WorkflowStoreUpgradeTests
{
    private const string LastReleasedMigration = "20261204000003_IndexPinnedWorkflowRunPlans";

    private const string LastMigrationWithoutTheDeliveryIndex = "20261225000011_OperationsRunTrigger";

    /// <summary>Installing the wake reader preserves the physical workflow run table.</summary>
    [Test]
    public async Task InstallingTheWakeReaderKeepsTheExistingWorkflowRunHeap()
    {
        await using var db = await UpgradeDatabase.CreateAsync();
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await InstallReleasedStoreAsync(source, "20261225000011_OperationsRunTrigger");
        await ExecuteAsync(source, Seed);
        const string heap = "SELECT pg_relation_filenode('bifrost_server.workflow_run')::bigint";
        var before = await ScalarAsync<long>(source, heap);

        await ApplyToAsync(source, "workflow", "20261226000012_OnDemandWakePlan");

        await Assert.That(await ScalarAsync<long>(source, heap)).IsEqualTo(before);
        await ApplyToAsync(source, "workflow", "20261231000024_AmortizedUtf8KernelAndGenericPlans");
        long afterUtf8Cutover = await ScalarAsync<long>(source, heap);
        await ApplyCurrentAsync(source, "workflow");
        await Assert.That(await ScalarAsync<long>(source, heap)).IsEqualTo(afterUtf8Cutover);
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_server.workflow_run")).IsEqualTo(2L);
    }

    /// <summary>The upgrade keeps each row that a v4.1.0 store holds, and a second start changes nothing.</summary>
    [Test]
    public async Task PopulatedV410StoreKeepsItsRunsAndSignalsThroughTheUpgrade()
    {
        await using var db = await UpgradeDatabase.CreateAsync();
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var empty = await PlanAsync(source);
        await Assert.That(empty.State).IsEqualTo("empty");
        await InstallReleasedStoreAsync(source);

        var released = await PlanAsync(source);
        await Assert.That(released.State).IsEqualTo("pending");
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_workflow_history.history")).IsEqualTo(3L);
        await Assert.That(released.Apply.SequenceEqual(empty.Apply.Skip(3))).IsTrue();
        await ExecuteAsync(source, Seed);
        await ExecuteAsync(source, """
            UPDATE bifrost_server.workflow_run
            SET staged_dispatch = '{"jobName":"take","jobVersion":2,"operationKey":"op","requestSchemaId":"in","deadlineUtc":"2031-01-01T00:00:00Z","request":{"keep":null},"pool":"p","fairnessKey":"f"}'
            WHERE scope = 'scope-run';
            UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch = '{"j":"pay","k":"paid","q":null}';
            """);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(async () => await ServerWorkflowRuntime.InitializeStorageAsync(source));
        await Assert.That(refused).IsNotNull();
        await Assert.That(TestValue.Required(refused).Message).Contains("A server start does not upgrade it");
        await ApplyCurrentAsync(source, "workflow");
        await ServerWorkflowRuntime.InitializeStorageAsync(source);
        await ServerWorkflowRuntime.InitializeStorageAsync(source);

        var current = await PlanAsync(source);
        await Assert.That(current.State).IsEqualTo("current");
        await WorkflowStoreTests.VerifyHistoryAsync(source, empty.Apply);
        await Assert.That(await ScalarAsync<bool>(
            source,
            """
            SELECT wake_at = (SELECT lease_expires_at FROM bifrost_server.workflow_run WHERE scope = 'scope-run')
                AND wake_at > observed_at
            FROM bifrost_server.read_wake_plan_v1('', ARRAY['default'], ARRAY[1], ARRAY[1], ARRAY[]::text[], NULL, NULL)
            """)).IsTrue();
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_server.workflow_run")).IsEqualTo(2L);
        await Assert.That(await ScalarAsync<bool>(
            source,
            """
            SELECT bool_and(run.format = 0)
                AND count(*) FILTER (WHERE run.status = 'Waiting' AND run.revision = 4 AND run.current_node = 'approve'
                    AND run.generation = 3) = 1
                AND count(*) FILTER (WHERE run.status = 'Running' AND run.lease_id IS NOT NULL) = 1
            FROM bifrost_server.workflow_run run
            """)).IsTrue();
        await Assert.That(await ScalarAsync<bool>(
            source,
            """
            SELECT count(*) = 2
                AND count(*) FILTER (WHERE deduplication_id = 'sig-1' AND signal_name = 'paid' AND NOT consumed
                    AND payload::jsonb = '{"amount":12}'::jsonb) = 1
                AND count(*) FILTER (WHERE deduplication_id = 'sig-2' AND consumed) = 1
            FROM bifrost_server.workflow_signal
            """)).IsTrue();
        await Assert.That(await ScalarAsync<bool>(source, """
            SELECT staged_dispatch::jsonb = '{"j":"take","v":2,"k":"op","s":"in","u":"2031-01-01T00:00:00Z","q":{"keep":null},"o":"p","f":"f"}'::jsonb
            FROM bifrost_server.workflow_run WHERE scope = 'scope-run'
            """)).IsTrue();
        await Assert.That(await ScalarAsync<bool>(source, """
            SELECT staged_dispatch::jsonb = '{"j":"pay","k":"paid","q":null}'::jsonb
            FROM bifrost_server.workflow_checkpoint WHERE revision = 4
            """)).IsTrue();
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_server.workflow_checkpoint WHERE state_envelope::jsonb = '{\"order\":7}'::jsonb AND revision = 4")).IsEqualTo(1L);
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_server.workflow_operator_event")).IsEqualTo(1L);
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_server.workflow_slot")).IsEqualTo(1L);
        await Assert.That(await ScalarAsync<long>(source, "SELECT count(*) FROM bifrost_server.deployment WHERE deployment_id = 'dep-1'")).IsEqualTo(1L);
    }

    /// <summary>
    /// A store with runs takes the delivery index and the pinned lookups (#657). The index is not unique, and it holds only
    /// the runs with a delivery id: two runs of one delivery id, a value that is no id, and runs without one all upgrade.
    /// A server start refuses the older store and leaves it as it was.
    /// </summary>
    /// <param name="installed">The last migration of the store before the upgrade.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(LastReleasedMigration)]
    [Arguments(LastMigrationWithoutTheDeliveryIndex)]
    public async Task StoreWithDeliveriesTakesTheDeliveryIndexAndKeepsItsRows(string installed)
    {
        await using var db = await UpgradeDatabase.CreateAsync();
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await InstallReleasedStoreAsync(source, installed);
        await ExecuteAsync(source, Seed);
        await ExecuteAsync(source, """
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, run_origin)
            SELECT 'tenant-a', 'orders', 1, 'delivered-' || g, gen_random_uuid(), 'dep-1', 'digest', 1, 1, 'Completed',
                   CASE WHEN g <= 2 THEN '{"d":"00000000-0000-0000-0000-0000000000d1"}'::jsonb
                        WHEN g = 3 THEN '{"d":"no id"}'::jsonb
                        WHEN g = 4 THEN '{"s":"orders"}'::jsonb END
            FROM generate_series(1, 100) AS g
            """);
        const string runs = "SELECT md5(string_agg(scope || run_id || revision || COALESCE(run_origin::text, ''), ',' ORDER BY scope)) FROM bifrost_server.workflow_run";
        string before = await ScalarAsync<string>(source, runs);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(async () => await ServerWorkflowRuntime.InitializeStorageAsync(source));
        await Assert.That(refused!.Message).Contains("A server start does not upgrade it");
        await Assert.That(await ScalarAsync<bool>(source, "SELECT to_regclass('bifrost_server.workflow_run_delivery_idx') IS NULL")).IsTrue();
        await ApplyCurrentAsync(source, "workflow");
        await ServerWorkflowRuntime.InitializeStorageAsync(source);

        await Assert.That((await PlanAsync(source)).State).IsEqualTo("current");
        await Assert.That(await ScalarAsync<string>(source, runs)).IsEqualTo(before);
        await Assert.That(await ScalarAsync<string>(
            source,
            """
            SELECT i.indisunique || ':' || i.indisvalid || ':' || c.reltuples || ':' || (SELECT count(*) FROM bifrost_server.workflow_run)
            FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid
            WHERE c.oid = 'bifrost_server.workflow_run_delivery_idx'::regclass
            """)).IsEqualTo("false:true:3:102");
    }

    /// <summary>
    /// The helper counts exchanges. A code path that sends one query passes a gate of one and fails a gate of one when
    /// it sends a second query: this is the broken control of the gate.
    /// </summary>
    [Test]
    public async Task TheExchangeGateFailsWhenOneQueryIsAdded()
    {
        await using var db = await UpgradeDatabase.CreateAsync();
        await using var counted = Bifrost.Tests.Shared.ExchangeCounter.Open(db.ConnectionString);

        await counted.ExpectAsync(1, async source => await ScalarAsync<int>(source, "SELECT 1"));
        await counted.ExpectAsync(
            1,
            async source =>
            {
                await using var batch = source.CreateBatch();
                batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT 1"));
                batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT 2"));
                await batch.ExecuteNonQueryAsync();
            });
        await counted.ExpectAsync(0, static _ => Task.CompletedTask);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await counted.ExpectAsync(
                1,
                async source =>
                {
                    await ScalarAsync<int>(source, "SELECT 1");
                    await ScalarAsync<int>(source, "SELECT 2");
                }));

        await Assert.That(error).IsNotNull();
        await Assert.That(TestValue.Required(error).Message).Contains("sent 2 exchanges");
    }

    private static async Task InstallReleasedStoreAsync(NpgsqlDataSource source, string migration = LastReleasedMigration)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using (var allocatorTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await new PostgresAllocator().InitializeAsync(allocatorTx, CancellationToken.None);
            await FencedCommit.CommitOnceAsync(allocatorTx);
        }

        await using (var effectsTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), effectsTx);
            await FencedCommit.CommitOnceAsync(effectsTx);
        }

        await using var workflowTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await SchemaMigrator.ApplyAsync("workflow", migration, workflowTx);
        await FencedCommit.CommitOnceAsync(workflowTx);
    }

    private static Task ApplyCurrentAsync(NpgsqlDataSource dataSource, string store) =>
        ApplyToAsync(dataSource, store, SchemaMigrator.CurrentTarget(store));

    private static async Task ApplyToAsync(NpgsqlDataSource dataSource, string store, string target)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await SchemaMigrator.ApplyAsync(store, target, transaction);
        await FencedCommit.CommitOnceAsync(transaction);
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
        object value = await command.ExecuteScalarAsync()
            ?? throw new InvalidOperationException("Scalar query returned null.");
        return (T)value;
    }

    private const string Seed = """
        INSERT INTO bifrost_server.deployment (tenant, deployment_id, deployment_name, base_uri, protocol_version, graph_digest, manifest)
        VALUES ('tenant-a', 'dep-1', 'orders', 'https://worker.test', '1', 'digest', '{}'::jsonb);
        INSERT INTO bifrost_server.workflow_run
            (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, current_node)
        VALUES ('tenant-a', 'orders', 1, 'scope-wait', '00000000-0000-0000-0000-0000000000a1', 'dep-1', 'digest', 3, 4, 'Waiting', 'approve');
        INSERT INTO bifrost_server.workflow_run
            (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status,
             current_node, active_work_id, lease_id, lease_expires_at)
        VALUES ('tenant-a', 'orders', 1, 'scope-run', '00000000-0000-0000-0000-0000000000a2', 'dep-1', 'digest', 1, 1, 'Running',
             'step', gen_random_uuid(), gen_random_uuid(), now() + interval '1 hour');
        INSERT INTO bifrost_server.workflow_slot (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
        SELECT tenant, active_work_id, gen_random_uuid(), 'default', workflow_name, workflow_version, scope, now()
        FROM bifrost_server.workflow_run WHERE scope = 'scope-run';
        INSERT INTO bifrost_server.workflow_checkpoint
            (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations)
        VALUES ('00000000-0000-0000-0000-0000000000a1', 4, 3, 'approve', 'effect', '{"order":7}'::jsonb, '{}'::jsonb);
        INSERT INTO bifrost_server.workflow_operator_event
            (tenant, workflow_name, workflow_version, scope, action, prior_generation, new_generation, revision)
        VALUES ('tenant-a', 'orders', 1, 'scope-wait', 'pause', 2, 3, 4);
        INSERT INTO bifrost_server.workflow_signal
            (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload, consumed)
        VALUES ('tenant-a', 'orders', 1, 'scope-wait', 'sig-1', 'paid', '{"amount":12}'::jsonb, false),
               ('tenant-a', 'orders', 1, 'scope-wait', 'sig-2', 'paid', '{}'::jsonb, true);
        """;

    private sealed class UpgradeDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string name;

        private UpgradeDatabase(string adminConnectionString, string name, string connectionString)
        {
            this.adminConnectionString = adminConnectionString;
            this.name = name;
            this.ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async Task<UpgradeDatabase> CreateAsync()
        {
            string baseConnection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } value
                ? value
                : throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN: a database case that does not run is a failure.");
            string name = $"bifrost_upg_{Guid.NewGuid():N}";
            await using (var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnection))
            {
                var admin = adminScope.Connection;
                await using var create = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name), admin);
                await create.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnection) { Database = name };
            return new UpgradeDatabase(baseConnection, name, builder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var admin = adminScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
