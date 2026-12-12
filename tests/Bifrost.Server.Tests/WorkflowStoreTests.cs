// =============================================================================
// <copyright file="WorkflowStoreTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The server's tables and lane functions are the versioned <c>workflow</c> store (#533 DR-1): the server applies it
/// through the migrator, adopts an unversioned schema of the same shape, and stops on any other shape.
/// </summary>
public sealed class WorkflowStoreTests
{
    [Test]
    public async Task FreshDatabaseGetsTheWorkflowStoreAndASecondStartChangesNothing()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var dataSource = NpgsqlDataSource.Create(db.ConnectionString);

        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);
        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);

        var plan = await PlanAsync(dataSource);
        await Assert.That(plan.State).IsEqualTo("current");
        await Assert.That(await ScalarAsync<long>(dataSource, "SELECT count(*) FROM bifrost_workflow_history.history")).IsEqualTo(1L);
        await Assert.That(await ScalarAsync<long>(
            dataSource,
            "SELECT count(*) FROM pg_proc WHERE pronamespace = 'bifrost_server'::regnamespace AND proname IN (" +
            "'hand_off_v1', 'finish_carriers_v1', 'hand_off_lease_v1', 'advance_leases_v1', 'release_slot_v1', " +
            "'claim_expired_leases_v1', 'materialize_carrier_v1', 'lower_pool_counts_v1')"))
            .IsEqualTo(8L);
        await Assert.That(await ScalarAsync<long>(dataSource, "SELECT count(*) FROM bifrost_server.workflow_slot")).IsEqualTo(0L);
    }

    [Test]
    public async Task UnversionedSchemaOfTheSameShapeIsAdoptedWithItsRows()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var dataSource = NpgsqlDataSource.Create(db.ConnectionString);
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
        await Assert.That(before.Adopt.Count).IsEqualTo(1);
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
    [Arguments("ALTER FUNCTION bifrost_server.hand_off_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], timestamptz[], interval) RESET jit")]
    public async Task UnknownSchemaShapeStopsTheServer(string change)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var dataSource = NpgsqlDataSource.Create(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(dataSource);
        await ExecuteAsync(dataSource, change);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ServerWorkflowRuntime.InitializeStorageAsync(dataSource));

        await Assert.That(error!.Message).Contains("Unrecognized workflow schema shape");
    }

    private static async Task<SchemaPlan> PlanAsync(NpgsqlDataSource dataSource)
    {
        await using var connection = await dataSource.OpenConnectionAsync();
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
            await using (var conn = new NpgsqlConnection(baseConnectionString))
            {
                await conn.OpenAsync();
                await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", conn);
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
            NpgsqlConnection.ClearAllPools();
            await using var conn = new NpgsqlConnection(this.adminConnectionString);
            await conn.OpenAsync();
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{this.dbName}\" WITH (FORCE)", conn);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
