using System.Data;

using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Allocation;
using Bifrost.Schema;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class SchemaLineEndingTests
{
    [Test]
    public async Task RoutineBodiesStoredWithCrlfStillMatchTheCurrentShape()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        var server = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")) { Pooling = false };
        var name = "crlf_" + Guid.NewGuid().ToString("N");
        await using (var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(server.ConnectionString, ct))
        {
            var admin = adminScope.Connection;
            await using var create = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name), admin);
            await create.ExecuteNonQueryAsync(ct);
        }

        try
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(new NpgsqlConnectionStringBuilder(server.ConnectionString) { Database = name }.ConnectionString, ct);
            var connection = connectionScope.Connection;
            await using (var initialize = await connection.BeginTransactionAsync(ct))
            {
                await new PostgresAllocator().InitializeAsync(initialize, ct);
                await FencedCommit.CommitOnceAsync(initialize, ct);
            }

            await using (var rewrite = new NpgsqlCommand("""
                DO $rewrite$
                BEGIN
                    EXECUTE pg_catalog.replace(pg_catalog.pg_get_functiondef('bifrost_allocation.remember_lease()'::regprocedure), E'\n', E'\r\n');
                END
                $rewrite$
                """, connection))
            {
                await rewrite.ExecuteNonQueryAsync(ct);
            }

            await using (var probe = new NpgsqlCommand(
                "SELECT position(E'\\r' IN prosrc) > 0 FROM pg_catalog.pg_proc WHERE oid = 'bifrost_allocation.remember_lease()'::regprocedure",
                connection))
            {
                await Assert.That(await probe.ExecuteScalarAsync(ct) is true).IsTrue();
            }

            await using var plan = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            await Assert.That((await SchemaMigrator.PlanAsync("allocator", plan, ct)).State).IsEqualTo("current");
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(server.ConnectionString, CancellationToken.None);
            var admin = adminScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(name)} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }
}
