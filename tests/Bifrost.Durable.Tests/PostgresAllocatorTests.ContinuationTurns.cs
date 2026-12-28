using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Schema;

using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task ExistingReservationsUpgradeAsStarts()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, ct);
        var connection = connectionScope.Connection;
        await using (var old = await connection.BeginTransactionAsync(ct))
        {
            await SchemaMigrator.ApplyAsync("allocator", "20261204000048_LastClaim", old, ct);
            await FencedCommit.CommitOnceAsync(old, ct);
        }

        await this.SeedFifoRowsAsync(connection, "upgrade", 3, _ => false);
        await using var tx = await connection.BeginTransactionAsync(ct);
        await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
        await using var read = new NpgsqlCommand("SELECT count(*) FROM bifrost_allocation.intent WHERE NOT is_continuation", connection, tx);
        await Assert.That(await read.ExecuteScalarAsync(ct)).IsEqualTo(3L);
        await FencedCommit.CommitOnceAsync(tx, ct);
    }
}
