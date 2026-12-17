using Bifrost.Durable.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    // Original #587 DDL and delivery statement. Run them unchanged against the upgraded schema too.
    [Test]
    [Property("Consumer", "133")]
    public async Task UpgradePreservesLockOrder()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = deadline.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var old = NpgsqlDataSource.Create(db.ConnectionString);
        await using var current = NpgsqlDataSource.Create(db.ConnectionString);
        var store = Store(current);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.VerifyWriterSchemaAsync(ct));
        await using var install = old.CreateCommand("""
            SELECT pg_advisory_xact_lock(581001);
            CREATE SCHEMA IF NOT EXISTS bifrost_producer;
            CREATE TABLE IF NOT EXISTS bifrost_producer.command (
                tenant text NOT NULL, command_id uuid NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (tenant, command_id));
            CREATE TABLE IF NOT EXISTS bifrost_producer.delivery (
                sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, tenant text NOT NULL, command_id uuid NOT NULL,
                delivery_id uuid NOT NULL UNIQUE, ordering_key text NOT NULL, destination text NOT NULL,
                origin text NOT NULL, occurrence text, policy_revision bigint, payload text NOT NULL,
                created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                state text NOT NULL DEFAULT 'pending', attempts integer NOT NULL DEFAULT 0,
                eligible_at timestamptz NOT NULL DEFAULT clock_timestamp(), lease_id uuid, lease_until timestamptz,
                FOREIGN KEY (tenant, command_id) REFERENCES bifrost_producer.command);
            CREATE INDEX IF NOT EXISTS producer_pending_key ON bifrost_producer.delivery (tenant, ordering_key, sequence)
                WHERE state <> 'delivered';
            CREATE TABLE entries(id int PRIMARY KEY,value integer NOT NULL);
            INSERT INTO entries VALUES (1,0),(2,0);
            """);
        await install.ExecuteNonQueryAsync(ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.VerifyWriterSchemaAsync(ct));

        async Task LegacyAsync(Guid id, int first)
        {
            await using var connection = await old.OpenConnectionAsync(ct);
            await using var tx = await connection.BeginTransactionAsync(ct);
            await using var insert = new NpgsqlCommand("""
                INSERT INTO bifrost_producer.command (tenant,command_id) VALUES ('red',$1) ON CONFLICT DO NOTHING
                """, connection, tx);
            insert.Parameters.AddWithValue(id);
            if (await insert.ExecuteNonQueryAsync(ct) == 0) return;
            await using var locks = new NpgsqlCommand("""
                SELECT pg_advisory_xact_lock(k) FROM (
                    SELECT DISTINCT hashtextextended($1 || '/' || name, 581002) AS k
                    FROM unnest($2::text[]) AS names(name) ORDER BY k
                ) ordered
                """, connection, tx);
            locks.Parameters.AddWithValue("red");
            locks.Parameters.AddWithValue(new[] { $"acct-{first}", $"acct-{3 - first}" });
            await locks.ExecuteNonQueryAsync(ct);
            foreach (int row in new[] { first, 3 - first })
            {
                await using var write = new NpgsqlCommand("UPDATE entries SET value=value+1 WHERE id=$1", connection, tx);
                write.Parameters.AddWithValue(row);
                await write.ExecuteNonQueryAsync(ct);
                await using var publish = new NpgsqlCommand("""
                    WITH locked AS MATERIALIZED (SELECT pg_advisory_xact_lock(hashtextextended($1 || '/' || $4, 581002)))
                    INSERT INTO bifrost_producer.delivery
                        (tenant, command_id, delivery_id, ordering_key, destination, origin, payload, occurrence, policy_revision)
                    SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9 FROM locked
                    """, connection, tx);
                publish.Parameters.AddWithValue("red");
                publish.Parameters.AddWithValue(id);
                publish.Parameters.AddWithValue(Guid.NewGuid());
                publish.Parameters.AddWithValue($"acct-{row}");
                publish.Parameters.AddWithValue("account");
                publish.Parameters.AddWithValue("legacy");
                publish.Parameters.AddWithValue("{}");
                publish.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, DBNull.Value);
                publish.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Bigint, DBNull.Value);
                await publish.ExecuteNonQueryAsync(ct);
            }

            await tx.CommitAsync(ct);
        }

        await Task.WhenAll(Enumerable.Range(0, 8).Select(i => LegacyAsync(Guid.NewGuid(), i % 2 + 1)));
        await store.InstallAsync(ct);
        await store.VerifyWriterSchemaAsync(ct);
        var ids = Enumerable.Range(0, 40).Select(_ => Guid.NewGuid()).ToArray();
        Task RunAsync(int i) => i % 2 == 0 ? LegacyAsync(ids[i], 1) :
            store.ExecuteOrderedAsync("red", ids[i], ["acct-2", "acct-1"], 1, async session =>
            {
                await using var context = new Orders(session.Connection);
                await session.EnlistAsync(context, ct);
                foreach (int row in new[] { 2, 1 })
                {
                    await context.Database.ExecuteSqlAsync($"UPDATE entries SET value=value+1 WHERE id={row}", ct);
                    await session.PublishAsync(context, new("account", $"acct-{row}", "current", "{}"), ct);
                }
            }, ct);
        await Task.WhenAll(Enumerable.Range(0, ids.Length).Select(RunAsync));
        await Task.WhenAll(Enumerable.Range(0, ids.Length).Select(RunAsync));
        await Assert.That(await CountsAsync(current)).IsEqualTo("2/48/96");
        await using var verify = current.CreateCommand("SELECT bool_and(value=48) FROM entries");
        await Assert.That((bool)(await verify.ExecuteScalarAsync(ct))!).IsTrue();
        await using var incompatible = current.CreateCommand("ALTER TABLE bifrost_producer.delivery ALTER COLUMN partition_sequence TYPE integer");
        await incompatible.ExecuteNonQueryAsync(ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.VerifyWriterSchemaAsync(ct));
    }
}
