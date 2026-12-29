using System.Diagnostics;
using System.Globalization;

using Bifrost.Durable.RabbitMQ;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "105")]
    public async Task MaterializationsResumeAtScale()
    {
        const string variable = "BIFROST_TEST_ASSET_DB";
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        if (Environment.GetEnvironmentVariable(variable) is { } connection)
        {
            await using var child = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            await MaterializeAsync(child, "restart", 743, token);
            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            return;
        }

        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        var pooled = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = true }.ConnectionString;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(pooled);
        await new DeliveryReceiver(source, "assets", true).InstallAsync(token);
        await using var create = source.CreateCommand("""
            CREATE TABLE graph(id int PRIMARY KEY, parent int, sibling int, delivery uuid NOT NULL);
            INSERT INTO graph SELECT id, NULLIF(id/2,0), CASE WHEN id>2 AND id%2=1 THEN id-1 END,
                gen_random_uuid() FROM generate_series(1,1700) AS id;
            CREATE TABLE assets(run text, id int, written bigint GENERATED ALWAYS AS IDENTITY, value bigint NOT NULL,
                PRIMARY KEY(run,id));
            """);
        await create.ExecuteNonQueryAsync(token);
        await MaterializeAsync(source, "clean", 1700, token);
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            ArgumentList =
            {
                typeof(ProducerTests).Assembly.Location, "--treenode-filter",
                "/*/*/ProducerTests/" + nameof(MaterializationsResumeAtScale),
            },
            Environment = { [variable] = pooled },
        };
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await using var count = source.CreateCommand("SELECT count(*) FROM assets WHERE run='restart'");
            await WaitForAsync(process, async () => (long)((await count.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value.")) == 743, token);
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync();
        }

        await using var reopened = BifrostNpgsqlDataSourceDefaults.CreatePooled(pooled);
        await Assert.That(await MaterializeAsync(reopened, "restart", 1700, token)).IsEqualTo(957);
        await using var verify = reopened.CreateCommand("""
            SELECT count(*) FROM graph g
            JOIN assets a ON a.id=g.id AND a.run='restart'
            JOIN assets clean ON clean.id=g.id AND clean.run='clean' AND clean.value=a.value
            LEFT JOIN assets parent ON parent.id=g.parent AND parent.run=a.run
            LEFT JOIN assets sibling ON sibling.id=g.sibling AND sibling.run=a.run
            WHERE (g.parent IS NULL OR parent.written < a.written)
              AND (g.sibling IS NULL OR sibling.written < a.written)
              AND (g.id>743 OR a.written<=2443)
            """);
        await Assert.That(await verify.ExecuteScalarAsync(token)).IsEqualTo(1700L);
    }

    private static async Task<int> MaterializeAsync(NpgsqlDataSource source, string run, int limit, CancellationToken token)
    {
        var receiver = new DeliveryReceiver(source, run, true);
        await using var read = source.CreateCommand("SELECT id,delivery FROM graph WHERE id <= $1 ORDER BY id");
        PgParamBuilder.For(read.Parameters).Int(limit);
        await using var rows = await read.ExecuteReaderAsync(token);
        var applied = 0;
        while (await rows.ReadAsync(token))
        {
            int id = rows.GetInt32(0);
            var key = id.ToString(CultureInfo.InvariantCulture);
            var delivery = new ProducerDelivery(rows.GetGuid(1), rows.GetGuid(1), run, key, "assets", "scheduler", key, null, null);
            if (await receiver.ApplyAsync(delivery, async tx =>
            {
                await using var sql = new NpgsqlCommand("""
                    INSERT INTO assets(run,id,value)
                    SELECT $1,g.id,(coalesce(p.value,0)*17+coalesce(s.value,0)+g.id)%1000000007
                    FROM graph g
                    LEFT JOIN assets p ON p.id=g.parent AND p.run=$1
                    LEFT JOIN assets s ON s.id=g.sibling AND s.run=$1
                    WHERE g.id=$2 AND (g.parent IS NULL OR p.id IS NOT NULL) AND (g.sibling IS NULL OR s.id IS NOT NULL)
                    """, tx.Connection, tx);
                PgParamBuilder.For(sql.Parameters)
                    .Text(run)
                    .Int(id);
                if (await sql.ExecuteNonQueryAsync(token) != 1) throw new InvalidOperationException("Missing asset dependency.");
            }, token)) applied++;
        }

        return applied;
    }
}
