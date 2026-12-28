using System.Diagnostics;
using System.Text.Json;

using Bifrost.Durable.RabbitMQ;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [RequiresBroker]
    [Property("Consumer", "129")]
    public async Task CleanupRemainsBounded()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(15));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = true, MaxPoolSize = 4 }.ConnectionString);
        await CreateStoreAsync(source);
        using var host = await StartSenderAsync();
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), []);
        var worker = new DeliveryWorker(source, "red", sender, 2, TimeSpan.Zero, TimeSpan.FromMinutes(1));
        await worker.InstallAsync(token);
        await using var setup = source.CreateCommand("""
            CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
            INSERT INTO bifrost_producer.command(tenant,command_id) VALUES ('red',gen_random_uuid());
            """);
        await setup.ExecuteNonQueryAsync(token);
        const int batch = 32;
        const int warm = 8;
        const int iterations = 100;
        const int due = (warm + iterations) * batch;
        var cell = await PairedStudy.RunAsync("retention", async large =>
        {
            int rows = large ? 1000000 : 10000;
            await using var reset = source.CreateCommand("TRUNCATE bifrost_producer.delivery RESTART IDENTITY");
            await reset.ExecuteNonQueryAsync(token);
            await using var insert = source.CreateCommand("""
                INSERT INTO bifrost_producer.delivery
                    (tenant,command_id,delivery_id,ordering_key,destination,origin,payload,state,eligible_at)
                SELECT tenant,command_id,gen_random_uuid(),'partition','history','sender','{}',
                    CASE WHEN i<=$2 OR i%2=0 THEN 'delivered' ELSE 'pending' END,
                    CASE WHEN i<=$2 THEN now()-interval '1 week' ELSE now() END
                FROM bifrost_producer.command,generate_series(1,$1) AS s(i)
                """);
            insert.CommandTimeout = 120;
            PgParamBuilder.For(insert.Parameters)
                .Int(rows)
                .Int(due);
            await insert.ExecuteNonQueryAsync(token);
            await using var analyze = source.CreateCommand("ANALYZE bifrost_producer.delivery");
            await analyze.ExecuteNonQueryAsync(token);
            await using var explain = source.CreateCommand("""
                EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT sequence FROM bifrost_producer.delivery
                WHERE tenant='red' AND state='delivered' AND eligible_at <= statement_timestamp()-interval '1 day'
                ORDER BY eligible_at,sequence LIMIT 32 FOR UPDATE SKIP LOCKED
                """);
            string plan = (string)((await explain.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(plan.Contains("producer_delivered_retention", StringComparison.Ordinal)).IsTrue();
            for (int i = 0; i < warm; ++i)
                await Assert.That(await worker.PruneDeliveredAsync(TimeSpan.FromDays(1), batch, token)).IsEqualTo(batch);
            var before = await PairedStudy.SnapshotAsync(source, token);
            var samples = new List<double>();
            for (int i = 0; i < iterations; ++i)
            {
                var start = Stopwatch.GetTimestamp();
                int changed = await worker.PruneDeliveredAsync(TimeSpan.FromDays(1), batch, token);
                samples.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                await Assert.That(changed).IsEqualTo(batch);
            }

            var cost = (await PairedStudy.SnapshotAsync(source, token)).Since(before);
            await Assert.That(await worker.PruneDeliveredAsync(TimeSpan.FromDays(1), batch, token)).IsZero();
            await using var remaining = source.CreateCommand("""
                SELECT count(*)=$1 AND count(*) FILTER (WHERE state='pending')=$1/2 AND min(sequence)=$2+1
                FROM bifrost_producer.delivery
                """);
            PgParamBuilder.For(remaining.Parameters)
                .Int(rows - due)
                .Int(due);
            await Assert.That((bool)((await remaining.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
            return new
            {
                rows, batch, due, samples, cost, plan = JsonElement.Parse(plan),
                p50 = PairedStudy.Percentile(samples, .50), p95 = PairedStudy.Percentile(samples, .95),
                p99 = PairedStudy.Percentile(samples, .99), throughput = iterations * batch * 1000 / samples.Sum(),
            };
        });
        await PairedStudy.SaveAsync("129", cell);
        await PairedStudy.BoundAsync(cell, t => t.p95, 2);
    }
}
