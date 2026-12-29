using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [Property("Consumer", "137")]
    public async Task FreshStoreHasUsableStatistics()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        var ct = deadline.Token;
        await using var template = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        const string pool = "new-store";
        List<Guid> expected;
        await using (var setupScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(template.ConnectionString, ct))
        {
            var setup = setupScope.Connection;
            await using (var tx = await setup.BeginTransactionAsync(ct))
            {
                await this.allocator.InitializeAsync(tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await ExecuteAsync(setup, null, """
                CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
                ALTER TABLE bifrost_allocation.workflow_pending SET (autovacuum_enabled=false);
                ALTER TABLE bifrost_allocation.intent SET (autovacuum_enabled=false);
                """);
            expected = await this.SeedFifoRowsAsync(setup, pool, 8192, _ => false);
            await ExecuteAsync(setup, null, "SET ROLE pg_read_all_data");
            await Assert.That(await PostgresAllocator.PrepareStatisticsAsync(setup, ct)).IsFalse();
        }

        var cell = await PairedStudy.RunAsync("first-grant", async prepare =>
        {
            await using var db = await template.CloneAsync();
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var connection = connectionScope.Connection;
            const string stats = """
                SELECT count(DISTINCT tablename) FROM pg_stats
                WHERE schemaname='bifrost_allocation' AND tablename IN ('intent','workflow_pending')
                """;
            await Assert.That((long)((await ExecuteAsync(connection, null, stats)) ?? throw new InvalidOperationException("Expected non-null value."))).IsZero();
            var start = Stopwatch.GetTimestamp();
            if (prepare) await Assert.That(await PostgresAllocator.PrepareStatisticsAsync(connection, ct)).IsTrue();
            double preparation = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            await Assert.That((long)TestValue.Required(await ExecuteAsync(connection, null, stats))).IsEqualTo(prepare ? 2L : 0L);
            var before = await PairedStudy.SnapshotAsync(source, ct);
            var samples = new List<double>();
            for (int i = 0; i < 24; i++)
            {
                var tick = Stopwatch.GetTimestamp();
                var grants = await ClaimFifoAsync(connection, pool, 8);
                samples.Add(Stopwatch.GetElapsedTime(tick).TotalMilliseconds);
                await Assert.That(grants.SequenceEqual(expected.Take(8))).IsTrue();
            }

            var cost = (await PairedStudy.SnapshotAsync(source, ct)).Since(before);
            var plan = await ExplainGenericFunctionPlanAsync(connection, "lock_wake_fifo");
            var scan = PlanSection(plan, "CTE locked");
            await Assert.That(scan.Any(l => l.Contains("workflow_pending_fifo on workflow_pending", StringComparison.Ordinal))).IsTrue();
            await Assert.That(scan.Any(l => l.Contains("Sort", StringComparison.Ordinal))).IsFalse();
            return new
            {
                prepare, preparation, plan, samples, cost, first = samples[0],
                p50 = PairedStudy.Percentile(samples, .5), p95 = PairedStudy.Percentile(samples, .95),
                p99 = PairedStudy.Percentile(samples, .99),
            };
        });
        await PairedStudy.SaveAsync("137", cell);
    }
}
