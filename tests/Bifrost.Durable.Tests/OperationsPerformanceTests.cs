using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Server;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

[OperationsPerformanceTests.RequiresBenchmark]
[NotInParallel("operations-benchmark")]
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class OperationsPerformanceTests
{
    private const string Tenant = "bench";
    private const string RootVariable = "BIFROST_INSPECTION_BENCH";
    private static string? Root => Environment.GetEnvironmentVariable(RootVariable);
    private static int Scale => int.Parse(Environment.GetEnvironmentVariable("BIFROST_INSPECTION_SCALE") ?? throw new InvalidOperationException("Expected non-null value."), CultureInfo.InvariantCulture);
    private static int Pair => int.Parse(Environment.GetEnvironmentVariable("BIFROST_INSPECTION_PAIR") ?? throw new InvalidOperationException("Expected non-null value."), CultureInfo.InvariantCulture);
    private static string Prefix => Path.Combine(
        Root ?? throw new InvalidOperationException($"Set {RootVariable} to the benchmark output directory."),
        $"scale-{Scale}-pair-{Pair}");

    internal sealed class RequiresBenchmarkAttribute() : SkipAttribute("Requires the isolated inspection benchmark job.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) => Task.FromResult(string.IsNullOrEmpty(Root));
    }

    [Test]
    [Property("Consumer", "303")]
    public async Task SearchScalesToSevenHundred()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = DataSource(database.ConnectionString);
        var store = await PopulateAsync(source);
        await using var host = await WorkflowCoordinatorTests.OperationsHostAsync(store, Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        RunSearchV1[] queries =
        [
            new() { Limit = 50, Definition = "job-1" },
            new() { Limit = 50, Status = "Failure" },
            new() { Limit = 50, Tags = ["app:region=7"] },
            new() { Limit = 50, Definition = "job-1", Status = "Failure", Tags = ["app:region=1"] },
        ];
        const string Expected = "SELECT array_agg(id ORDER BY n ASC,id) FROM seed WHERE ";
        const string Plan = """
            EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT run_id,definition,status,started_at,completed_at,origin,source,tags
            FROM bifrost_allocation.operations_run WHERE service_schema='public' AND tenant='bench' AND
            """;
        const string Order = """
            AND pg_visible_in_snapshot(born,pg_current_snapshot()) AND (retired IS NULL OR NOT pg_visible_in_snapshot(retired,pg_current_snapshot()))
            ORDER BY started_at,run_id LIMIT 51
            """;
        const string Job = " definition='job-1' ";
        const string Failure = " status='Failure' ";
        const string Tagged = " tags @> ARRAY['app:region=7'] ";
        const string Combined = " definition='job-1' AND status='Failure' AND tags @> ARRAY['app:region=1'] ";
        (string Truth, string Explain)[] checks =
        [
            (Expected + Job, Plan + Job + Order),
            (Expected + Failure, Plan + Failure + Order),
            (Expected + Tagged, Plan + Tagged + Order),
            (Expected + Combined, Plan + Combined + Order),
        ];
        var latencies = new List<double>();
        for (int index = 0; index < queries.Length; index++)
        {
            var item = queries[index];
            var selected = new List<Guid>();
            do
            {
                var page = await client.SearchRunsAsync(item);
                CollectSelected(selected, page);
                item = item with { Cursor = page.Cursor };
            }
            while (item.Cursor is not null);

            await using var expected = source.CreateCommand(checks[index].Truth);
            var truth = (Guid[])((await expected.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(selected.SequenceEqual(truth)).IsTrue();
            await using var plan = source.CreateCommand(checks[index].Explain);
            await File.WriteAllTextAsync($"{Prefix}-plan-{index}.json", (string)((await plan.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
            for (int sample = 0; sample < 40; sample++)
            {
                var start = Stopwatch.GetTimestamp();
                var page = await client.SearchRunsAsync(queries[index]);
                latencies.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                await Assert.That(page.Runs.Count).IsEqualTo(Math.Min(truth.Length, 50));
            }
        }

        await File.WriteAllTextAsync(Prefix + "-search.json", JsonSerializer.Serialize(latencies));
        await Assert.That(latencies.Order().ElementAt(151)).IsLessThan(250d);

        static void CollectSelected(List<Guid> selected, RunSearchPageV1 page)
        {
            selected.AddRange(page.Runs.Select(x => Guid.Parse(x.RunId)));
        }
    }

    [Test]
    [Property("Consumer", "254")]
    public async Task FrequentReadsAreBounded()
    {
        foreach (var enabled in new[] { Pair % 2 == 0, Pair % 2 != 0 })
        {
            await RunPhaseAsync(enabled);
        }

        static async Task RunPhaseAsync(bool enabled)
        {
            await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
            await using var source = DataSource(database.ConnectionString);
            var store = await PopulateAsync(source);
            await using var host = await WorkflowCoordinatorTests.OperationsHostAsync(store, Tenant);
            using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
            var client = new BifrostClient(http);
            var allocator = new PostgresAllocator();
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var connection = connectionScope.Connection;
            await using (var setup = await connection.BeginTransactionAsync())
            {
                await allocator.InitializeAsync(setup);
                await allocator.SetGenerationAsync(setup, Tenant, "load", 1);
                await FencedCommit.CommitOnceAsync(setup);
            }

            var query = new RunSearchV1 { Limit = 50, Status = "Failure", Descending = true };
            for (var i = 0; i < 50; i++)
            {
                await DispatchAsync();
                if (i % 10 != 0)
                {
                    continue;
                }

                await client.SearchRunsAsync(query);
            }

            await using var stats = source.CreateCommand("""
                SELECT sum(calls)::bigint FROM pg_stat_statements
                WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
                """);
            var calls = (long)((await stats.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            using var process = Process.GetCurrentProcess();
            var cpu = process.TotalProcessorTime;
            var start = Stopwatch.GetTimestamp();
            var samples = new List<Sample>();
            int completed = 0;
            var length = TimeSpan.FromMinutes(10);
            var reads = MonitorAsync();
            while (Stopwatch.GetElapsedTime(start) < length)
            {
                await DispatchAsync();
                Interlocked.Increment(ref completed);
            }

            var elapsed = Stopwatch.GetElapsedTime(start);
            await reads;
            var result = new
            {
                Scale, Pair, enabled, completed, duration = elapsed.TotalSeconds,
                throughput = completed / elapsed.TotalSeconds,
                cpu = (process.TotalProcessorTime - cpu).TotalSeconds,
                statements = (long)((await stats.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")) - calls, samples,
            };
            await File.WriteAllTextAsync($"{Prefix}-{(enabled ? "read" : "baseline")}.json", JsonSerializer.Serialize(result));
            await Assert.That(samples.Count).IsEqualTo(600);
            if (enabled)
            {
                await AssertReadLatencyAsync(samples);
            }

            async Task MonitorAsync()
            {
                for (var second = 0; second < 600; second++)
                {
                    var remaining = TimeSpan.FromSeconds(second) - Stopwatch.GetElapsedTime(start);
                    if (remaining > TimeSpan.Zero) await Task.Delay(remaining);
                    var stamp = Stopwatch.GetTimestamp();
                    double? age = null;
                    if (enabled)
                    {
                        var page = await client.SearchRunsAsync(query);
                        if (page.Runs.Count != 50) throw new InvalidOperationException("Missing search results.");
                        age = (DateTimeOffset.UtcNow - DateTimeOffset.Parse(page.ObservedAt, CultureInfo.InvariantCulture)).TotalMilliseconds;
                    }

                    samples.Add(new(Stopwatch.GetElapsedTime(start).TotalSeconds, Volatile.Read(ref completed),
                        Stopwatch.GetElapsedTime(stamp).TotalMilliseconds, age));
                }
            }

            async Task DispatchAsync()
            {
                var id = Guid.NewGuid();
                var request = new AllocationRequest(Tenant, "load", 1, id, "bench", id.ToString("N"), "{}", DateTimeOffset.UtcNow.AddMinutes(5));
                await using var tx = await connection.BeginTransactionAsync();
                await allocator.RecordIntentAsync(tx, request);
                var admitted = await allocator.AdmitAsync(tx, request, new() { Pool = 8, PerTenant = 8 });
                var lease = (await allocator.ClaimAsync(tx, Tenant, (admitted.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId, TimeSpan.FromMinutes(1))) ?? throw new InvalidOperationException("Expected non-null value.");
                var outcome = await allocator.CompleteAsync(tx, Tenant, lease.WorkId, lease.LeaseId, new(AllocationOutcomeKind.Succeeded, "{}"));
                if (outcome.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Unexpected allocation disposition.");
                await FencedCommit.CommitOnceAsync(tx);
            }
        }

        static async ValueTask AssertReadLatencyAsync(List<Sample> samples)
        {
            await Assert.That(samples.Select(x => x.Milliseconds).Order().ElementAt(569)).IsLessThan(250d);
        }
    }

    private static NpgsqlDataSource DataSource(string connection) =>
        BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(connection) { Pooling = true, MaxAutoPrepare = 100 }.ConnectionString);

    internal static async Task<OperationsStore> PopulateAsync(NpgsqlDataSource database)
    {
        if (Scale is not (70 or 700)) throw new InvalidOperationException("Unrecognized benchmark scale.");
        await using var setup = database.CreateCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
        await setup.ExecuteNonQueryAsync();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(database))
        await using (var migration = await connectionScope.Connection.BeginTransactionAsync())
        {
            await Bifrost.Schema.SchemaMigrator.ApplyAsync("allocator", Bifrost.Schema.SchemaMigrator.CurrentTarget("allocator"), migration);
            await Bifrost.Schema.SchemaMigrator.ApplyAsync("workflow", Bifrost.Schema.SchemaMigrator.CurrentTarget("workflow"), migration);
            await FencedCommit.CommitOnceAsync(migration);
        }

        var store = new OperationsStore(database, "public", RandomNumberGenerator.GetBytes(32));
        await store.InstallAsync();
        await using var seed = database.CreateCommand("""
            CREATE TABLE seed AS SELECT n,md5(n::text)::uuid AS id,'job-'||(n%@scale)::text AS definition,
                CASE WHEN n%3=1 THEN 'Failure' ELSE 'Running' END AS status,
                ARRAY['app:region='||(n%10)::text] AS tags
                FROM generate_series(1,@size) n;
            INSERT INTO bifrost_server.workflow_run(
                tenant,workflow_name,workflow_version,scope,run_id,deployment_id,graph_digest,generation,revision,
                status,started_at,service_schema)
                SELECT 'bench',definition,1,'scope-'||n::text,id,'bench','bench',1,1,
                    CASE WHEN status='Failure' THEN 'Failed' ELSE 'Running' END,
                    timestamptz '2026-01-01 UTC'+n*interval '1 second','public' FROM seed;
            UPDATE bifrost_allocation.operations_run r SET tags=r.tags||s.tags FROM seed s
                WHERE r.service_schema='public' AND s.id=r.run_id;
            ANALYZE bifrost_allocation.operations_run;
            """);
        PgParamBuilder.For(seed.Parameters).Int("scale", Scale).Int("size", Scale / 7 * 1000);
        seed.CommandTimeout = 180;
        await seed.ExecuteNonQueryAsync();
        return store;
    }

    private sealed record Sample(double At, int Completed, double Milliseconds, double? Age);
}
