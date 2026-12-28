using System.Collections.Concurrent;
using System.Diagnostics;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Npgsql;
using Wolverine;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [PostgresDispatchBenchmark.DispatchBenchmarkRequested]
    public async Task DrainHostedGrantNext()
    {
        int jobs = int.Parse(Environment.GetEnvironmentVariable("BENCH_JOBS") ?? throw new InvalidOperationException("Expected non-null value."));
        string output = Environment.GetEnvironmentVariable("BIFROST_PG_DISPATCH_CSV") ?? throw new InvalidOperationException("Expected non-null value.");
        string? stage = Environment.GetEnvironmentVariable("BENCH_HOST_STAGE");
        if (stage is not (null or "seed" or "drain")) throw new InvalidOperationException("Unknown hosted benchmark stage");
        using var timeout = new CancellationTokenSource(TimeSpan.FromHours(2));
        if (stage != "seed") await this.MeasureHostedGrantNextAsync(200, output + ".warm", null, timeout.Token);
        await this.MeasureHostedGrantNextAsync(jobs, output, stage, timeout.Token);
    }

    private async Task MeasureHostedGrantNextAsync(int count, string path, string? phase, CancellationToken ct)
    {
        var trace = count <= 2048 ? new HostedTrace() : null;
        string schema = phase == "drain" ? await File.ReadAllTextAsync(path + ".schema", ct) : "h" + Guid.NewGuid().ToString("N");
        if (schema.Length != 33 || schema[0] != 'h' || !Guid.TryParseExact(schema[1..], "N", out _))
            throw new InvalidOperationException("Invalid staged workflow schema");
        string pool = "pool" + schema;
        var limits = new AllocationLimits { Pool = 4, PerTenant = 4, FairnessKey = new() { Pending = count, Concurrency = 1 }, RelaxedPriority = new(4, 4) };
        var visits = new Dictionary<Guid, DispatchAddress>();
        if (phase != "drain")
        {
            await SeedHostedBacklogAsync(count, limits, pool, schema, trace, visits);
        }

        if (phase == "seed")
        {
            await File.WriteAllTextAsync(path + ".schema", schema, ct);
            return;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Environment.GetEnvironmentVariable(ConnectionVariable), ct);
        var connection = connectionScope.Connection;
        if (phase == "drain")
        {
            await LoadUnclaimedBacklogAsync(connection, pool, count, visits, ct);
        }

        long start = Stopwatch.GetTimestamp();
        await using var consumer = await StartHostedFixtureAsync(true, count, limits, pool, schema, trace);
        var settled = new HashSet<Guid>();
        while (settled.Count < count)
        {
            var ready = await FindReadyIntentsAsync(connection, pool, ct);
            if (ready.Count > 4) throw new InvalidOperationException("Pool cap exceeded");
            if (ready.Count == 0) await Task.Delay(TimeSpan.FromMilliseconds(5), TimeProvider.System, ct);
            await CompleteReadyIntentsAsync(consumer, visits, ready);
            foreach (var item in ready)
            {
                if (!settled.Add(item.Invocation)) throw new InvalidOperationException("Duplicate outcome");
            }
        }

        double wall = Stopwatch.GetElapsedTime(start).TotalSeconds;
        await WriteHostedMeasurementAsync(connection, pool, count, wall, path, ct);
        await WriteHostedClaimsAsync(connection, pool, path, ct);
        if (trace is not null) await File.WriteAllLinesAsync(path + ".trace.csv", trace.Events, ct);
    }

    private static async Task SeedHostedBacklogAsync(
        int count,
        AllocationLimits limits,
        string pool,
        string schema,
        HostedTrace? trace,
        Dictionary<Guid, DispatchAddress> visits)
    {
        var inputs = Inputs(DateTimeOffset.UtcNow.AddHours(3));
        await using var producer = await StartHostedFixtureAsync(false, count, limits, pool, schema, trace);
        for (int i = 0; i < count; i++)
        {
            var intent = (await producer.Coordinator.StartAsync(producer.NewRun("tenant"), Json(i), inputs)) ?? throw new InvalidOperationException("Expected non-null value.");
            visits.Add(intent.InvocationId, intent.Address);
        }
    }

    private static async Task LoadUnclaimedBacklogAsync(
        NpgsqlConnection connection,
        string pool,
        int expectedCount,
        Dictionary<Guid, DispatchAddress> visits,
        CancellationToken ct)
    {
        await using var load = new NpgsqlCommand("""
            SELECT tenant,scope,generation,invocation_id FROM bifrost_allocation.intent
            WHERE pool=$1 AND work_id IS NULL
            """, connection);
        PgParamBuilder.For(load.Parameters).Text(pool);
        await using var rows = await load.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            var id = rows.GetGuid(3);
            visits.Add(id, new(rows.GetString(0), rows.GetString(1), rows.GetInt64(2), id));
        }

        if (visits.Count != expectedCount)
            throw new InvalidOperationException("The staged pool must contain the entire unclaimed backlog");
    }

    private static async Task<List<(Guid Invocation, Guid Work)>> FindReadyIntentsAsync(
        NpgsqlConnection connection,
        string pool,
        CancellationToken ct)
    {
        var ready = new List<(Guid Invocation, Guid Work)>();
        await using var find = new NpgsqlCommand("""
            SELECT invocation_id,work_id FROM bifrost_allocation.intent
            WHERE pool=$1 AND work_id IS NOT NULL AND outcome_kind IS NULL ORDER BY admitted_at
            """, connection);
        PgParamBuilder.For(find.Parameters).Text(pool);
        await using var rows = await find.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            ready.Add((rows.GetGuid(0), rows.GetGuid(1)));
        }

        return ready;
    }

    private static Task CompleteReadyIntentsAsync(
        Fixture consumer,
        Dictionary<Guid, DispatchAddress> visits,
        List<(Guid Invocation, Guid Work)> ready)
    {
        var tasks = new Task[ready.Count];
        for (int i = 0; i < ready.Count; i++)
        {
            tasks[i] = CompleteReadyIntentAsync(consumer, visits[ready[i].Invocation], ready[i].Work);
        }

        return Task.WhenAll(tasks);
    }

    private static async Task CompleteReadyIntentAsync(Fixture consumer, DispatchAddress address, Guid workId)
    {
        var lease = await consumer.ClaimAsync("tenant", workId) ?? throw new InvalidOperationException("Missing lease");
        var done = await consumer.Writer.CompleteAsync(address, workId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)));
        if (done.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Missing terminal result");
    }

    private static async Task WriteHostedMeasurementAsync(
        NpgsqlConnection connection,
        string pool,
        int count,
        double wall,
        string path,
        CancellationToken ct)
    {
        await using var measure = new NpgsqlCommand("""
            SELECT count(*),extract(epoch FROM max(o.recorded_at)-min(o.recorded_at))::float8
            FROM bifrost_allocation.outcome o JOIN bifrost_allocation.intent i USING (tenant,work_id)
            WHERE i.pool=$1
            """, connection);
        PgParamBuilder.For(measure.Parameters).Text(pool);
        await using var row = await measure.ExecuteReaderAsync(ct);
        await row.ReadAsync(ct);
        if (row.GetInt64(0) != count) throw new InvalidOperationException("Missing persisted outcome");
        await File.WriteAllTextAsync(path, FormattableString.Invariant($"{count},{wall:F6},{count / wall:F3},{count / row.GetDouble(1):F3}\n"), ct);
    }

    private static async Task WriteHostedClaimsAsync(
        NpgsqlConnection connection,
        string pool,
        string path,
        CancellationToken ct)
    {
        await using var claims = new NpgsqlCommand("""
            SELECT i.invocation_id,e.recorded_at FROM bifrost_allocation.intent i
            JOIN bifrost_allocation.attempt_event e USING(tenant,work_id) WHERE i.pool=$1 AND e.kind=1
            ORDER BY e.recorded_at
            """, connection);
        PgParamBuilder.For(claims.Parameters).Text(pool);
        await using var rows = await claims.ExecuteReaderAsync(ct);
        var events = new List<string>();
        while (await rows.ReadAsync(ct))
        {
            events.Add($"{rows.GetGuid(0):N},{rows.GetDateTime(1):O}");
        }

        await File.WriteAllLinesAsync(path + ".claims.csv", events, ct);
    }

    private static Task<Fixture> StartHostedFixtureAsync(
        bool listen,
        int count,
        AllocationLimits limits,
        string pool,
        string schema,
        HostedTrace? trace) =>
        Fixture.StartAsync(
            listen: listen,
            terminalFirst: true,
            pending: new() { Pool = count, PerTenant = count },
            allocationLimits: limits,
            fairnessKey: i => (i % 8).ToString(System.Globalization.CultureInfo.InvariantCulture),
            physicalPool: pool,
            providerSchema: schema,
            transactionObserver: listen ? trace : null,
            configureHost: options => ConfigureHostedQueues(options, listen));

    private static void ConfigureHostedQueues(WolverineOptions options, bool listen)
    {
        if (!listen)
        {
            return;
        }

        options.ListenToPostgresqlQueue("admit").UseDurableInbox();
        if (int.TryParse(Environment.GetEnvironmentVariable("BENCH_ADMISSION_POLL_MS"), out int milliseconds))
        {
            options.ListenToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue).PollingInterval(TimeSpan.FromMilliseconds(milliseconds));
        }
    }

    private sealed class HostedTrace : ITransactionObserver
    {
        public ConcurrentQueue<string> Events { get; } = new();

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            this.Events.Enqueue($"{DateTimeOffset.UtcNow:O},{checkpoint.InvocationId},{checkpoint.Transaction},{checkpoint.Moment},{checkpoint.Write}");
            return ValueTask.CompletedTask;
        }
    }
}
