using System.Globalization;

using Npgsql;

using Strategos.Durable.Allocation;

namespace Strategos.Durable.Tests;

public sealed partial class KeyedDispatchBenchmark
{
    [Test]
    [TurnBenchmarkRequested]
    public async Task MeasurePostgresTurnMarkers()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        var ct = timeout.Token;
        int clients = int.Parse(Environment.GetEnvironmentVariable("BIFROST_PG_CLIENTS") ?? "4", CultureInfo.InvariantCulture);
        int round = int.Parse(Environment.GetEnvironmentVariable("BIFROST_PG_ROUND") ?? "1", CultureInfo.InvariantCulture);
        ArgumentOutOfRangeException.ThrowIfLessThan(clients, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(clients, Jobs);
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_ALLOCATION_TEST_CONN")!);
        var allocator = new PostgresAllocator();
        await using var connection = await source.OpenConnectionAsync(ct);
        await using (var setup = await connection.BeginTransactionAsync(ct))
        {
            await allocator.InitializeAsync(setup, ct);
            await setup.CommitAsync(ct);
        }

        await using var output = new StreamWriter(Environment.GetEnvironmentVariable("BIFROST_PG_TURNS_CSV")!);
        await output.WriteLineAsync("round,clients,keys,policy,jobs,grants_per_s,p50_ms,p95_ms,p99_ms,polls_per_grant,wal_bytes");
        foreach (int keys in round % 2 == 0 ? new[] { 1, 8 } : [8, 1])
        {
            foreach (bool relaxed in (round + keys) % 2 == 0 ? new[] { false, true } : [true, false])
            {
                await using var start = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", connection);
                string beforeWal = (string)(await start.ExecuteScalarAsync(ct))!;
                var result = await MeasurePostgresAsync(source, allocator, keys, relaxed, ct, clients);
                await using var end = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", connection);
                end.Parameters.AddWithValue(beforeWal);
                long wal = (long)(await end.ExecuteScalarAsync(ct))!;
                Array.Sort(result.Latency);
                var latency = result.Latency;
                var policy = relaxed ? "relaxed" : "exact";
                await output.WriteLineAsync(FormattableString.Invariant($"{round},{clients},{keys},{policy},{Jobs},{1000 * Jobs / latency[^1]:F3},{latency[(Jobs - 1) / 2]:F3},{latency[(int)Math.Ceiling(Jobs * .95) - 1]:F3},{latency[(int)Math.Ceiling(Jobs * .99) - 1]:F3},{(double)result.Attempts / Jobs:F3},{wal}"));
                await output.FlushAsync(ct);
            }
        }
    }

    internal sealed class TurnBenchmarkRequestedAttribute() : SkipAttribute("Set BIFROST_PG_TURNS_CSV to run the PostgreSQL turn benchmark.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_PG_TURNS_CSV")));
    }
}
