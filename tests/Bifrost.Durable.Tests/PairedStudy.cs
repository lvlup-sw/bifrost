using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;

using Npgsql;

namespace Bifrost.Durable.Tests;

internal static class PairedStudy
{
    internal sealed record Pair<T>(string Order, [property: JsonPropertyName("A")] T A, [property: JsonPropertyName("B")] T B);

    internal sealed record Cell<T>(string Name, List<Pair<T>> Pairs);

    internal static async Task<Cell<T>> RunAsync<T>(string name, Func<bool, Task<T>> measure)
    {
        var cell = new Cell<T>(name, []);
        for (int i = 0; i < 6; ++i)
        {
            var reverse = i % 2 != 0;
            var start = DateTime.UtcNow;
            var tick = Stopwatch.GetTimestamp();
            var first = await measure(reverse);
            var second = await measure(!reverse);
            if (Math.Abs((DateTime.UtcNow - start - Stopwatch.GetElapsedTime(tick)).TotalSeconds) > 1)
                throw new InvalidOperationException("Clock jump during trial.");
            cell.Pairs.Add(reverse ? new("BA", second, first) : new("AB", first, second));
        }

        return cell;
    }

    internal static double Percentile(IEnumerable<double> input, double fraction)
    {
        var sorted = input.Order().ToArray();
        return sorted[(int)Math.Ceiling(sorted.Length * fraction) - 1];
    }

    internal static async Task BoundAsync<T>(Cell<T> cell, Func<T, double> metric, double bound)
    {
        var ratios = cell.Pairs.Select(p => metric(p.B) / metric(p.A)).ToArray();
        var sorted = ratios.Order().ToArray();
        double median = (sorted[2] + sorted[3]) / 2;
        double forward = Percentile(ratios.Where((_, i) => i % 2 == 0), 0.5);
        double reverse = Percentile(ratios.Where((_, i) => i % 2 == 1), 0.5);
        Console.WriteLine($"{cell.Name} B/A {median}, AB {forward}, BA {reverse}, bounds {sorted.First()}..{sorted.Last()}");
        await Assert.That(Math.Max(median, Math.Max(forward, reverse))).IsLessThanOrEqualTo(bound);
    }

    // The verifier uses uppercase variant names across both in-process and external probes.
    internal static async Task SaveAsync<T>(string id, params Cell<T>[] cells)
    {
        var revision = Environment.GetEnvironmentVariable("BIFROST_REVISION");
        string folder = Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") ?? Path.GetTempPath();
        var path = Path.Combine(folder, revision is null ? $"bifrost-{id}-{Guid.NewGuid():N}.json" : id + ".json");
        var data = new { id, revision, processors = Environment.ProcessorCount, runtime = Environment.Version.ToString(), cells };
        var json = JsonSerializer.Serialize(data, JsonSerializerOptions.Web);
        await File.WriteAllTextAsync(path, json);
        Console.WriteLine($"Study {id} at {path}");
    }

    internal sealed record Counters(long Sql, long Wal, double SqlMs, double WorkerCpuMs, long Waiting)
    {
        internal Counters Since(Counters start) => new(Sql - start.Sql, Wal - start.Wal, SqlMs - start.SqlMs,
            WorkerCpuMs - start.WorkerCpuMs, Waiting);
    }

    internal static async Task<Counters> SnapshotAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var read = source.CreateCommand("""
            SELECT coalesce(sum(calls),0)::bigint,coalesce(sum(wal_bytes),0)::bigint,
                coalesce(sum(total_exec_time+total_plan_time),0)::float8,
                (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock')
            FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
                AND query NOT LIKE '%pg_stat_statements%'
            """);
        await using var row = await read.ExecuteReaderAsync(ct);
        await row.ReadAsync(ct);
        using var process = Process.GetCurrentProcess();
        return new(row.GetInt64(0), row.GetInt64(1), row.GetDouble(2), process.TotalProcessorTime.TotalMilliseconds, row.GetInt64(3));
    }
}
