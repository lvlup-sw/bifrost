using System.Diagnostics;
using System.Globalization;

namespace PostgresDispatchBench;

/// <summary>
/// The paced-latency workload: an open-loop producer that offers jobs at a fixed rate whatever the engine does, and a
/// writer for the per-job latencies compare.py turns into percentiles.
/// </summary>
/// <remarks>
/// Job <c>i</c> is due at <c>start + i / rate</c>, and its latency is measured from that due time, not from when the
/// enqueue call returned. A slow enqueue therefore counts against the engine, as it would for a real caller, and a
/// stalled engine shows queueing instead of hiding it (no coordinated omission). The producer wakes every
/// <see cref="Tick"/> and enqueues every job that has come due since the last wake in one call.
/// </remarks>
internal static class BenchLatency
{
    public static readonly TimeSpan Tick = TimeSpan.FromMilliseconds(5);

    /// <summary>Offered rates, ramp and measured window, from <c>BENCH_LATENCY_RATES</c>, <c>BENCH_LATENCY_RAMP_S</c> and <c>BENCH_LATENCY_SECONDS</c>.</summary>
    public static LatencyPlan Plan(int rate)
    {
        double ramp = double.Parse(Environment.GetEnvironmentVariable("BENCH_LATENCY_RAMP_S") ?? "3", CultureInfo.InvariantCulture);
        double seconds = double.Parse(Environment.GetEnvironmentVariable("BENCH_LATENCY_SECONDS") ?? "20", CultureInfo.InvariantCulture);
        return new LatencyPlan(rate, (int)Math.Round(rate * ramp), (int)Math.Round(rate * (ramp + seconds)));
    }

    /// <summary>Wall-clock time as Unix nanoseconds (100 ns resolution), comparable with PostgreSQL and Restate timestamps on the same host.</summary>
    public static long NowUnixNs() => (DateTime.UtcNow.Ticks - DateTime.UnixEpoch.Ticks) * 100;

    /// <summary>
    /// Offers <paramref name="plan"/>'s jobs to <paramref name="enqueue"/> (first index, count) on schedule and returns the
    /// Unix-nanosecond start the due times count from.
    /// </summary>
    public static async Task<long> RunProducerAsync(LatencyPlan plan, Func<int, int, Task> enqueue, CancellationToken cancellationToken)
    {
        long startNs = NowUnixNs();
        long startTick = Stopwatch.GetTimestamp();
        int sent = 0;
        while (sent < plan.TotalJobs)
        {
            double elapsed = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
            int due = Math.Min(plan.TotalJobs, (int)Math.Floor(elapsed * plan.Rate) + 1);
            if (due > sent)
            {
                await enqueue(sent, due - sent);
                sent = due;
            }

            await Task.Delay(Tick, cancellationToken);
        }

        return startNs;
    }

    /// <summary>Due time of job <paramref name="index"/> as Unix nanoseconds.</summary>
    public static long DueNs(long startNs, int rate, int index) => startNs + (long)(index * (1e9 / rate));

    /// <summary>
    /// Writes one row per measured job (the ramp is left out): <c>handler_ms</c> (due time to handler entry, blank when the
    /// engine's handler is not instrumented) and <c>complete_ms</c> (due time to the store's durable completion timestamp).
    /// </summary>
    public static async Task WriteAsync(string path, LatencyPlan plan, long startNs, long[]? handlerNs, long[] completeNs)
    {
        await File.WriteAllTextAsync(path + ".start-ns", startNs.ToString(CultureInfo.InvariantCulture));
        await using var writer = new StreamWriter(path);
        await writer.WriteLineAsync("job,handler_ms,complete_ms");
        for (int i = plan.RampJobs; i < plan.TotalJobs; i++)
        {
            long due = DueNs(startNs, plan.Rate, i);
            string handler = handlerNs is null || handlerNs[i] == 0
                ? string.Empty
                : ((handlerNs[i] - due) / 1e6).ToString("F3", CultureInfo.InvariantCulture);
            string complete = completeNs[i] == 0 ? string.Empty : ((completeNs[i] - due) / 1e6).ToString("F3", CultureInfo.InvariantCulture);
            await writer.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"{i},{handler},{complete}"));
        }
    }

    /// <summary>Path of the per-job file for one latency cell, under <c>BENCH_LATENCY_DIR</c>.</summary>
    public static string PathFor(string engine, string arm, int rate)
    {
        string dir = Environment.GetEnvironmentVariable("BENCH_LATENCY_DIR") ?? ".";
        string round = Environment.GetEnvironmentVariable("BENCH_ROUND") ?? "1";
        Directory.CreateDirectory(dir);
        return Path.Combine(dir, string.Create(CultureInfo.InvariantCulture, $"{engine}__{arm}__{rate}__r{round}.csv"));
    }

    /// <summary>Offered rates for the latency workload, from <c>BENCH_LATENCY_RATES</c> (default 100, 1,000 and 4,000 per second).</summary>
    public static int[] Rates() =>
        (Environment.GetEnvironmentVariable("BENCH_LATENCY_RATES") ?? "100,1000,4000")
            .Split(',', StringSplitOptions.RemoveEmptyEntries)
            .Select(x => int.Parse(x, CultureInfo.InvariantCulture))
            .ToArray();
}

/// <summary>One latency cell: offered jobs per second, jobs in the ramp, and jobs in all.</summary>
internal readonly record struct LatencyPlan(int Rate, int RampJobs, int TotalJobs);
