using System.Globalization;

namespace PostgresDispatchBench;

/// <summary>
/// One row of CONTRACT.md section 6. <see cref="SuiteContext.Row"/> fills the identity of the cell. A column that nothing
/// sets stays blank. An unknown column, a second value for a column and a number that is not finite throw.
/// </summary>
internal sealed class SuiteRow(int minP99Samples)
{
    public static readonly string[] Columns =
    [
        "arm", "entry", "engine", "store", "depth", "variant", "units", "started", "window_s", "runs_per_s", "saturated",
        "p50_ms", "p95_ms", "p99_ms", "max_ms", "samples",
        "timer_lag_p50_ms", "timer_lag_p99_ms", "wake_lag_p50_ms", "wake_lag_p99_ms",
        "quiet_p50_ms", "quiet_p95_ms", "quiet_p99_ms", "noisy_per_s", "jain",
        "takeover_ms", "delivery_lag_p50_ms", "delivery_lag_p99_ms", "recall", "overhead_ms",
        "commits_per_unit", "stmts_per_unit", "wal_b_per_unit", "db_ms_per_unit", "wal_syncs_per_unit", "store_cpu_ms_per_unit", "worker_cpu_ms_per_unit",
        "retries", "compensations", "children", "re_executions", "resends", "parked_peak", "parked_slots", "peak_handlers",
        "work_verified", "census_verified", "profile_sha256",
    ];

    /// <summary>Some stores have millisecond timestamps and timers, so an event can look this much too early.</summary>
    private const double MaxEarlyMs = 2;

    private static readonly string[] Required = ["arm", "entry", "engine", "store", "depth", "units", "started", "window_s", "work_verified", "census_verified", "profile_sha256"];

    private readonly Dictionary<string, string> _values = [];

    /// <summary>Sets one column. A null value leaves it blank.</summary>
    public SuiteRow Set(string column, double? value) => value switch
    {
        null => this,
        { } number when double.IsFinite(number) => Set(column, number.ToString("0.######", CultureInfo.InvariantCulture)),
        _ => throw new InvalidOperationException($"Column '{column}' got {value}."),
    };

    public SuiteRow Set(string column, bool value) => Set(column, value ? "true" : "false");

    public SuiteRow Set(string column, string value)
    {
        if (!Columns.Contains(column) || !_values.TryAdd(column, value))
        {
            throw new InvalidOperationException($"Column '{column}' is unknown or already has a value.");
        }

        return this;
    }

    /// <summary>Sets the load columns, <c>work_verified</c> included.</summary>
    public SuiteRow Set(LoadResult load)
    {
        if (!load.WorkVerified && load.Basis.Length > 0)
        {
            Console.Error.WriteLine($"The load was not real: {load.Basis}.");
        }

        if (load.Saturated == true)
        {
            Console.Error.WriteLine($"The arm did not sustain the load: {load.Basis}.");
        }

        Set("units", load.Units).Set("window_s", load.WindowS).Set("runs_per_s", load.RunsPerS).Set("work_verified", load.WorkVerified);
        Set("parked_peak", load.Parked?.Parked).Set("parked_slots", load.Parked?.Slots);
        if (load.Saturated is { } saturated)
        {
            Set("saturated", saturated);
        }

        return load.LatencyMs is { } latencyMs ? SetLatency(string.Empty, latencyMs) : this;
    }

    /// <summary>Sets <c>started</c> and the cost columns: each total divided by all started runs. A negative total means that a counter was reset, and throws.</summary>
    public SuiteRow Set(SuiteCost cost)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(cost.Started);
        if (((double?[])[cost.Commits, cost.Statements, cost.WalBytes, cost.DbMs, cost.WalSyncs, cost.StoreCpuMs, cost.WorkerCpuMs]).Any(total => total < 0))
        {
            throw new InvalidOperationException($"A cost is negative: {cost}.");
        }

        double started = cost.Started;
        return Set("started", cost.Started)
            .Set("commits_per_unit", cost.Commits / started)
            .Set("stmts_per_unit", cost.Statements / started)
            .Set("wal_b_per_unit", cost.WalBytes / started)
            .Set("db_ms_per_unit", cost.DbMs / started)
            .Set("wal_syncs_per_unit", cost.WalSyncs / started)
            .Set("store_cpu_ms_per_unit", cost.StoreCpuMs / started)
            .Set("worker_cpu_ms_per_unit", cost.WorkerCpuMs / started);
    }

    /// <summary>
    /// Sets the nearest-rank columns that exist for <paramref name="prefix"/>: empty, <c>timer_lag_</c>, <c>wake_lag_</c>,
    /// <c>quiet_</c> or <c>delivery_lag_</c>. The p99 stays blank below <c>session.min_p99_samples</c>. A run that ended or a
    /// timer that fired before its due time throws. Only a delivery can come before the terminal state.
    /// </summary>
    public SuiteRow SetLatency(string prefix, IEnumerable<double> milliseconds)
    {
        double[] sorted = [.. milliseconds.Order()];
        if (sorted.Length == 0 || !Columns.Contains(prefix + "p50_ms"))
        {
            throw new InvalidOperationException($"There are no samples or no columns for '{prefix}p50_ms'.");
        }

        if (sorted[0] < -MaxEarlyMs && prefix != "delivery_lag_")
        {
            throw new InvalidOperationException($"'{prefix}' has a value {-sorted[0]} ms before the due time.");
        }

        foreach (int percent in (int[])[50, 95, 99])
        {
            string column = string.Create(CultureInfo.InvariantCulture, $"{prefix}p{percent}_ms");
            if (Columns.Contains(column) && (percent < 99 || sorted.Length >= minP99Samples))
            {
                Set(column, NearestRank(sorted, percent));
            }
        }

        return prefix.Length > 0 ? this : Set("max_ms", sorted[^1]).Set("samples", sorted.Length);
    }

    /// <summary>States that every census check of section 5 passed. Call it after the last check. The cell fails without it.</summary>
    public SuiteRow CensusPassed() => Set("census_verified", true);

    /// <summary>The CSV line. It throws when a required column has no value.</summary>
    public string ToCsv()
    {
        string[] missing = [.. Required.Where(column => !_values.TryGetValue(column, out string? value) || value.Length == 0)];
        return missing.Length == 0
            ? string.Join(',', Columns.Select(column => Quote(_values.GetValueOrDefault(column, string.Empty))))
            : throw new InvalidOperationException($"The row has no value for {string.Join(", ", missing)}.");
    }

    /// <summary>The smallest value that at least <paramref name="percent"/>% of the values do not exceed.</summary>
    internal static double NearestRank(double[] sorted, int percent) => sorted[(int)((((long)sorted.Length * percent) + 99) / 100) - 1];

    private static string Quote(string value) => value.AsSpan().ContainsAny(",\"\r\n") ? $"\"{value.Replace("\"", "\"\"", StringComparison.Ordinal)}\"" : value;
}
