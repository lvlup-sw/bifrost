using System.Diagnostics;
using System.Globalization;

using Npgsql;

namespace PostgresDispatchBench;

/// <summary>
/// CPU on both sides of the store for one timed window: the PostgreSQL container's cgroup CPU, read through SQL so no
/// bench needs the container's host path, and this process's own CPU.
/// </summary>
/// <remarks>
/// PostgreSQL runs as a superuser-owned container, so <c>pg_read_file</c> can read the container's own cgroup files:
/// <c>/sys/fs/cgroup/cpu.stat</c> (cgroup v2, <c>usage_usec</c>) or <c>/sys/fs/cgroup/cpuacct/cpuacct.usage</c>
/// (cgroup v1, nanoseconds). The figure covers every PostgreSQL process in the container, background writers included.
/// </remarks>
internal static class BenchCpu
{
    private const string StoreCpuSql = """
        /* comparison-harness */ SELECT coalesce(
            CASE WHEN (pg_stat_file('/sys/fs/cgroup/cpu.stat', true)).modification IS NOT NULL
                 THEN pg_read_file('/sys/fs/cgroup/cpu.stat') END,
            CASE WHEN (pg_stat_file('/sys/fs/cgroup/cpuacct/cpuacct.usage', true)).modification IS NOT NULL
                 THEN pg_read_file('/sys/fs/cgroup/cpuacct/cpuacct.usage') END,
            '')
        """;

    /// <summary>Reads the store container's CPU and this process's CPU, in nanoseconds; the store reads -1 when unknown.</summary>
    public static async Task<CpuSnapshot> SnapshotAsync(string monitorConn)
    {
        long worker = ProcessCpuNs();
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(StoreCpuSql, conn);
        string text = (string?)await cmd.ExecuteScalarAsync() ?? string.Empty;
        return new CpuSnapshot(ParseCgroupNs(text), worker);
    }

    /// <summary>This process's user and system CPU, in nanoseconds.</summary>
    public static long ProcessCpuNs()
    {
        using var self = Process.GetCurrentProcess();
        return self.TotalProcessorTime.Ticks * 100;
    }

    /// <summary>Another process's user and system CPU from <c>/proc/&lt;pid&gt;/stat</c>, in nanoseconds (USER_HZ = 100).</summary>
    public static long ProcessCpuNs(int pid)
    {
        string stat = File.ReadAllText($"/proc/{pid}/stat");
        string[] fields = stat[(stat.LastIndexOf(')') + 2)..].Split(' ', StringSplitOptions.RemoveEmptyEntries);
        long ticks = long.Parse(fields[11], CultureInfo.InvariantCulture) + long.Parse(fields[12], CultureInfo.InvariantCulture);
        return ticks * 10_000_000;
    }

    /// <summary>Milliseconds per job between two readings, or an empty cell when either reading is unknown.</summary>
    public static string MsPerJob(long beforeNs, long afterNs, int jobs) =>
        beforeNs < 0 || afterNs < 0 || jobs <= 0
            ? string.Empty
            : ((afterNs - beforeNs) / 1e6 / jobs).ToString("F4", CultureInfo.InvariantCulture);

    internal static long ParseCgroupNs(string text)
    {
        foreach (string line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            if (line.StartsWith("usage_usec ", StringComparison.Ordinal))
            {
                return long.Parse(line.AsSpan(11), CultureInfo.InvariantCulture) * 1000;
            }
        }

        return long.TryParse(text.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long ns) ? ns : -1;
    }
}

/// <summary>Store-container and worker-process CPU at one instant, in nanoseconds.</summary>
internal readonly record struct CpuSnapshot(long StoreNs, long WorkerNs);
