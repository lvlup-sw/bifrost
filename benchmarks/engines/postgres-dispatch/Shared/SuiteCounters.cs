using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

using Bifrost.Postgres;
using Npgsql;

namespace PostgresDispatchBench;

/// <summary>Store and worker cost of all <paramref name="Started"/> runs, from the first start to the end of the drain. A null value is a blank cell.</summary>
internal sealed record SuiteCost(int Started, long? Commits, long? Statements, long? WalBytes, double? DbMs, long? WalSyncs, double? StoreCpuMs, double? WorkerCpuMs);

/// <summary>A new PostgreSQL database for one cell or probe. The dispose drops it.</summary>
internal sealed class SuiteDatabase : IAsyncDisposable
{
    private readonly string _npgsql;
    private readonly int _workerConnections;
    private readonly int _clientConnections;

    private SuiteDatabase(string npgsql, string name, BenchProfile profile)
    {
        _npgsql = npgsql;
        _workerConnections = profile.Int("contract.worker_db_connections");
        _clientConnections = profile.Int("contract.producers");
        Name = name;
    }

    public string Name { get; }

    /// <summary>
    /// The connection string for the harness itself: seeds, counted polls and census queries. <c>pg_stat_statements</c>
    /// does not track it, because PostgreSQL 18 and later drop the comment that marked harness statements. It runs no
    /// parallel query, because each parallel worker adds two commits that nothing subtracts.
    /// </summary>
    public string Harness => HarnessFor(Name);

    /// <summary>The maintenance database of the same server. Work there is not in the counters of the cell.</summary>
    public string Monitor => HarnessFor("postgres");

    /// <summary>Creates the database. <paramref name="npgsql"/> is <c>postgres.npgsql</c> of <c>store.json</c>.</summary>
    public static async Task<SuiteDatabase> CreateAsync(BenchProfile profile, string npgsql, string prefix)
    {
        var database = new SuiteDatabase(npgsql, $"{prefix}_{Guid.NewGuid():N}", profile);
        await database.MaintainAsync($"CREATE DATABASE \"{database.Name}\"");
        return database;
    }

    /// <summary>The connection string for the measured engine, with <c>contract.worker_db_connections</c> as the pool size.</summary>
    public string Worker(string applicationName) => Engine(applicationName, _workerConnections);

    /// <summary>The connection string for an application outbox table written by worker handlers beside a server process.</summary>
    public string WorkerOutbox(string applicationName) => Engine(applicationName, SuitePool.EntryConnections);

    /// <summary>
    /// The connection string for clients that open transactions of their own beside an engine with a pool of its own. It has
    /// <c>contract.producers</c> connections, and a client waits for one without a time limit.
    /// </summary>
    public string Client(string applicationName) => new NpgsqlConnectionStringBuilder(Engine(applicationName, _clientConnections)) { Timeout = 0 }.ConnectionString;

    /// <summary>
    /// The connection string for an embedded engine, whose workers and clients share one pool. It has the connections of a
    /// worker and those of the clients, so that the engine has as many as one with a client of its own. <see cref="SuiteClients"/>
    /// keeps the clients to their share.
    /// </summary>
    public string Embedded(string applicationName) => Engine(applicationName, _workerConnections + _clientConnections);

    /// <summary>The harness deletes the store of the cell too, so a failure here is only a message. An exception would hide the one that ended the cell.</summary>
    public async ValueTask DisposeAsync()
    {
        try
        {
            await MaintainAsync($"DROP DATABASE \"{Name}\" WITH (FORCE)");
        }
        catch (NpgsqlException error)
        {
            await Console.Error.WriteLineAsync($"The database {Name} was not dropped: {error.Message}");
        }
    }

    /// <summary>The minimum keeps idle connections open. It opens none: <see cref="SuitePool.FillAsync"/> does that.</summary>
    private string Engine(string applicationName, int connections) => new NpgsqlConnectionStringBuilder(_npgsql)
    {
        Database = Name,
        ApplicationName = applicationName,
        MinPoolSize = connections,
        MaxPoolSize = connections,
    }.ConnectionString;

    private string HarnessFor(string database) => new NpgsqlConnectionStringBuilder(_npgsql)
    {
        Database = database,
        ApplicationName = "comparison-harness",
        Options = "-c pg_stat_statements.track=none -c max_parallel_workers_per_gather=0",
        Pooling = false,
    }.ConnectionString;

    private async Task MaintainAsync(string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Monitor);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}

/// <summary>
/// The clients of an embedded engine. A closed load has more clients than connections, so at most <c>contract.producers</c> of
/// their calls use the pool of the engine at the same time.
/// </summary>
internal sealed class SuiteClients(BenchProfile profile) : SuiteGate(profile.Int("contract.producers"));

/// <summary>Lets <paramref name="connections"/> calls use a connection at the same time. The others wait here without a time limit.</summary>
internal class SuiteGate(int connections)
{
    private readonly SemaphoreSlim _connections = new(connections);

    /// <summary>Runs one call that uses one connection.</summary>
    public async Task<T> CallAsync<T>(Func<Task<T>> call)
    {
        await _connections.WaitAsync();
        try
        {
            return await call();
        }
        finally
        {
            _connections.Release();
        }
    }
}

/// <summary>
/// The PostgreSQL counters of one cell, with the read rules of CONTRACT.md section 6. The cell must have the server for
/// itself, because WAL syncs and CPU are counters of the whole server.
/// </summary>
/// <remarks>
/// A backend keeps its commit and WAL sync counts for itself until it reports them: at the end of a command when its last
/// report is one second old, after 10 idle seconds, or at its exit. <c>pg_stat_force_next_flush</c> works only for the
/// backend that calls it. So the first read waits until each backend reported its warm-up, and the last read waits until
/// all worker backends are gone.
/// </remarks>
/// <param name="profile">The resolved profile.</param>
/// <param name="databases">The databases of the cell, all on one server.</param>
/// <param name="workerCpuNs">CPU of all worker processes, for example <see cref="BenchCpu.ProcessCpuNs()"/> when the driver hosts the worker.</param>
/// <param name="otherStoresCpuNs">CPU of the other store containers of the cell, or null when PostgreSQL is the only one.</param>
/// <param name="flushOtherPools">Optional callback asking child engine processes to flush statistics on their idle PostgreSQL pools.</param>
internal sealed class SuiteCounters(
    BenchProfile profile,
    IReadOnlyList<SuiteDatabase> databases,
    Func<long> workerCpuNs,
    Func<Task<long>>? otherStoresCpuNs = null,
    Func<Task>? flushOtherPools = null) : IAsyncDisposable
{
    private const int BackendTimeoutS = 30;
    private const int PoolTimeoutS = 1;

    /// <summary>The scan matters: a backend that has no pending table counts skips the report, and its commit count then stays hidden.</summary>
    private const string Flush = "SELECT pg_stat_force_next_flush() FROM pg_class LIMIT 1";

    private const string StaleSql = """
        SELECT pid, application_name || ' ' || coalesce(state, '') FROM pg_stat_activity
        WHERE backend_type = 'client backend' AND datname = ANY($1) AND pid <> ALL($2)
          AND (state = 'idle' AND (state_change > $3 + interval '1 second' OR clock_timestamp() - state_change > interval '10.5 seconds')) IS NOT TRUE
        """;

    private const string OpenSql = """
        SELECT pid, application_name || ' ' || coalesce(state, '') FROM pg_stat_activity
        WHERE backend_type = 'client backend' AND datname = ANY($1) AND pid <> ALL($2)
        """;

    private readonly Dictionary<string, NpgsqlConnection> _harness = [];
    private readonly string[] _names = [.. databases.Select(database => database.Name)];
    private readonly string _monitor = databases[0].Monitor;
    private Totals? _before;
    private (long StoreNs, long WorkerNs) _cpuBefore;
    private string? _walStart;
    private long _polls;

    /// <summary>
    /// Fails if a statement in <paramref name="database"/> changed <c>synchronous_commit</c>. The statistics replace the arguments of
    /// <c>set_config</c> with parameters, so the relaxed claim of Bifrost shows only by the name of its query, <c>async_commit</c>.
    /// </summary>
    public static Task CheckCommitsAsync(SuiteDatabase database) =>
        CheckStatementsAsync(database, "statements that commit without a flush", @"(\mset +(local +|session +)?synchronous_commit|async_commit)");

    /// <summary>
    /// Fails if a start in <paramref name="database"/> locked the row of its pool to count the pending runs. Bifrost does that for a
    /// start in a caller transaction when the pool has a pending limit, and holds the lock until the caller commits.
    /// </summary>
    public static Task CheckPendingLimitAsync(SuiteDatabase database) =>
        CheckStatementsAsync(database, "starts that locked the pool for a pending limit", @"FROM bifrost_allocation\.pool WHERE pool = \$1 FOR NO KEY UPDATE");

    private static async Task CheckStatementsAsync(SuiteDatabase database, string what, string pattern)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.Monitor);
        var connection = connectionScope.Connection;
        await using var statements = new NpgsqlCommand("""
            SELECT count(*), count(*) FILTER (WHERE s.query ~* $2)
            FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid WHERE d.datname = $1
            """, connection) { Parameters = { new() { Value = database.Name }, new() { Value = pattern } } };
        await using NpgsqlDataReader reader = await statements.ExecuteReaderAsync();
        await reader.ReadAsync();
        if (reader.GetInt64(0) == 0)
        {
            throw new InvalidOperationException("The statistics have no statement of the engine, so they prove nothing.");
        }

        SuiteCensus.Equal(what, 0, reader.GetInt64(1));
    }

    /// <summary>Runs one harness query with one number as its result, for example the drain poll. The commit that it adds is subtracted.</summary>
    public Task<long> PollAsync(string sql) => PollAsync(databases.Single(), sql);

    public async Task<long> PollAsync(SuiteDatabase database, string sql) => (await PollAsync(database, sql, row => row.GetInt64(0))).Single();

    /// <summary>Runs one harness query with any rows, for example the store identities that a release needs.</summary>
    public async Task<List<T>> PollAsync<T>(SuiteDatabase database, string sql, Func<NpgsqlDataReader, T> read)
    {
        await using var command = new NpgsqlCommand(sql, _harness[database.Name]);
        _polls++;
        List<T> rows = [];
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(read(reader));
        }

        return rows;
    }

    /// <summary>
    /// The first read, after the warm-up and before the clock starts. It waits <c>contract.settle_ms</c>, then until every
    /// worker backend reported its warm-up counts, which takes up to 11 seconds for idle connections. Between the two, each
    /// database gets one ANALYZE, as in every suite with a PostgreSQL store.
    /// </summary>
    /// <param name="workerPools">Pools of the engine that this process can reach. Their idle connections report at once, so the wait is short, and they stay open.</param>
    public async Task BeforeAsync(params NpgsqlDataSource[] workerPools)
    {
        await using NpgsqlConnection monitor = await OpenAsync(_monitor);
        var warmUpEnd = (DateTime)(await ScalarAsync(monitor, "SELECT clock_timestamp()"))!;
        await Task.Delay(profile.Int("contract.settle_ms"));
        foreach (SuiteDatabase database in databases)
        {
            NpgsqlConnection harness = await OpenAsync(database.Harness);
            _harness.Add(database.Name, harness);
            await using var analyze = new NpgsqlCommand("ANALYZE", harness) { CommandTimeout = 0 };
            await analyze.ExecuteNonQueryAsync();
        }

        Dictionary<int, string> stale = await BackendsAsync(monitor, StaleSql, warmUpEnd);
        if (stale.Count > 0 && flushOtherPools is not null)
        {
            await flushOtherPools();
            Dictionary<int, string> afterOther = await BackendsAsync(monitor, StaleSql, warmUpEnd);
            stale = stale.Where(backend => afterOther.ContainsKey(backend.Key)).ToDictionary();
        }

        foreach (NpgsqlDataSource pool in workerPools)
        {
            await ReportPoolAsync(pool, stale);
        }

        await WaitForBackendsAsync(async () =>
        {
            Dictionary<int, string> now = await BackendsAsync(monitor, StaleSql, warmUpEnd);
            return stale = stale.Where(backend => now.ContainsKey(backend.Key)).ToDictionary();
        }, "did not report their warm-up counts");
        await ScalarAsync(monitor, "SELECT pg_stat_statements_reset()::text");
        await FlushHarnessAsync();
        _before = await ReadAsync(monitor);
        _walStart = await BenchWal.PositionAsync(_monitor);
        _polls = 0;
        _cpuBefore = await CpuAsync();
    }

    /// <summary>
    /// Flushes pending backend statistics across all available idle connections of <paramref name="pool"/>. It ends when the pool
    /// gives no more connections. Each other error fails the cell, because its counters would then be incomplete.
    /// </summary>
    public static async Task FlushPoolAsync(NpgsqlDataSource pool)
    {
        int size = new NpgsqlConnectionStringBuilder(pool.ConnectionString).MaxPoolSize;
        using var full = new CancellationTokenSource(TimeSpan.FromSeconds(PoolTimeoutS));
        List<NpgsqlConnection> held = [];
        try
        {
            while (held.Count < size)
            {
                NpgsqlConnection connection = await WorkflowConnectionScope.OpenRetainedAsync(pool, full.Token);
                held.Add(connection);
                await ScalarAsync(connection, Flush);
            }
        }
        catch (OperationCanceledException) when (full.IsCancellationRequested)
        {
        }
        finally
        {
            foreach (NpgsqlConnection connection in held)
            {
                await connection.DisposeAsync();
            }
        }
    }

    /// <summary>
    /// The last read, after the drain. It reads the CPU, calls <paramref name="stopWorkers"/>, closes the Npgsql pools of this
    /// process and waits until no worker backend is left. <paramref name="stopWorkers"/> must dispose the data sources that
    /// the driver owns and stop other worker processes.
    /// </summary>
    public async Task<SuiteCost> AfterAsync(int started, Func<Task> stopWorkers)
    {
        Totals before = _before ?? throw new InvalidOperationException("There was no first read.");
        (long storeNs, long workerNs) = await CpuAsync();
        string? walEnd = await BenchWal.PositionAsync(_monitor);
        await stopWorkers();
        NpgsqlConnection.ClearAllPools();
        await using NpgsqlConnection monitor = await OpenAsync(_monitor);
        await WaitForBackendsAsync(() => BackendsAsync(monitor, OpenSql), "are still connected after the workers stopped");
        await FlushHarnessAsync();
        Totals after = await ReadAsync(monitor);
        if (after.Evicted != 0)
        {
            throw new InvalidOperationException($"pg_stat_statements evicted entries {after.Evicted} times, so the statement totals are not complete.");
        }

        await BenchWal.ReportAsync(databases[0].Harness, _walStart, walEnd, started, after.WalBytes - before.WalBytes);
        return new SuiteCost(
            started,
            after.Commits - before.Commits - _polls - databases.Count,
            after.Statements - before.Statements,
            after.WalBytes - before.WalBytes,
            after.DbMs - before.DbMs,
            after.WalSyncs - before.WalSyncs,
            (storeNs - _cpuBefore.StoreNs) / 1e6,
            (workerNs - _cpuBefore.WorkerNs) / 1e6);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (NpgsqlConnection connection in _harness.Values)
        {
            await connection.DisposeAsync();
        }
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString)
    {
        return await WorkflowConnectionScope.OpenRetainedAsync(connectionString);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync();
    }

    /// <summary>
    /// Holds connections of the pool until each stale backend of its engine reported, or until the pool gives no more. A pool gives
    /// fewer connections than its size when the engine keeps some; those connections report through the later wait.
    /// </summary>
    private static async Task ReportPoolAsync(NpgsqlDataSource pool, Dictionary<int, string> stale)
    {
        int size = new NpgsqlConnectionStringBuilder(pool.ConnectionString).MaxPoolSize;
        using var full = new CancellationTokenSource(TimeSpan.FromSeconds(PoolTimeoutS));
        List<NpgsqlConnection> held = [];
        try
        {
            held.Add(await WorkflowConnectionScope.OpenRetainedAsync(pool, full.Token));
            HashSet<int> left = [.. (await SuitePool.BackendsAsync(held[0])).Where(stale.ContainsKey)];
            while (true)
            {
                await ScalarAsync(held[^1], Flush);
                stale.Remove(held[^1].ProcessID);
                left.Remove(held[^1].ProcessID);
                if (left.Count == 0 || held.Count == size)
                {
                    break;
                }

                held.Add(await WorkflowConnectionScope.OpenRetainedAsync(pool, full.Token));
            }
        }
        catch (OperationCanceledException) when (full.IsCancellationRequested)
        {
        }
        finally
        {
            foreach (NpgsqlConnection connection in held)
            {
                await connection.DisposeAsync();
            }
        }
    }

    private static async Task WaitForBackendsAsync(Func<Task<Dictionary<int, string>>> read, string problem)
    {
        long start = Stopwatch.GetTimestamp();
        while (await read() is { Count: > 0 } left)
        {
            if (Stopwatch.GetElapsedTime(start).TotalSeconds > BackendTimeoutS)
            {
                throw new TimeoutException($"{left.Count} worker backends {problem}: {string.Join(", ", left.Take(5))}.");
            }

            await Task.Delay(50);
        }
    }

    private async Task<Dictionary<int, string>> BackendsAsync(NpgsqlConnection monitor, string sql, DateTime? warmUpEnd = null)
    {
        await using var command = new NpgsqlCommand(sql, monitor);
        using var pids = Bifrost.Postgres.PooledUnnestColumn<int>.Rent(_harness.Count);
        int index = 0;
        foreach (NpgsqlConnection connection in _harness.Values)
        {
            pids[index++] = connection.ProcessID;
        }

        var p = Bifrost.Postgres.PgParamBuilder.For(command.Parameters);
        p.TextArray(_names)
            .Array(NpgsqlTypes.NpgsqlDbType.Integer, pids);
        if (warmUpEnd is { } cutoff)
        {
            p.TimestampTz(cutoff);
        }

        Dictionary<int, string> backends = [];
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            backends.Add(reader.GetInt32(0), reader.GetString(1));
        }

        return backends;
    }

    /// <summary>Makes the harness backends report all earlier polls and this statement itself, which is one more commit for each database.</summary>
    private async Task FlushHarnessAsync()
    {
        foreach (NpgsqlConnection connection in _harness.Values)
        {
            await ScalarAsync(connection, Flush);
        }
    }

    /// <summary>
    /// Reads all counters in one statement. PostgreSQL 18 moved the WAL sync count to <c>pg_stat_io</c>, where the context
    /// <c>init</c> holds the syncs of new segment files. <c>pg_stat_wal</c> never had those, so they stay out.
    /// </summary>
    private async Task<Totals> ReadAsync(NpgsqlConnection monitor)
    {
        const string CountersSql = """
            SELECT (SELECT sum(xact_commit)::bigint FROM pg_stat_database WHERE datname = ANY($1)),
                   coalesce(sum(s.calls), 0)::bigint, coalesce(sum(s.wal_bytes), 0)::bigint,
                   coalesce(sum(s.total_exec_time + s.total_plan_time), 0)::float8,
            """;
        const string SourceSql = """
            ::bigint, (SELECT dealloc FROM pg_stat_statements_info)
            FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid WHERE d.datname = ANY($1)
            """;
        string sql = monitor.PostgreSqlVersion.Major >= 18
            ? CountersSql + " (SELECT coalesce(sum(fsyncs), 0) FROM pg_stat_io WHERE object = 'wal' AND context = 'normal')" + SourceSql
            : CountersSql + " (SELECT wal_sync FROM pg_stat_wal)" + SourceSql;
        await using var command = new NpgsqlCommand(sql, monitor);
        Bifrost.Postgres.PgParamBuilder.For(command.Parameters).TextArray(_names);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return new Totals(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetDouble(3), reader.GetInt64(4), reader.GetInt64(5));
    }

    private async Task<(long StoreNs, long WorkerNs)> CpuAsync()
    {
        long storeNs = (await BenchCpu.SnapshotAsync(_monitor)).StoreNs;
        if (storeNs < 0)
        {
            throw new InvalidOperationException("PostgreSQL cannot read the CPU counter of its container.");
        }

        return (storeNs + (otherStoresCpuNs is null ? 0 : await otherStoresCpuNs()), workerCpuNs());
    }

    private sealed record Totals(long Commits, long Statements, long WalBytes, double DbMs, long WalSyncs, long Evicted);
}

/// <summary>The store containers that are not PostgreSQL.</summary>
internal static class SuiteContainer
{
    /// <summary>A free port of the loopback address, for a container that uses the network of the host.</summary>
    public static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    /// <summary>CPU that the container used since its start, in nanoseconds, from its own cgroup v2 or v1 counter.</summary>
    public static async Task<long> CpuNsAsync(string containerEngine, string container)
    {
        string text = await ReadAsync(containerEngine, container, "cat /sys/fs/cgroup/cpu.stat 2>/dev/null || cat /sys/fs/cgroup/cpuacct/cpuacct.usage");
        return BenchCpu.ParseCgroupNs(text) is >= 0 and long ns
            ? ns
            : throw new InvalidOperationException($"The CPU counter of container {container} cannot be read.");
    }

    /// <summary>
    /// The largest memory that the container had, in MB, from its own cgroup v2 or v1 counter. It has the page cache of the files of the
    /// container. Read it after the drain, because it starts a process in the container.
    /// </summary>
    public static async Task<long> PeakMemoryMbAsync(string containerEngine, string container)
    {
        string text = await ReadAsync(containerEngine, container, "cat /sys/fs/cgroup/memory.peak 2>/dev/null || cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes");
        return long.TryParse(text, NumberStyles.Integer | NumberStyles.AllowTrailingWhite, CultureInfo.InvariantCulture, out long bytes) && bytes > 0
            ? bytes / (1024 * 1024)
            : throw new InvalidOperationException($"The memory counter of container {container} cannot be read.");
    }

    private static async Task<string> ReadAsync(string containerEngine, string container, string script)
    {
        var start = new ProcessStartInfo(containerEngine, ["exec", container, "sh", "-c", script]) { RedirectStandardOutput = true };
        using Process process = Process.Start(start)!;
        string text = await process.StandardOutput.ReadToEndAsync();
        await process.WaitForExitAsync();
        return process.ExitCode == 0 ? text : throw new InvalidOperationException($"The counters of container {container} cannot be read (exit code {process.ExitCode}).");
    }
}
