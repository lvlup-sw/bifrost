// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Text;
using System.Text.Json;

using Bifrost.Postgres;
using Npgsql;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>
/// Compares the counters with work of a known size on a real server. These tests run only when <c>SUITE_TEST_NPGSQL</c>
/// holds the connection string of an idle PostgreSQL container; Shared/README.md has the command. If <c>BENCH_REQUIRE_SERVER</c>
/// is 1, a missing server fails them.
/// </summary>
[NotInParallel]
public sealed class SuiteCountersTests
{
    private const int Connections = 4;

    private readonly string? _npgsql = Environment.GetEnvironmentVariable("SUITE_TEST_NPGSQL");

    [Before(Test)]
    public void RequireServer()
    {
        bool missing = string.IsNullOrEmpty(_npgsql);
        if (missing && Environment.GetEnvironmentVariable("BENCH_REQUIRE_SERVER") == "1")
        {
            throw new InvalidOperationException("BENCH_REQUIRE_SERVER is 1, and SUITE_TEST_NPGSQL is not set.");
        }

        Skip.When(missing, "SUITE_TEST_NPGSQL is not set.");
    }

    /// <summary>
    /// Without a pool reset, Npgsql sends no <c>DISCARD ALL</c>, so the inserts are the only work. The database settings
    /// make PostgreSQL choose a parallel plan for a poll, as it does for a large table. The second database gets only polls.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CountsExactlyTheWorkOfTheCell(bool reachablePool)
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Worker("worker") + ";No Reset On Close=true");
        await using SuiteDatabase second = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test_second");
        await using var counters = new SuiteCounters(profile, [database, second], BenchCpu.ProcessCpuNs);
        await InsertAsync(pool, 125, create: true);
        await using (var otherScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(second.Harness))
        {
            var other = otherScope.Connection;
            await using var table = new NpgsqlCommand("CREATE TABLE work AS SELECT generate_series(1, 7)", other);
            await table.ExecuteNonQueryAsync();
        }

        var identifier = PgIdentifier.Quote(database.Name);
        await using (NpgsqlCommand settings = pool.CreateCommand($"""
            ALTER DATABASE {identifier} SET min_parallel_table_scan_size = 0;
            ALTER DATABASE {identifier} SET parallel_setup_cost = 0;
            ALTER DATABASE {identifier} SET parallel_tuple_cost = 0
            """))
        {
            await settings.ExecuteNonQueryAsync();
        }

        long start = Stopwatch.GetTimestamp();
        await counters.BeforeAsync(reachablePool ? [pool] : []);
        await Assert.That(Stopwatch.GetElapsedTime(start) < TimeSpan.FromSeconds(5)).IsEqualTo(reachablePool);

        const string Analyzed = "SELECT reltuples::bigint FROM pg_class WHERE relname = 'work'";
        await Assert.That((await counters.PollAsync(database, Analyzed), await counters.PollAsync(second, Analyzed))).IsEqualTo((125L * Connections, 7L));
        await InsertAsync(pool, 100, create: false);
        for (int i = 0; i < 7; i++)
        {
            await Assert.That(await counters.PollAsync(database, "SELECT count(*) FROM work")).IsEqualTo(225 * Connections);
            await Assert.That(await counters.PollAsync(second, "SELECT count(*) FROM pg_class")).IsGreaterThan(0);
        }

        SuiteCost cost = await counters.AfterAsync(400, async () => await pool.DisposeAsync());
        await Assert.That((cost.Started, cost.Commits, cost.Statements)).IsEqualTo((400, 400L, 400L));
        await Assert.That(cost.WalSyncs!.Value).IsBetween(100, 410);
        await Assert.That(cost.WalBytes!.Value).IsBetween(400 * 50, 400 * 20_000);
        await Assert.That(cost.DbMs!.Value).IsGreaterThan(0);
        await Assert.That(cost.StoreCpuMs!.Value).IsGreaterThan(0);
        await Assert.That(cost.WorkerCpuMs!.Value).IsGreaterThan(0);
    }

    /// <summary>A cell that fails because its store went away must report that failure and not the one of the cleanup.</summary>
    [Test]
    public async Task ADatabaseThatCannotBeDroppedDoesNotHideTheFailureOfTheCell()
    {
        await Assert.That(async () =>
        {
            await using SuiteDatabase database = await SuiteDatabase.CreateAsync(TestProfile.Load(), _npgsql!, "suite_test");
            await database.DisposeAsync();
            throw new InvalidOperationException("the failure of the cell");
        }).Throws<InvalidOperationException>().WithMessage("the failure of the cell");
    }

    [Test]
    public async Task TheFirstReadWorksWhileTheEngineKeepsConnectionsOfAFullPool()
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled($"{database.Worker("worker")};Minimum Pool Size=0;Maximum Pool Size={Connections}");
        await using var counters = new SuiteCounters(profile, [database], BenchCpu.ProcessCpuNs);
        await InsertAsync(pool, 100, create: true);
        await using (var kept = await WorkflowConnectionScope.OpenAsync(pool))
        {
            await counters.BeforeAsync(pool);
        }

        SuiteCost cost = await counters.AfterAsync(1, async () => await pool.DisposeAsync());
        await Assert.That((cost.Commits, cost.Statements)).IsEqualTo((0, 0));
    }

    /// <summary>The backend of another engine has nothing to report through this pool, so the first read does not fill the pool for it.</summary>
    [Test]
    public async Task TheFirstReadOpensNoConnectionsForAnotherEngine()
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Worker("worker"));
        await using NpgsqlDataSource other = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Worker("other"));
        await using var counters = new SuiteCounters(profile, [database], BenchCpu.ProcessCpuNs);
        await InsertAsync(pool, 1, create: true);
        await InsertAsync(other, 1, create: false);
        int before = (await BackendsAsync(database)).Count;
        await counters.BeforeAsync(pool);
        await Assert.That((await BackendsAsync(database)).Count).IsEqualTo(before);
    }

    [Test]
    public async Task FailsWhileAWorkerConnectionIsOpen()
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Worker("forgotten"));
        await using var counters = new SuiteCounters(profile, [database], BenchCpu.ProcessCpuNs);
        await counters.BeforeAsync(pool);
        await using var heldScope = await WorkflowConnectionScope.OpenAsync(pool);
        var held = heldScope.Connection;
        await Assert.That(() => counters.AfterAsync(1, () => Task.CompletedTask)).Throws<TimeoutException>().WithMessageMatching("*forgotten*");
    }

    [Test]
    public async Task FailsWhenStatementsWereEvicted()
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Worker("worker"));
        await using var counters = new SuiteCounters(profile, [database], BenchCpu.ProcessCpuNs);
        await counters.BeforeAsync(pool);
        var query = new StringBuilder("SELECT 1");
        for (int columns = 1; columns <= 300; columns++)
        {
            await using NpgsqlCommand command = pool.CreateCommand(query.ToString());
            await command.ExecuteNonQueryAsync();
            query.Append(",1");
        }

        await Assert.That(() => counters.AfterAsync(1, async () => await pool.DisposeAsync())).Throws<InvalidOperationException>().WithMessageMatching("*evicted*");
    }

    /// <summary>The statistics hide the arguments of set_config, so the second text can only be found by the name of its query.</summary>
    [Test]
    [Arguments("BEGIN; SELECT set_config('statement_timeout', '0', true); COMMIT", false)]
    [Arguments("BEGIN; SET LOCAL synchronous_commit = off; COMMIT", true)]
    [Arguments("BEGIN; WITH async_commit AS MATERIALIZED (SELECT set_config('synchronous_commit', 'off', true) AS value) SELECT value FROM async_commit; COMMIT", true)]
    public async Task FindsAStatementThatCommitsWithoutAFlush(string sql, bool relaxed)
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await Assert.That(() => SuiteCounters.CheckCommitsAsync(database)).Throws<InvalidOperationException>().WithMessageMatching("*they prove nothing*");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Embedded("worker"));
        await using (NpgsqlCommand command = pool.CreateCommand(sql))
        {
            await command.ExecuteNonQueryAsync();
        }

        if (relaxed)
        {
            await Assert.That(() => SuiteCounters.CheckCommitsAsync(database)).Throws<InvalidOperationException>().WithMessageMatching("*without a flush*");
        }
        else
        {
            await SuiteCounters.CheckCommitsAsync(database);
        }
    }

    /// <summary>The first statement is the one that Bifrost sends for a start on a pool with a pending limit.</summary>
    [Test]
    [Arguments("SELECT 1 FROM bifrost_allocation.pool WHERE pool = $1 FOR NO KEY UPDATE", true)]
    [Arguments("SELECT 1 FROM bifrost_allocation.pool WHERE pool = $1", false)]
    public async Task FindsAStartThatLocksItsPool(string sql, bool locks)
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Embedded("worker"));
        await using (NpgsqlCommand create = pool.CreateCommand("CREATE SCHEMA bifrost_allocation; CREATE TABLE bifrost_allocation.pool (pool text PRIMARY KEY)"))
        {
            await create.ExecuteNonQueryAsync();
        }

        await using (NpgsqlCommand start = pool.CreateCommand(sql))
        {
            PgParamBuilder.For(start.Parameters).Text("bench");
            await start.ExecuteNonQueryAsync();
        }

        if (locks)
        {
            await Assert.That(() => SuiteCounters.CheckPendingLimitAsync(database)).Throws<InvalidOperationException>().WithMessageMatching("*locked the pool*");
        }
        else
        {
            await SuiteCounters.CheckPendingLimitAsync(database);
        }
    }

    /// <summary>The profile has 8 connections for the workers and 4 for the clients.</summary>
    [Test]
    public async Task EachPoolHasTheConnectionsOfItsWorkersAndItsClients()
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await Assert.That((Size(database.Worker("a")), Size(database.Embedded("a")), Size(database.Client("a")))).IsEqualTo((8, 12, 4));
        await Assert.That(new NpgsqlConnectionStringBuilder(database.Client("a")).Timeout).IsEqualTo(0);

        static int Size(string connection) => new NpgsqlConnectionStringBuilder(connection).MaxPoolSize;
    }

    /// <summary>The engine keeps a connection of its pool, as a listener does. All connections exist after the fill, and a later burst opens none.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TheFillOpensAllConnectionsOfThePool(bool engineKeepsOne)
    {
        BenchProfile profile = TestProfile.Load();
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(profile, _npgsql!, "suite_test");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Embedded("worker"));
        await using var kept = engineKeepsOne ? await WorkflowConnectionScope.OpenAsync(pool) : default;
        await Assert.That((await BackendsAsync(database)).Count).IsEqualTo(engineKeepsOne ? 1 : 0);
        await Assert.That(await SuitePool.FillAsync(pool)).IsEqualTo(12);
        HashSet<int> filled = await BackendsAsync(database);
        await Assert.That(filled.Count).IsEqualTo(12);
        await Task.WhenAll(Enumerable.Range(0, 40).Select(async _ =>
        {
            await using NpgsqlCommand work = pool.CreateCommand("SELECT pg_sleep(0.01)");
            await work.ExecuteNonQueryAsync();
        }));
        await Assert.That((await BackendsAsync(database)).SetEquals(filled)).IsTrue();
    }

    private static async Task<HashSet<int>> BackendsAsync(SuiteDatabase database)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.Monitor);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand("SELECT pid FROM pg_stat_activity WHERE datname = $1 AND application_name = 'worker'", connection);
        PgParamBuilder.For(command.Parameters).Text(database.Name);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        HashSet<int> pids = [];
        while (await reader.ReadAsync())
        {
            pids.Add(reader.GetInt32(0));
        }

        return pids;
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AClosedCellOfASmallEngineGivesOneRowUnlessARunIsWrong(bool wrongResult)
    {
        DirectoryInfo directory = Directory.CreateTempSubdirectory();
        try
        {
            string FileOf(string name) => Path.Combine(directory.FullName, name);
            await File.WriteAllTextAsync(FileOf("profile"), TestProfile.Json());
            await File.WriteAllTextAsync(FileOf("store"), JsonSerializer.Serialize(new { postgres = new { npgsql = _npgsql } }));
            await File.WriteAllTextAsync(FileOf("cells"), """[{ "arm": "small", "entry": "fork4", "code": "A1", "load": "closed", "depth": 8, "variant": "", "params": { "warmup_runs": 3, "ramp_s": 0.2, "window_s": 1 } }]""");
            Environment.SetEnvironmentVariable("BENCH_PROFILE", FileOf("profile"));
            int code = await SuiteCommand.RunAsync(
                ["suite-run", "--store", FileOf("store"), "--cells", FileOf("cells"), "--out", FileOf("rows")],
                new Dictionary<string, SuiteArm> { ["small"] = new(_ => throw new NotSupportedException(), cell => RunSmallEngineAsync(cell, wrongResult)) },
                _ => throw new NotSupportedException());

            string[] rows = await File.ReadAllLinesAsync(FileOf("rows"));
            await Assert.That((code, rows.Length)).IsEqualTo(wrongResult ? (1, 1) : (0, 2));
            if (wrongResult)
            {
                return;
            }

            Dictionary<string, string> cells = SuiteRow.Columns.Zip(rows[1].Split(',')).ToDictionary(cell => cell.First, cell => cell.Second);
            await Assert.That((cells["stmts_per_unit"], cells["work_verified"], cells["census_verified"])).IsEqualTo(("2", "true", "true"));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    /// <summary>An engine with one insert at the start and one update at the end of a run, in the cell order of Shared/README.md.</summary>
    private static async Task<SuiteRow> RunSmallEngineAsync(SuiteContext cell, bool wrongResult)
    {
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(cell.Profile, cell.Store.Text("postgres.npgsql"), "small");
        await using NpgsqlDataSource pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Worker("worker") + ";No Reset On Close=true");
        await using var counters = new SuiteCounters(cell.Profile, [database], BenchCpu.ProcessCpuNs);
        await ExecuteAsync("CREATE TABLE run (scope text, id int, started timestamptz DEFAULT clock_timestamp(), ended timestamptz, result int, PRIMARY KEY (scope, id))");

        await cell.Load.WarmUpAsync(run => StartAsync("warm", run), async () => (await ReadAsync("warm")).Count);
        await counters.BeforeAsync(pool);
        cell.Log.Reset();
        await cell.Load.ClosedAsync(cell.Cell.Depth, cell.Cell.Number("ramp_s"), cell.Cell.Number("window_s"), run => StartAsync("run", run));
        await cell.Load.DrainAsync(() => counters.PollAsync("SELECT count(*) FROM run WHERE scope = 'run' AND ended IS NOT NULL"));
        SuiteCost cost = await counters.AfterAsync(cell.Load.Started, async () => await pool.DisposeAsync());

        List<(RunTimes Times, int Result)> runs = await ReadAsync("run");
        SuiteCensus.Same("results", Enumerable.Range(0, cell.Load.Started).Select(run => (run, run + 1)), runs.Select(run => (run.Times.Run, run.Result)));
        SuiteCensus.Same("handler entries", Enumerable.Range(0, cell.Load.Started), cell.Log.Entries.Select(entry => entry.Run));
        return cell.Row("bifrost", "postgres").Set(cell.Load.Measure([.. runs.Select(run => run.Times)])).Set(cost).Set("peak_handlers", cell.Log.Peak).CensusPassed();

        async Task ExecuteAsync(string sql)
        {
            await using NpgsqlCommand command = pool.CreateCommand(sql);
            await command.ExecuteNonQueryAsync();
        }

        async Task StartAsync(string scope, int run)
        {
            await ExecuteAsync($"INSERT INTO run (scope, id) VALUES ('{scope}', {run})");
            _ = Task.Run(async () =>
            {
                using (cell.Log.Enter(run, "work", 1))
                {
                    await Task.Delay(200);
                }

                await ExecuteAsync($"UPDATE run SET ended = clock_timestamp(), result = {(wrongResult && scope == "run" && run == 7 ? 0 : run + 1)} WHERE scope = '{scope}' AND id = {run}");
                cell.Load.RunReturned(run);
            });
        }

        async Task<List<(RunTimes Times, int Result)>> ReadAsync(string scope)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.Harness);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(
                "SELECT id, (extract(epoch FROM started) * 1000000000)::bigint, (extract(epoch FROM ended) * 1000000000)::bigint, result FROM run WHERE scope = $1 AND ended IS NOT NULL", connection);
            PgParamBuilder.For(command.Parameters).Text(scope);
            List<(RunTimes Times, int Result)> runs = [];
            await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                runs.Add((new RunTimes(reader.GetInt32(0), reader.GetInt64(1), reader.GetInt64(2)), reader.GetInt32(3)));
            }

            return runs;
        }
    }

    /// <summary>Commits <paramref name="each"/> inserts on each of <see cref="Connections"/> connections and leaves the connections in the pool.</summary>
    private static async Task InsertAsync(NpgsqlDataSource pool, int each, bool create)
    {
        await using var connections = await WorkflowConnectionScope.OpenBatchAsync(pool, Connections);
        if (create)
        {
            await using var table = new NpgsqlCommand("CREATE TABLE work (id bigint GENERATED ALWAYS AS IDENTITY, note text NOT NULL)", connections[0]);
            await table.ExecuteNonQueryAsync();
        }

        await Task.WhenAll(Enumerable.Range(0, connections.Count).Select(async index =>
        {
            var connection = connections[index];
            await using var insert = new NpgsqlCommand("INSERT INTO work (note) VALUES ('x')", connection);
            for (int i = 0; i < each; i++)
            {
                await insert.ExecuteNonQueryAsync();
            }
        }));
    }
}
