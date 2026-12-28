// =============================================================================
// <copyright file="SuiteStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;

using Bifrost.Postgres;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>What the census counted in the store.</summary>
internal sealed record SuiteFindings(ILookup<string, RunTimes> Runs, int Retries, int Compensations, int Children);

/// <summary>The harness queries on the tables of Bifrost.Server, and the census of CONTRACT.md section 5.</summary>
internal static class SuiteStore
{
    public const string Measured = "run-";
    public const string WarmUp = "warm-";

    public const string PendingApprovals = "SELECT scope, approval_id FROM bifrost_server.workflow_approval WHERE status = 'Pending'";

    /// <summary>The first character that Bifrost puts after the scope of a run to name its fork arms.</summary>
    private const string ArmMark = "position(chr(31) IN scope)";

    /// <summary>The last state of each run. Fork arms and child runs are runs of their own.</summary>
    private const string Runs = $"""
        SELECT r.tenant, split_part(r.scope, chr(31), 1), CASE WHEN {ArmMark} > 0 THEN 'arm' WHEN r.workflow_name = 'main' THEN 'run' ELSE 'child' END,
               r.status, (c.payload->>'index')::int, (c.payload->>'value')::bigint, {PayloadHash},
               (extract(epoch FROM r.started_at) * 1000000000)::bigint, (extract(epoch FROM r.updated_at) * 1000000000)::bigint
        FROM bifrost_server.workflow_run r CROSS JOIN LATERAL (
            SELECT state_envelope->'payload' AS payload FROM bifrost_server.workflow_checkpoint WHERE run_id = r.run_id ORDER BY revision DESC LIMIT 1) c
        """;

    /// <summary>The committed state that each step of a run got. The end of a rollback has a dispatch without a node.</summary>
    private const string Steps = $"""
        SELECT r.tenant, (c.payload->>'index')::int, s.node_key, (c.payload->>'value')::bigint, {PayloadHash}
        FROM bifrost_server.workflow_run r JOIN bifrost_server.workflow_checkpoint s USING (run_id), LATERAL (SELECT s.state_envelope->'payload' AS payload) c
        WHERE s.staged_dispatch IS NOT NULL AND s.node_key IS NOT NULL
        """;

    private const string Attempts = """
        SELECT r.tenant, (s.state_envelope->'payload'->>'index')::int, s.node_key, a.attempt
        FROM bifrost_server.workflow_attempt_event a JOIN bifrost_server.workflow_checkpoint s USING (run_id, revision) JOIN bifrost_server.workflow_run r USING (run_id)
        """;

    private const string PayloadHash = "coalesce(left(encode(sha256(convert_to(c.payload->>'payload', 'UTF8')), 'hex'), 16), '')";

    /// <summary>Counts the finished main runs whose scope starts with <paramref name="prefix"/>.</summary>
    /// <param name="prefix">The start of the scope.</param>
    /// <param name="tenant">A pattern for the tenants of the runs.</param>
    /// <param name="also">What a finished run must also have.</param>
    public static string Finished(string prefix, string tenant = "%", string also = "true") => $"SELECT count(*) {FinishedRuns(prefix, tenant, also)}";

    /// <summary>Reads the indexes of the same runs on a connection of its own, so that a timeout can name the runs that are missing.</summary>
    public static async Task<IEnumerable<int>> FinishedIndexesAsync(string connectionString, string prefix, string tenant = "%", string also = "true") =>
        await ReadAsync(connectionString, $"SELECT substr(scope, {prefix.Length + 1})::int {FinishedRuns(prefix, tenant, also)}", row => row.GetInt32(0));

    private static string FinishedRuns(string prefix, string tenant, string also) => $"""
        FROM bifrost_server.workflow_run WHERE workflow_name = 'main' AND scope LIKE '{prefix}%' AND {ArmMark} = 0
          AND status IN ('Succeeded', 'Failed', 'Cancelled', 'ReviewRequired') AND tenant LIKE '{tenant}' AND {also}
        """;

    /// <summary>Polls until <paramref name="count"/> gives <paramref name="want"/>. At the cell timeout the fault names the runs that are missing.</summary>
    public static async Task UntilAsync(SuiteLoad load, Func<Task<long>> count, long want, string what)
    {
        while (await count() is var have && have < want)
        {
            await (load.Left > TimeSpan.Zero ? Task.Delay(load.ClientPollMs) : throw await load.TimeoutAsync($"{have} of {want} {what} at the cell timeout"));
        }
    }

    public static async Task<List<T>> ReadAsync<T>(string connectionString, string sql, Func<NpgsqlDataReader, T> read)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        List<T> rows = [];
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(read(reader));
        }

        return rows;
    }

    /// <summary>Checks after a warm-up, and before the counters start, that nothing is open.</summary>
    public static Task CheckWarmUpAsync(SuiteDatabase database, double leaseS, int pollMs) => SuiteBifrost.CheckNothingIsOpenAsync(
        () => ReadAsync(database.Harness, SuiteBifrost.OpenWork(), SuiteBifrost.Kind), leaseS, killed: false, pollMs);

    /// <summary>The same check with counted polls, for a cell that runs.</summary>
    public static Task CheckNothingIsOpenAsync(SuiteCounters counters, SuiteDatabase database, double leaseS, bool killed, int pollMs) => SuiteBifrost.CheckNothingIsOpenAsync(
        () => counters.PollAsync(database, SuiteBifrost.OpenWork(), SuiteBifrost.Kind), leaseS, killed, pollMs);

    /// <summary>
    /// Proves directly before a kill that these runs, and no other open ones, are at the held step with the steps and turns before it committed,
    /// and that the lease of each one did not end.
    /// </summary>
    public static async Task CheckHeldAsync(SuiteCounters counters, SuiteDatabase database, SuiteWorkload workload, string held, IEnumerable<int> runs, int turns) => SuiteCensus.Same(
        "held runs",
        runs.Select(run => (run, "Running", held, workload.Facts(run).Steps.Single(step => step.Step == held).Before, (long)turns, true)),
        await counters.PollAsync(
            database,
            $"""
            SELECT (s.state_envelope->'payload'->>'index')::int, r.status, r.current_node, (s.state_envelope->'payload'->>'value')::bigint,
                   (SELECT count(*) FROM bifrost_effects.attempt_step_memo m WHERE m.effect_scope = s.effect_scope),
                   r.lease_id IS NOT NULL AND r.lease_expires_at > clock_timestamp()
            FROM bifrost_server.workflow_run r JOIN bifrost_server.workflow_checkpoint s USING (run_id, revision)
            WHERE r.scope LIKE '{workload.Measured}%' AND r.status NOT IN ('Succeeded', 'Failed')
            """,
            row => (row.GetInt32(0), row.GetString(1), row.GetString(2), row.GetInt64(3), row.GetInt64(4), row.GetBoolean(5))));

    /// <summary>
    /// Compares every stored run and step of the measured runs, and every handler entry, with the facts of <paramref name="started"/>.
    /// The warm-up runs have indexes from <see cref="SuiteWorkload.WarmBase"/>. The store records the attempts of a step only when
    /// it needed more than one.
    /// </summary>
    public static async Task<SuiteFindings> CensusAsync(
        string connectionString,
        SuiteWorkload workload,
        IEnumerable<(string Tenant, int Run)> started,
        IEnumerable<(string Tenant, int Run, string Step, int Attempt)> entries)
    {
        (string Tenant, int Run, RunFacts Facts, string Hash)[] want = [.. started
            .Select(run => (run.Tenant, run.Run, workload.Facts(run.Run), workload.Start(run.Run).Payload is { } payload ? SuitePayload.Checksum(payload) : string.Empty))];
        var runs = (await ReadAsync(connectionString, Runs, row => (
            Tenant: row.GetString(0), Scope: row.GetString(1), Kind: row.GetString(2), Status: row.GetString(3), Run: row.GetInt32(4), Value: row.GetInt64(5), Hash: row.GetString(6),
            Times: new RunTimes(row.GetInt32(4), row.GetInt64(7), row.GetInt64(8))))).Where(run => run.Run < SuiteWorkload.WarmBase).ToList();
        SuiteCensus.Same(
            "runs",
            want.Select(run => (run.Tenant, workload.Measured + run.Run, run.Run, run.Facts.Status, run.Facts.Result, run.Hash)),
            runs.Where(run => run.Kind == "run").Select(run => (run.Tenant, run.Scope, run.Run, run.Status, run.Value, run.Hash)));
        SuiteCensus.Same(
            "fork arms",
            want.SelectMany(run => run.Facts.Arms.Select(arm => (run.Tenant, workload.Measured + run.Run, run.Run, "Succeeded", arm.After))),
            runs.Where(run => run.Kind == "arm").Select(run => (run.Tenant, run.Scope, run.Run, run.Status, run.Value)));
        await SameAsync(
            connectionString, "joins", want.Where(run => run.Facts.Arms.Length > 0).Select(run => (run.Tenant, workload.Measured + run.Run, run.Facts.Arms.Length)),
            $"SELECT tenant, scope, total_arms FROM bifrost_server.workflow_join_barrier WHERE joined AND scope LIKE '{workload.Measured}%'", row => (row.GetString(0), row.GetString(1), row.GetInt32(2)));
        int children = SuiteCensus.Same(
            "child runs",
            want.Where(run => run.Facts.Child is not null).Select(run => (run.Tenant, run.Run, run.Facts.Child!.Status, run.Facts.Child.Result)),
            runs.Where(run => run.Kind == "child").Select(run => (run.Tenant, run.Run, run.Status, run.Value)));
        SuiteCensus.Same(
            "committed step inputs",
            want.SelectMany(run => run.Facts.States.Select(state => (run.Tenant, run.Run, state.Node, state.Value, run.Hash))),
            (await ReadAsync(connectionString, Steps, row => (Tenant: row.GetString(0), Run: row.GetInt32(1), Step: row.GetString(2), Value: row.GetInt64(3), Hash: row.GetString(4))))
                .Where(step => step.Run < SuiteWorkload.WarmBase));

        int attempts = SuiteCensus.Same(
            "attempts of retried steps",
            want.SelectMany(run => run.Facts.Everything.Where(step => workload.StoresAttempts && step.Attempts > 1).SelectMany(step => ExpandAttempts(run.Tenant, run.Run, step.Step, step.Attempts))),
            (await ReadAsync(connectionString, Attempts, row => (Tenant: row.GetString(0), Run: row.GetInt32(1), Step: row.GetString(2), Attempt: row.GetInt32(3))))
                .Where(attempt => attempt.Run < SuiteWorkload.WarmBase));
        int retried = want.Sum(run => run.Facts.Everything.Count(step => workload.StoresAttempts && step.Attempts > 1));
        int compensations = await SameAsync(
            connectionString, "compensations", want.Where(run => run.Facts.Undo is not null).Select(run => (run.Tenant, workload.Measured + run.Run, run.Facts.Steps[0].Step, run.Facts.Status)), $"""
            SELECT l.tenant, l.scope, l.node_key, b.final_outcome FROM bifrost_server.workflow_compensation_ledger l JOIN bifrost_server.workflow_rollback b USING (run_id)
            WHERE l.rolled_back AND b.completed AND l.scope LIKE '{workload.Measured}%'
            """, row => (row.GetString(0), row.GetString(1), row.GetString(2), row.GetString(3)));
        SuiteCensus.Same(
            "handler entries",
            want.SelectMany(run => run.Facts.Everything.SelectMany(step => ExpandAttempts(run.Tenant, run.Run, step.Step, step.Attempts))),
            entries);
        return new SuiteFindings(runs.Where(run => run.Kind == "run").ToLookup(run => run.Tenant, run => run.Times), attempts - retried, compensations, children);
    }

    private static IEnumerable<(string Tenant, int Run, string Step, int Attempt)> ExpandAttempts(string tenant, int run, string step, int attempts) =>
        Enumerable.Range(1, attempts).Select(attempt => (tenant, run, step, attempt));

    /// <summary>Compares the rows of one query with one fact for each run.</summary>
    public static async Task<int> SameAsync<T>(string connectionString, string what, IEnumerable<T> expected, string sql, Func<NpgsqlDataReader, T> read)
        where T : IComparable<T> => SuiteCensus.Same(what, expected, await ReadAsync(connectionString, sql, read));

    /// <summary>Compares the memoized turns of the first <paramref name="runs"/> runs with the payloads that their indexes imply.</summary>
    public static Task<int> CheckMemosAsync(string connectionString, BenchProfile profile, SuiteCell cell, int runs)
    {
        (int seed, int turns, int bytes) = (profile.Int("contract.seed"), cell.Int("turns"), cell.Int("result_bytes"));
        return SameAsync(
            connectionString,
            "memoized turns",
            Enumerable.Range(0, runs).SelectMany(run => Enumerable.Range(0, turns)
                .Select(turn => (run, SuiteWorkload.TurnKey(turn), SuitePayload.Checksum(SuiteWorkload.TurnPayload(seed, run, turn, turns, bytes))))),
            $"""
            SELECT (s.state_envelope->'payload'->>'index')::int, m.step_key, left(encode(sha256(convert_to(m.payload #>> '{"{}"}', 'UTF8')), 'hex'), 16)
            FROM bifrost_effects.attempt_step_memo m JOIN bifrost_server.workflow_checkpoint s USING (effect_scope)
            WHERE (s.state_envelope->'payload'->>'index')::int < {SuiteWorkload.WarmBase}
            """,
            memo => (memo.GetInt32(0), memo.GetString(1), memo.GetString(2)));
    }

    /// <summary>The identity of the decision <c>decision-&lt;i&gt;</c>. The server takes only a GUID.</summary>
    public static Guid DecisionOf(int run) => new(SHA256.HashData(Encoding.UTF8.GetBytes($"decision-{run}")).AsSpan(0, 16));
}

/// <summary>
/// The durability barrier of the probes. At the entry of each handler it reads the run on a connection of its own, which sees
/// only committed rows. The run must be at this step, with the result of the step before it as its state.
/// </summary>
internal sealed class SuiteBarrier(string connectionString)
{
    private const string State = """
        SELECT s.node_key || ' ' || (s.state_envelope->'payload'->>'index') || ' ' || (s.state_envelope->'payload'->>'value')
        FROM bifrost_server.workflow_run r JOIN bifrost_server.workflow_checkpoint s ON s.run_id = r.run_id AND s.revision = r.revision
        WHERE r.active_work_id = $1::uuid
        """;

    private const string Memos = "SELECT count(*)::text FROM bifrost_effects.attempt_step_memo WHERE effect_scope = $1";

    private const string Settings = "SELECT concat_ws(' ', current_setting('fsync'), current_setting('full_page_writes'), current_setting('synchronous_commit'))";

    /// <summary>
    /// Statements of the cell that can change <c>synchronous_commit</c>. The statistics replace the arguments of <c>set_config</c>
    /// with parameters, so each call counts, except the one that pins the planner and the one with which the schema check of a
    /// starting server restores <c>search_path</c>.
    /// </summary>
    private const string Changes = """
        SELECT coalesce(string_agg(s.query, '; '), 'none') FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
        WHERE d.datname = $1 AND s.query ~* '(\mset +(local +|session +)?synchronous_commit|\mset_config\M)'
          AND s.query NOT LIKE '%) AS bifrost_planner_pin,%' AND s.query <> 'SELECT pg_catalog.set_config($2,$1,$3)'
        """;

    /// <summary>Functions that name the setting. The statistics do not show the statements inside a function.</summary>
    private const string Functions = """
        SELECT coalesce(string_agg(proname, '; '), 'none') FROM pg_proc WHERE pronamespace <> 'pg_catalog'::regnamespace AND (prosrc ~* 'synchronous_commit' OR proconfig::text ~* 'synchronous_commit')
        """;

    private readonly SuiteGate _connections = new(SuitePool.CheckConnections);
    private readonly ConcurrentQueue<string> _broken = new();

    /// <summary>The first check that failed.</summary>
    public string? Broken => _broken.TryPeek(out string? first) ? first : null;

    public Task EnteredAsync(SuiteStep step) =>
        CheckAsync(State, step.Context.WorkId, $"{RunFacts.NodeOf(step.Name)} {step.State.Index} {step.State.Value}", $"the step {step.Name} of run {step.State.Index} started");

    public Task TurnsDoneAsync(SuiteStep step, int turns) =>
        CheckAsync(Memos, step.Context.EffectScope, $"{turns}", $"run {step.State.Index} had its {turns} turns");

    /// <summary>A commit waits for the disk in the sessions of the server, and no statement of the server turned that off.</summary>
    public async Task SettingsAsync(NpgsqlDataSource pool)
    {
        var database = new NpgsqlConnectionStringBuilder(connectionString);
        await using var sessionScope = await WorkflowConnectionScope.OpenAsync(pool);
        var session = sessionScope.Connection;
        await CheckAsync(session, Settings, null, "on on on", "a session of the server read fsync, full_page_writes and synchronous_commit");
        await CheckAsync(session, Functions, null, "none", "the functions that name synchronous_commit were read");
        await using var monitorScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(new NpgsqlConnectionStringBuilder(connectionString) { Database = "postgres" }.ConnectionString);
        var monitor = monitorScope.Connection;
        await CheckAsync(monitor, Changes, database.Database, "none", "the statements that can change synchronous_commit were read");
    }

    private Task CheckAsync(string sql, string key, string want, string moment) => _connections.CallAsync(async () =>
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await CheckAsync(connection, sql, key, want, moment);
        return true;
    });

    private async Task CheckAsync(NpgsqlConnection connection, string sql, string? key, string want, string moment)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        if (key is not null)
        {
            Bifrost.Postgres.PgParamBuilder.For(command.Parameters).Text(key);
        }

        string have = await command.ExecuteScalarAsync() as string ?? "nothing";
        if (!(have != want))
        {
            return;
        }

        string problem = $"When {moment}, the store had '{have}' and not '{want}'.";
        _broken.Enqueue(problem);
        throw new InvalidOperationException(problem);
    }
}
