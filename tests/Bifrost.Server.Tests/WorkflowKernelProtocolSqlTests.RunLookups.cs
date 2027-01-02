// =============================================================================
// <copyright file="WorkflowKernelProtocolSqlTests.RunLookups.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The lookups of one run by its key (migration <c>PinnedRunLookups</c>, #657): on a store without statistics each kernel
/// function reads the primary key of <c>workflow_run</c>, and its cost does not grow with the number of runs.
/// </summary>
/// <remarks>
/// The tables of a new store have no statistics, and a function keeps the plan of its first calls. So the test calls each
/// function on the empty store and again, on the same session, after the load of many runs of one workflow version.
/// </remarks>
public sealed partial class WorkflowKernelProtocolSqlTests
{
    private const int LoadedRuns = 5000;

    /// <summary>
    /// The most blocks of <c>workflow_run</c> and its indexes that one call may read. A read of each loaded run needs
    /// several hundred.
    /// </summary>
    private const long RunBlockBound = 60;

    private const string LoadRuns = """
        INSERT INTO bifrost_server.workflow_run
            (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, service_schema)
        SELECT 't', 'flow', 1, 'load-' || g, gen_random_uuid(), 'dep', 'digest', 1, 1, 'Completed', ''
        FROM generate_series(1, 5000) AS g
        """;

    private const string RunReads = """
        SELECT COALESCE(sum(pg_stat_get_xact_numscans(c.oid)) FILTER (WHERE c.relname IN
                   ('workflow_run_by_workflow_idx', 'workflow_run_tenant_search_idx')), 0)::bigint,
               COALESCE(sum(pg_stat_get_xact_numscans(c.oid)) FILTER (WHERE c.relkind = 'r'), 0)::bigint,
               COALESCE(sum(pg_stat_get_xact_numscans(c.oid)) FILTER (WHERE c.relname = 'workflow_run_pkey'), 0)::bigint,
               COALESCE(sum(pg_stat_get_xact_blocks_fetched(c.oid)), 0)::bigint
        FROM pg_class AS c
        WHERE c.oid = 'bifrost_server.workflow_run'::regclass
           OR c.oid IN (SELECT i.indexrelid FROM pg_index AS i WHERE i.indrelid = 'bifrost_server.workflow_run'::regclass)
        """;

    private const string StartParent = """
        SELECT kt.start('x', 100, interval '1 hour');
        SELECT o_code FROM bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
            ARRAY[7::smallint], ARRAY[kt.u(120)], ARRAY['call'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[NULL::text], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid],
            NULL::integer[], NULL::uuid[],
            ARRAY[0], ARRAY[kt.u(120)], ARRAY[0], ARRAY[NULL::text], ARRAY['child'], ARRAY[1], ARRAY['x/child'], ARRAY[kt.u(130)],
            ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{}'], ARRAY[''], ARRAY[''],
            ARRAY[kt.u(131)], ARRAY['p1'], ARRAY[''], ARRAY['{}'], ARRAY[NULL::jsonb], p_wait => true);
        """;

    private static readonly RunLookup[] RunLookups =
    [
        new(
            "admit_queued_carrier_v1",
            "SELECT 1",
            "SELECT bifrost_server.admit_queued_carrier_v1('', 'p2', 't', 'flow', 1, 'x', 1, 1, kt.u(101), '{}'::jsonb)::text",
            "10"),
        new("advance_leases_v2", StartRunForAnHour, "SELECT kt.finish('x', 100, 1, true)", "0:1"),
        new(
            "advance_leases_v2",
            StartRunForAnHour + "; UPDATE bifrost_server.workflow_run SET lease_id = kt.u(999) WHERE ctid = (SELECT ctid FROM bifrost_server.workflow_run WHERE run_id = kt.u(100))",
            "SELECT kt.finish('x', 100, 1, false)",
            string.Empty),
        new(
            "claim_due_waits_v2",
            StartRunForAnHour,
            "SELECT count(*)::text FROM bifrost_server.claim_due_waits_v2('p1', interval '1 minute', 8) WHERE o_is_horizon",
            "1"),
        new(
            "deliver_signals_batch_v1",
            StartRunForAnHour,
            """
            SELECT o_code::text FROM bifrost_server.deliver_signals_batch_v1(
                '', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[],
                ARRAY['delivery'], ARRAY['go'], ARRAY['schema'], ARRAY['hash'], ARRAY['{}'], ARRAY['actor'], ARRAY[''], ARRAY[false])
            """,
            "4"),
        new("rotate_step_leases_batch_v1", StartRunForAnHour, RotateFirstLease, "true"),
        new(
            "write_attempt_step_memos_batch_v1",
            StartRunForAnHour,
            """
            SELECT o_applied::text FROM bifrost_server.write_attempt_step_memos_batch_v1(
                ARRAY[0], ARRAY['t'], ARRAY[kt.u(101)], ARRAY[1]::bigint[], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                ARRAY['effect'], ARRAY['test'], ARRAY['schema'], ARRAY['{}'])
            """,
            "true"),
        new("apply_wait_inputs_v1", StartRunForAnHour + "; SELECT kt.approval('x', 100, 1)", "SELECT kt.decide('x', 100, 2, 500, 'Approved')", "0:1"),
        new(
            "claim_expired_leases_v2",
            "SELECT kt.start('x', 100, interval '1 microsecond')",
            "SELECT count(*)::text FROM bifrost_server.claim_expired_leases_v2('p1', interval '1 minute', 8, NULL, NULL, NULL, NULL, true)",
            "1"),
        new(
            "claim_expired_leases_v2",
            """
            SELECT kt.start('x', 100, interval '1 microsecond');
            UPDATE bifrost_allocation.generation SET generation = 2 WHERE tenant = 't' AND scope = 'wf:flow@1:x';
            """,
            "SELECT count(*)::text FROM bifrost_server.claim_expired_leases_v2('p1', interval '1 minute', 8, NULL, NULL, NULL, NULL, true)",
            "0"),
        new(
            "commit_transition_v1",
            StartRunForAnHour,
            """
            SELECT o_code::text FROM bifrost_server.commit_transition_v1('', 't', 'flow', 1, 'x', 1, 1, kt.u(102), kt.u(103),
                false, 0::smallint, NULL, 'Completed', '', '', '{"s":2}', '{}', '', '', NULL, NULL,
                NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
            """,
            "1"),
        new(
            "hand_off_cross_pool_v1",
            StartRunForAnHour,
            """
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.hand_off_cross_pool_v1(
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'], ARRAY[''], ARRAY['p1'], ARRAY['p2'], ARRAY[true],
                ARRAY[kt.u(112)], ARRAY[kt.u(113)], ARRAY[kt.u(111)], ARRAY[10], ARRAY[10], ARRAY[8], ARRAY[8], interval '1 minute')
            """,
            "0:1"),
        new("hand_off_lease_v2", StartRunForAnHour, "SELECT kt.hand_off('x', 100, 1, true)", "0:1"),
        new("hand_off_lease_v2", StartRunForAnHour, "SELECT kt.hand_off('x', 100, 7, false)", "0:6"),
        new("kernel_leave_step_v1", StartRunForAnHour, "SELECT kt.approval('x', 100, 1)", "1:2"),
        new(
            "kernel_lock_for_operator_v1",
            StartRunForAnHour,
            "SELECT o_code::text FROM bifrost_server.kernel_lock_for_operator_v1('', 't', 'flow', 1, 'x', 1, 1)",
            "8"),
        new(
            "kernel_side_records_v1",
            StartParent,
            """
            SELECT 'done' FROM bifrost_server.kernel_side_records_v1(clock_timestamp(), ARRAY[0], ARRAY[kt.u(130)], ARRAY[0], ARRAY['t'],
                ARRAY['child'], ARRAY[1], ARRAY['x/child'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[0], ARRAY[2::smallint], ARRAY[kt.u(120)],
                ARRAY[NULL::uuid], ARRAY[NULL::uuid], ARRAY[0], ARRAY[NULL::bigint], ARRAY['Completed'], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text])
            """,
            "done"),
        new(
            "materialize_carrier_v2",
            StartRunForAnHour,
            "SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103))::text",
            "true"),
        new(
            "park_carrier_v1",
            StartCarrierForAnHour,
            "SELECT o_code::text FROM bifrost_server.park_carrier_v1('t', 'flow', 1, 'x', 1, 1, kt.u(102), kt.u(103), interval '1 hour')",
            "1"),
        new(
            "read_wake_plan_v1",
            StartRunForAnHour + "; UPDATE bifrost_server.workflow_run SET service_schema = 'svc' WHERE scope = 'x'",
            "SELECT (wake_at > observed_at)::text FROM bifrost_server.read_wake_plan_v1('svc', ARRAY['p1'], ARRAY[8], ARRAY[8], ARRAY[]::text[])",
            "true"),
        new(
            "read_workflow_snapshots_v1",
            StartRunForAnHour,
            "SELECT count(*)::text FROM bifrost_server.read_workflow_snapshots_v1(ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x']) WHERE o_kind = 1",
            "1"),
        new(
            "release_slot_v2",
            StartRunForAnHour,
            "SELECT bifrost_server.release_slot_v2(ARRAY['t'], ARRAY[kt.u(102)], ARRAY[kt.u(103)], false)::text",
            "1"),
        new(
            "renew_leases_v1",
            StartRunForAnHour,
            """
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.renew_leases_v1(ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                ARRAY[kt.u(102)], ARRAY[kt.u(103)], interval '2 hours')
            """,
            "1:1"),
        new(
            "renew_leases_v1",
            StartRunForAnHour,
            """
            SELECT string_agg(o_ord || ':' || o_code, ',') FROM bifrost_server.renew_leases_v1(ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                ARRAY[kt.u(102)], ARRAY[kt.u(999)], interval '2 hours')
            """,
            "1:6"),
        new(
            "rotate_carrier_v1",
            StartCarrierForAnHour,
            """
            SELECT o_code::text FROM bifrost_server.rotate_carrier_v1('t', 'flow', 1, 'x', 1, 1, kt.u(102), kt.u(103), kt.u(104),
                interval '1 minute')
            """,
            "1"),
        new(
            "stamp_held_settlements_v1",
            StartParent + "UPDATE bifrost_server.workflow_child_link SET terminal_outcome = 'Completed', settle_key = NULL WHERE call_id = kt.u(120)",
            "SELECT bifrost_server.stamp_held_settlements_v1(8)::text",
            "1"),
        new(
            "start_carried_v1",
            "SELECT 1",
            $$"""
            SELECT o_code::text FROM bifrost_server.start_carried_v1('t', 'flow', 1, 'x', kt.u(100), 'dep', 'digest', 'first', '{"s":1}', '{}',
                'op', 'effect', '', '', '', 'p2', 10, 10, kt.u(101), {{CarrierSuccessorIntentOfX}}::jsonb)
            """,
            "1"),
        new(
            "start_children_batch_v1",
            StartRunForAnHour,
            """
            SELECT o_code || ':' || o_started FROM bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                ARRAY[7::smallint], ARRAY[kt.u(120)], ARRAY['call'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[NULL::text], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid],
                NULL::integer[], NULL::uuid[],
                ARRAY[0], ARRAY[kt.u(120)], ARRAY[0], ARRAY[NULL::text], ARRAY['flow'], ARRAY[1], ARRAY['x/child'], ARRAY[kt.u(130)],
                ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{}'], ARRAY[''], ARRAY[''],
                ARRAY[kt.u(131)], ARRAY['p1'], ARRAY[''], ARRAY['{}'], ARRAY[NULL::jsonb], p_wait => true)
            """,
            "1:1"),
        new(
            "yield_carrier_v1",
            StartCarrierForAnHour,
            "SELECT o_code::text FROM bifrost_server.yield_carrier_v1('t', 'flow', 1, 'x', 1, 1, kt.u(102), kt.u(103), interval '1 hour')",
            "1"),
    ];

    private const string RotateFirstLease = """
        SELECT o_rotated::text FROM bifrost_server.rotate_step_leases_batch_v1(
            ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[kt.u(102)],
            ARRAY[kt.u(103)], ARRAY[kt.u(104)], ARRAY[interval '1 hour'])
        """;

    private const string StartRunForAnHour = "SELECT kt.start('x', 100, interval '1 hour')";

    private const string StartCarrierForAnHour = """
        SELECT kt.start('x', 100, interval '1 hour');
        SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103));
        """;

    private static string CarrierSuccessorIntentOfX => CarrierSuccessorIntent.Replace("{scope}", "wf:flow@1:x", StringComparison.Ordinal);

    /// <summary>
    /// Each kernel function that looks up a run by its key reads the primary key and a bounded number of blocks, with the
    /// plan that the session made on the empty store.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task EachKernelFunctionReadsARunByItsPrimaryKeyOnAStoreWithoutStatistics()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("ALTER TABLE bifrost_server.workflow_run SET (autovacuum_enabled = false)");
        await using var sessionScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var session = sessionScope.Connection;
        var wrong = new List<string>();
        foreach (RunLookup lookup in RunLookups)
        {
            await CallAsync(session, lookup);
        }

        await using (var load = new NpgsqlCommand(LoadRuns, session))
        {
            await Assert.That(await load.ExecuteNonQueryAsync()).IsEqualTo(LoadedRuns);
        }

        foreach (RunLookup lookup in RunLookups)
        {
            (string result, long workflowIndexScans, long tableScans, long keyScans, long blocks) = await CallAsync(session, lookup);
            if (result != lookup.Result || workflowIndexScans != 0 || tableScans != 0 || keyScans == 0 || blocks > RunBlockBound)
            {
                wrong.Add($"{lookup.Function}: result '{result}', {workflowIndexScans} scans of the workflow index, {tableScans} table scans, "
                    + $"{keyScans} key scans, {blocks} blocks");
            }
        }

        await Assert.That(await db.TextAsync("SELECT reltuples::text FROM pg_class WHERE oid = 'bifrost_server.workflow_run'::regclass"))
            .IsEqualTo("-1").Because("the store has no statistics");
        await Assert.That(string.Join(Environment.NewLine, wrong)).IsEqualTo(string.Empty);
    }

    /// <summary>A retry can rotate only the exact locked visit. A run ID alone need not identify a tenant or scope.</summary>
    [Test]
    public async Task ALeaseRotationCannotTouchAnUnrelatedRunWithTheSameId()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(StartRunForAnHour);
        await db.ExecuteAsync("""
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, service_schema)
            VALUES ('other', 'flow', 1, 'x', kt.u(100), 'dep', 'digest', 1, 1, 'Completed', '')
            """);
        await Assert.That(await db.TextAsync(RotateFirstLease)).IsEqualTo("true");
        await Assert.That(await db.TextAsync(RotateFirstLease)).IsEqualTo("false");
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(tenant || ':' || attempt || ':' || (lease_id IS NULL), ',' ORDER BY tenant)
            FROM bifrost_server.workflow_run WHERE run_id = kt.u(100)
            """)).IsEqualTo("other:0:true,t:1:false");
        await Assert.That(await db.TextAsync("""
            SELECT (lease_id = kt.u(104))::text FROM bifrost_server.workflow_run WHERE tenant = 't' AND scope = 'x'
            """)).IsEqualTo("true");
    }

    /// <summary>
    /// No function of the store states the scope of <c>workflow_run</c> as an equality, because that lookup has no pinned
    /// index. The last assertion is the control of the search.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task NoKernelFunctionLooksUpARunByAnUnpinnedKey()
    {
        await using var db = await KernelDatabase.CreateAsync();
        var functions = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var command = db.Source.CreateCommand(
            "SELECT p.proname, p.prosrc FROM pg_proc AS p WHERE p.pronamespace = 'bifrost_server'::regnamespace"))
        await using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                functions[reader.GetString(0)] = reader.GetString(1);
            }
        }

        var unpinned = functions.Where(static function => UnpinnedLookups(function.Value).Any()).Select(static function => function.Key).Order(StringComparer.Ordinal);

        await Assert.That(functions.Count).IsGreaterThan(40);
        await Assert.That(string.Join(",", unpinned)).IsEqualTo(string.Empty);
        await Assert.That(UnpinnedLookups("SELECT 1 FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = $1 AND wr.scope = $2;").Any()).IsTrue();
    }

    /// <summary>
    /// The recovery claim and the release update a run by its tuple id. A commit that moves the run while the function waits
    /// for the lock leaves the old tuple id behind, and the function must still find the current version.
    /// </summary>
    /// <param name="write">The call that waits for the lock of the run.</param>
    /// <param name="facts">The facts of the run after the call.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(
        "SELECT bifrost_server.release_slot_v2(ARRAY['t'], ARRAY[kt.u(102)], ARRAY[kt.u(103)], false)::text",
        "true:moved:0:0")]
    [Arguments(
        """
        SELECT count(*)::text FROM bifrost_server.claim_expired_leases_v2('p1', interval '1 minute', 8, NULL, NULL, NULL, NULL, true)
        """,
        "true:moved:7:0")]
    public async Task AnUpdateByTupleIdFindsTheRunThatMovedDuringTheLockWait(string write, string facts)
    {
        await using var db = await KernelDatabase.CreateAsync();
        bool claims = write.Contains("claim_expired", StringComparison.Ordinal);
        await db.ExecuteAsync("SELECT kt.start('x', 100, interval '1 hour')");
        if (claims)
        {
            await db.ExecuteAsync("""
                UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 minute' WHERE scope = 'x';
                UPDATE bifrost_allocation.generation SET generation = 2 WHERE tenant = 't' AND scope = 'wf:flow@1:x';
                """);
        }

        string result = await db.WriteBehindLockAsync(
            "UPDATE bifrost_server.workflow_run SET operation_key = 'moved', attempt = 7 WHERE scope = 'x'", write, null);

        await Assert.That(result).IsEqualTo(claims ? "0" : "1");
        await Assert.That(await db.TextAsync("""
            SELECT (lease_id IS NULL AND lease_expires_at IS NULL) || ':' || operation_key || ':' || attempt || ':'
                   || (SELECT count(*) FROM bifrost_server.workflow_slot)
            FROM bifrost_server.workflow_run WHERE scope = 'x'
            """)).IsEqualTo(facts);
    }

    private static IEnumerable<string> UnpinnedLookups(string source) =>
        source.Split(';').SelectMany(static statement => RunAlias().Matches(statement)
            .Select(alias => alias.Groups[1].Value)
            .Where(alias => Regex.IsMatch(statement, $@"\b{alias}\.scope\s*=", RegexOptions.CultureInvariant)));

    [GeneratedRegex(@"bifrost_server\.workflow_run\s+(?:AS\s+)?(\w+)", RegexOptions.CultureInvariant)]
    private static partial Regex RunAlias();

    private static async Task<(string Result, long WorkflowIndexScans, long TableScans, long KeyScans, long Blocks)> CallAsync(
        NpgsqlConnection session, RunLookup lookup)
    {
        await using var transaction = await session.BeginTransactionAsync();
        await using (var setup = new NpgsqlCommand(lookup.Setup, session, transaction))
        {
            await setup.ExecuteNonQueryAsync();
        }

        long[] before = await RunReadsAsync(session, transaction);
        await using var call = new NpgsqlCommand(lookup.Call, session, transaction);
        string result = await call.ExecuteScalarAsync() as string ?? string.Empty;
        long[] after = await RunReadsAsync(session, transaction);
        await transaction.RollbackAsync();
        return (result, after[0] - before[0], after[1] - before[1], after[2] - before[2], after[3] - before[3]);
    }

    private static async Task<long[]> RunReadsAsync(NpgsqlConnection session, NpgsqlTransaction transaction)
    {
        await using var command = new NpgsqlCommand(RunReads, session, transaction);
        await using var reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return [reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3)];
    }

    /// <summary>One call of a kernel function that looks up a run, with the statements that prepare its run.</summary>
    /// <param name="Function">The function that holds the lookup.</param>
    /// <param name="Setup">The statements that run before the count starts.</param>
    /// <param name="Call">The query that calls the function and returns text.</param>
    /// <param name="Result">The text that the query returns.</param>
    private sealed record RunLookup(string Function, string Setup, string Call, string Result);
}
