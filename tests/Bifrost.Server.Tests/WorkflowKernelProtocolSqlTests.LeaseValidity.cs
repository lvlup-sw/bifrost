// =============================================================================
// <copyright file="WorkflowKernelProtocolSqlTests.LeaseValidity.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// Task 3.15: the lock-wait cases of each kernel function that checks a lease (requirement DR-17, invariants U-10 and U-16).
/// </summary>
/// <remarks>
/// <para>
/// Each function runs six cases through <see cref="LockWaitHarness"/>. A holder session locks the row that the function
/// waits for. In the first case the lease is live when the call starts and ends while the call waits. The other cases
/// are a lease that is expired at entry, a lease that is live after the wait, an owner that replaces the lease during
/// the wait, a claim of the wrong generation scope, and a broken copy of the function that reads the clock before its
/// lock. The broken copy replaces each <c>clock_timestamp()</c> of the deciding function with
/// <c>statement_timestamp()</c>, the start of the call, so it decides with a time from before the lock wait. That copy
/// must give the wrong result, so the case can fail a function that reads the clock first.
/// </para>
/// <para>
/// Each case checks the returned code and the stored rows: a refused call writes nothing, and an applied call writes.
/// Each case also counts the sequential scans of the kernel tables in the transaction of the call. The functions pin
/// their plans to indexes, and a held lock must not change that, so the count must be zero.
/// </para>
/// <para>
/// The operator functions <c>migrate_run_v1</c> and <c>abandon_run_v1</c> act only on a run that no owner holds. For
/// them a live lease refuses the call (Busy), and a lease that ended during the wait lets the call apply.
/// </para>
/// </remarks>
public sealed partial class WorkflowKernelProtocolSqlTests
{
    private const string LeaseEndsInTheWait = "lease ends in the wait";
    private const string ExpiredAtEntry = "expired at entry";
    private const string LiveLease = "live lease";
    private const string ReplacedOwner = "replaced owner";
    private const string WrongScope = "wrong scope";
    private const string ClockReadBeforeTheLock = "clock read before the lock";

    // Each case waits for this interval in database time. Only the harness deadlines scale with host load.
    private const string ProbeLease = "3 seconds";

    private const string RunHolder = """
        SELECT 1 FROM bifrost_allocation.generation WHERE tenant = 't' AND scope = 'wf:flow@1:x' FOR NO KEY UPDATE;
        SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE;
        """;

    private const string RunExpiry = "SELECT lease_expires_at FROM bifrost_server.workflow_run WHERE scope = 'x'";

    private const string RunReplacement = """
        UPDATE bifrost_server.workflow_run SET lease_id = kt.u(999), lease_expires_at = '2099-01-01T00:00:00Z' WHERE scope = 'x'
        """;

    private const string CarrierHolder = """
        SELECT 1 FROM bifrost_allocation.generation WHERE tenant = 't' AND scope = 'wf:flow@1:x' FOR NO KEY UPDATE;
        SELECT 1 FROM bifrost_allocation.intent WHERE work_id = kt.u(102) FOR NO KEY UPDATE;
        """;

    private const string CarrierExpiry = "SELECT lease_expires_at FROM bifrost_allocation.intent WHERE work_id = kt.u(102)";

    private const string CarrierReplacement = """
        UPDATE bifrost_allocation.intent SET lease_id = kt.u(999), lease_expires_at = '2099-01-01T00:00:00Z' WHERE work_id = kt.u(102)
        """;

    /// <summary>
    /// Locks the generation row, the run row and the intent row of a carried run, in the lock order of the kernel, so the
    /// holder can move the scope of the run while the call waits.
    /// </summary>
    private const string CarrierScopeHolder = """
        SELECT 1 FROM bifrost_allocation.generation WHERE tenant = 't' AND scope = 'wf:flow@1:x' FOR NO KEY UPDATE;
        SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE;
        SELECT 1 FROM bifrost_allocation.intent WHERE work_id = kt.u(102) FOR NO KEY UPDATE;
        """;

    /// <summary>
    /// Moves the scope of a carried run to generation 2, as a fence of the run does: the generation row and the run row
    /// change together.
    /// </summary>
    private const string CarrierScopeMove = """
        UPDATE bifrost_allocation.generation SET generation = 2 WHERE tenant = 't' AND scope = 'wf:flow@1:x';
        UPDATE bifrost_server.workflow_run SET generation = 2 WHERE scope = 'x';
        """;

    private const string StartRun = "SELECT kt.start('x', 100, interval '{lease}')";

    /// <summary>
    /// The allocator intent of a successor in the FIFO pool <c>p2</c> when that pool needs a carrier (DR-8): the
    /// descriptor that <c>CarrierIntent</c> sends as one element of <c>p_carrier</c>.
    /// </summary>
    private const string CarrierTargetIntent =
        "'{\"s\":\"wf:flow@1:x\",\"o\":\"next-op\",\"f\":\"0000000000000000000000000000000000000000000000000000000000000000\"," +
        "\"p\":\"{}\",\"d\":3600000000,\"r\":0,\"k\":\"\",\"t\":-10002,\"c\":false,\"n\":false," +
        "\"cp\":10,\"ct\":10,\"fp\":0,\"fc\":0,\"vp\":\"fifo:1\",\"rv\":0,\"rs\":0,\"re\":false,\"rn\":0}'";

    /// <summary>
    /// The allocator intent of a successor in the FIFO pool <c>p2</c> in the form that the resting and composing transitions
    /// take (task 4.1): the descriptor of <see cref="CarrierTargetIntent"/> with the workflow and tenant capacities of the
    /// pool. <c>{scope}</c> is the generation scope of the run that the intent carries.
    /// </summary>
    private const string CarrierSuccessorIntent =
        "'{\"s\":\"{scope}\",\"o\":\"next-op\",\"f\":\"0000000000000000000000000000000000000000000000000000000000000000\"," +
        "\"p\":\"{}\",\"d\":3600000000,\"r\":0,\"k\":\"\",\"t\":-10002,\"c\":false,\"n\":false," +
        "\"cp\":10,\"ct\":10,\"fp\":0,\"fc\":0,\"vp\":\"fifo:1\",\"rv\":0,\"rs\":0,\"re\":false,\"rn\":0,\"wc\":10,\"tc\":10}'";

    private const string StartCarrier = """
        SELECT kt.start('x', 100, interval '{lease}');
        SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103));
        """;

    private const string StartReview = """
        SELECT kt.start('x', 100);
        SELECT bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
            ARRAY[9::smallint], ARRAY[kt.u(105)], ARRAY['first'], ARRAY['{"s":1}'], ARRAY['{}'], ARRAY[''], ARRAY[''],
            ARRAY[NULL::interval], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid],
            p_wait => true,
            p_side_ord => ARRAY[0], p_side_kind => ARRAY[5::smallint], p_side_uuid1 => ARRAY[NULL::uuid],
            p_side_uuid2 => ARRAY[NULL::uuid], p_side_uuid3 => ARRAY[NULL::uuid], p_side_int => ARRAY[0],
            p_side_big => ARRAY[NULL::bigint], p_side_text1 => ARRAY['fault'], p_side_text2 => ARRAY['first'],
            p_side_text3 => ARRAY['result'], p_side_text4 => ARRAY[NULL::text], p_side_text5 => ARRAY[NULL::text]);
        SELECT bifrost_server.publish_program_v1('t', encode(sha256('fixed'::bytea), 'hex'), 'fixed'::bytea, 4::smallint, 1, 'amy',
            NULL, NULL, NULL, interval '1 hour');
        UPDATE bifrost_server.workflow_run SET lease_id = kt.u(103), lease_expires_at = clock_timestamp() + interval '{lease}'
        WHERE scope = 'x' AND status = 'ReviewRequired';
        """;

    /// <summary>
    /// The stored facts that a lease write can change: every run, checkpoint, slot, queue row, intent, outcome,
    /// approval, timer, generation, pool count and operator event of the private database.
    /// </summary>
    private const string LeaseFacts = """
        SELECT concat_ws(' | ',
            COALESCE((SELECT string_agg(status || '/' || generation || '/' || revision || '/' || COALESCE(current_node, '') || '/'
                       || COALESCE(active_work_id::text, '') || '/' || COALESCE(lease_id::text, '') || '/'
                       || COALESCE(lease_expires_at::text, ''), ',' ORDER BY scope) FROM bifrost_server.workflow_run), '-'),
            (SELECT count(*) FROM bifrost_server.workflow_checkpoint)::text,
            COALESCE((SELECT string_agg(pool || '/' || work_id, ',' ORDER BY work_id) FROM bifrost_server.workflow_slot), '-'),
            COALESCE((SELECT string_agg(pool || '/' || queue_kind || '/' || COALESCE(not_before::text, ''), ',' ORDER BY scope)
                      FROM bifrost_server.workflow_queue), '-'),
            COALESCE((SELECT string_agg(COALESCE(lease_id::text, '') || '/' || COALESCE(lease_expires_at::text, '') || '/'
                       || COALESCE(outcome_kind::text, 'open') || '/' || revision, ',' ORDER BY work_id) FROM bifrost_allocation.intent), '-'),
            (SELECT count(*) FROM bifrost_allocation.outcome)::text,
            COALESCE((SELECT string_agg(status || '/' || COALESCE(decision_id::text, ''), ',' ORDER BY approval_id)
                      FROM bifrost_server.workflow_approval), '-'),
            (SELECT count(*) FROM bifrost_server.workflow_timer)::text,
            COALESCE((SELECT string_agg(scope || '=' || generation, ',' ORDER BY scope) FROM bifrost_allocation.generation), '-'),
            COALESCE((SELECT string_agg(pool || '=' || active_count, ',' ORDER BY pool) FROM bifrost_allocation.pool), '-'),
            (SELECT count(*) FROM bifrost_server.workflow_operator_event)::text)
        """;

    private const string KernelSequentialScans = """
        SELECT schemaname || '.' || relname, seq_scan FROM pg_stat_xact_all_tables
        WHERE schemaname IN ('bifrost_server', 'bifrost_allocation', 'bifrost_effects') AND seq_scan > 0
        """;

    private static readonly string[] LeaseVariants =
        [LeaseEndsInTheWait, ExpiredAtEntry, LiveLease, ReplacedOwner, WrongScope, ClockReadBeforeTheLock];

    private static readonly LeaseWrite[] LeaseWrites =
    [
        new()
        {
            Name = "kernel wait registration",
            Deciding = "kernel_leave_step_v1",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                    ARRAY[2::smallint], ARRAY[kt.u(105)], ARRAY['nap'], ARRAY['{}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                    ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], p_wait => true)
                """,
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "11",
        },
        new()
        {
            Name = "kernel wait input",
            Deciding = "apply_wait_inputs_v1",
            Setup = """
                SELECT kt.start('x', 100, interval '5 minutes');
                SELECT kt.approval('x', 100, 1, interval '{lease}');
                """,
            Holder = RunHolder,
            Expiry = "SELECT timeout_at FROM bifrost_server.workflow_approval WHERE approval_id = kt.u(105)",
            Replacement = """
                UPDATE bifrost_server.workflow_approval SET status = 'Approved', decision_id = kt.u(998), actor = 'bob',
                    decided_at = '2099-01-01T00:00:00Z'
                WHERE approval_id = kt.u(105)
                """,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                    ARRAY[{gen}]::bigint[], ARRAY[2], ARRAY[1::smallint], ARRAY[kt.u(105)], ARRAY[kt.u(500)::text], ARRAY['Approved'],
                    p_actor => ARRAY['amy'], p_next_status => ARRAY['Completed'], p_state => ARRAY['{"s":3}'], p_wait => true)
                """,
            Refused = "0:13",
            Applied = "0:1",
            Replaced = "0:3",
            Wrong = "0:11",
        },
        new()
        {
            Name = "kernel finish",
            Deciding = "advance_leases_v2",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_kind, ',' ORDER BY o_ord), '')
                FROM bifrost_server.advance_leases_v2(
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                    ARRAY[kt.u(103)], ARRAY['Completed'], ARRAY['{"s":"done"}'], ARRAY['{}'],
                    '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                    'p1', 10, 10, 8, 8, interval '1 minute', 0, false, '', NULL, 'fifo:1', true, true)
                """,
            Refused = string.Empty,
            Applied = "0:1",
            Replaced = string.Empty,
            Wrong = string.Empty,
        },
        new()
        {
            Name = "kernel carrier finish",
            Deciding = "finish_carriers_v2",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT count(*)::text FROM bifrost_server.finish_carriers_v2(
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                    ARRAY[kt.u(103)], ARRAY[''], ARRAY['Completed'], ARRAY['{}'], ARRAY['{}'])
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "0",
            Applied = "1",
            Replaced = "0",
            Wrong = "0",
        },
        new()
        {
            Name = "kernel hand-off",
            Deciding = "hand_off_lease_v2",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.hand_off_lease_v2(
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                    ARRAY[kt.u(103)], ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'], ARRAY['{}'], ARRAY[kt.u(104)],
                    interval '1 minute', false, true)
                """,
            Refused = "0:6",
            Applied = "0:1",
            Replaced = "0:6",
            Wrong = "0:6",
        },
        new()
        {
            Name = "kernel carrier hand-off",
            Deciding = "hand_off_v2",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT count(*)::text FROM bifrost_server.hand_off_v2(
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                    ARRAY[kt.u(103)], ARRAY['second'], ARRAY['{}'], ARRAY['{}'], ARRAY['eff'], ARRAY['{}'], ARRAY[kt.u(104)],
                    ARRAY['2099-01-01T00:00:00Z'::timestamptz], interval '1 minute')
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "0",
            Applied = "1",
            Replaced = "0",
            Wrong = "0",
        },
        new()
        {
            Name = "kernel cross-pool hand-off",
            Deciding = "hand_off_cross_pool_v1",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.hand_off_cross_pool_v1(
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                    ARRAY[kt.u(103)], ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'], ARRAY[''], ARRAY['p1'], ARRAY['p2'],
                    ARRAY[true], ARRAY[kt.u(112)], ARRAY[kt.u(113)], ARRAY[kt.u(111)], ARRAY[10], ARRAY[10], ARRAY[8], ARRAY[8],
                    interval '1 minute', true, true)
                """,
            Refused = "0:6",
            Applied = "0:1",
            Replaced = "0:6",
            Wrong = "0:11",
        },
        new()
        {
            Name = "kernel cross-pool carrier hand-off",
            Deciding = "hand_off_cross_pool_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.hand_off_cross_pool_v1(
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                    ARRAY[kt.u(103)], ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'], ARRAY[''], ARRAY['p1'], ARRAY['p2'],
                    ARRAY[true], ARRAY[kt.u(112)], ARRAY[kt.u(113)], ARRAY[kt.u(111)], ARRAY[10], ARRAY[10], ARRAY[8], ARRAY[8],
                    interval '1 minute', true, true, p_source_carrier => ARRAY[true])
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "0:6",
            Applied = "0:1",
            Replaced = "0:6",
            Wrong = "0:11",
        },
        new()
        {
            Name = "kernel cross-pool hand-off to a carrier pool",
            Deciding = "hand_off_cross_pool_v1",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.hand_off_cross_pool_v1(
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                    ARRAY[kt.u(103)], ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'], ARRAY[''], ARRAY['p1'], ARRAY['p2'],
                    ARRAY[false], ARRAY[kt.u(112)], ARRAY[kt.u(113)], ARRAY[kt.u(111)], ARRAY[10], ARRAY[10], ARRAY[8], ARRAY[8],
                    interval '1 minute', true, true, p_carrier => ARRAY[CarrierIntent]::jsonb[])
                """.Replace("CarrierIntent", CarrierTargetIntent, StringComparison.Ordinal),
            Refused = "0:6",
            Applied = "0:1",
            Replaced = "0:6",
            Wrong = "0:11",
        },
        new()
        {
            Name = "kernel carrier retry rotation",
            Deciding = "rotate_carrier_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.rotate_carrier_v1('t', 'flow', 1, 'x', {gen}, 1, kt.u(102), kt.u(103), kt.u(104),
                    interval '1 minute')
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "6",
        },
        new()
        {
            Name = "kernel carrier park",
            Deciding = "park_carrier_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.park_carrier_v1('t', 'flow', 1, 'x', {gen}, 1, kt.u(102), kt.u(103), interval '1 hour')
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "6",
        },
        new()
        {
            Name = "kernel carrier yield",
            Deciding = "yield_carrier_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.yield_carrier_v1('t', 'flow', 1, 'x', {gen}, 1, kt.u(102), kt.u(103), interval '1 hour')
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "6",
        },
        new()
        {
            Name = "kernel carrier release",
            Deciding = "release_carriers_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT bifrost_server.release_carriers_v1(ARRAY['t'], ARRAY[kt.u(102)], ARRAY[{gen}]::bigint[], ARRAY[kt.u(103)])::text
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "0",
            Applied = "1",
            Replaced = "0",
            Wrong = "0",
        },
        new()
        {
            Name = "kernel carrier drain expiry",
            Deciding = "release_carriers_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT bifrost_server.release_carriers_v1(ARRAY['t', 't'], ARRAY[kt.u(198), kt.u(102)], ARRAY[{gen}, {gen}]::bigint[],
                    ARRAY[kt.u(199), kt.u(103)])::text
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "0",
            Applied = "1",
            Replaced = "0",
            Wrong = "0",
        },
        new()
        {
            Name = "kernel carrier wait registration",
            Deciding = "kernel_leave_step_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                    ARRAY[2::smallint], ARRAY[kt.u(105)], ARRAY['nap'], ARRAY['{}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'],
                    ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], p_wait => true)
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "11",
        },
        new()
        {
            Name = "kernel carrier children start",
            Deciding = "kernel_leave_step_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[{gen}]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                    ARRAY[7::smallint], ARRAY[kt.u(120)], ARRAY['call'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[NULL::text], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid],
                    NULL::integer[], NULL::uuid[],
                    ARRAY[0], ARRAY[kt.u(120)], ARRAY[0], ARRAY[NULL::text], ARRAY['child'], ARRAY[1], ARRAY['x/child'], ARRAY[kt.u(130)],
                    ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{}'], ARRAY[''], ARRAY[''],
                    ARRAY[kt.u(131)], ARRAY['p2'], ARRAY[''], ARRAY['{}'], ARRAY[CarrierIntent]::jsonb[], p_wait => true)
                """.Replace("CarrierIntent", CarrierSuccessorIntent.Replace("{scope}", "wf:child@1:x/child", StringComparison.Ordinal), StringComparison.Ordinal),
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "11",
        },
        new()
        {
            Name = "kernel carrier transition commit",
            Deciding = "commit_transition_v1",
            Setup = StartCarrier,
            Holder = CarrierHolder,
            Expiry = CarrierExpiry,
            Replacement = CarrierReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.commit_transition_v1('', 't', 'flow', 1, 'x', {gen}, 1, kt.u(102), kt.u(103),
                    false, 0::smallint, NULL, 'Completed', '', '', '{"s":2}', '{}', '', '', NULL, NULL,
                    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, p_source_carrier => true)
                """,
            WrongScopeHolder = CarrierScopeHolder,
            WrongScopeRelease = CarrierScopeMove,
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "11",
        },
        new()
        {
            Name = "kernel transition commit to a carrier pool",
            Deciding = "commit_transition_v1",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.commit_transition_v1('', 't', 'flow', 1, 'x', {gen}, 1, kt.u(102), kt.u(103),
                    false, 0::smallint, NULL, 'Running', 'second', 'eff', '{"s":2}', '{}', '', 'p2', kt.u(111), NULL,
                    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, p_carrier => CarrierIntent::jsonb)
                """.Replace("CarrierIntent", CarrierSuccessorIntent.Replace("{scope}", "wf:flow@1:x", StringComparison.Ordinal), StringComparison.Ordinal),
            Refused = "6",
            Applied = "1",
            Replaced = "6",
            Wrong = "11",
        },
        new()
        {
            Name = "kernel wait input to a carrier pool",
            Deciding = "apply_wait_inputs_v1",
            Setup = """
                SELECT kt.start('x', 100, interval '5 minutes');
                SELECT kt.approval('x', 100, 1, interval '{lease}');
                """,
            Holder = RunHolder,
            Expiry = "SELECT timeout_at FROM bifrost_server.workflow_approval WHERE approval_id = kt.u(105)",
            Replacement = """
                UPDATE bifrost_server.workflow_approval SET status = 'Approved', decision_id = kt.u(998), actor = 'bob',
                    decided_at = '2099-01-01T00:00:00Z'
                WHERE approval_id = kt.u(105)
                """,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                    ARRAY[{gen}]::bigint[], ARRAY[2], ARRAY[1::smallint], ARRAY[kt.u(105)], ARRAY[kt.u(500)::text], ARRAY['Approved'],
                    p_actor => ARRAY['amy'], p_next_status => ARRAY['Running'], p_next_node => ARRAY['second'],
                    p_next_effect_scope => ARRAY['eff'], p_state => ARRAY['{"s":3}'], p_next_invocation => ARRAY[kt.u(111)],
                    p_next_pool => ARRAY['p2'], p_wait => true, p_next_carrier => ARRAY[CarrierIntent]::jsonb[])
                """.Replace("CarrierIntent", CarrierSuccessorIntent.Replace("{scope}", "wf:flow@1:x", StringComparison.Ordinal), StringComparison.Ordinal),
            Refused = "0:13",
            Applied = "0:1",
            Replaced = "0:3",
            Wrong = "0:11",
        },
        new()
        {
            Name = "kernel lease renewal",
            Deciding = "renew_leases_v1",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.renew_leases_v1(ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                    interval '2 hours', true, true)
                """,
            WrongScopeRelease = "UPDATE bifrost_allocation.generation SET generation = 2 WHERE tenant = 't' AND scope = 'wf:flow@1:x'",
            Refused = "1:6",
            Applied = "1:1",
            Replaced = "1:6",
            Wrong = "1:6",
        },
        new()
        {
            Name = "kernel migrate",
            Deciding = "kernel_lock_for_operator_v1",
            Setup = StartReview,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = """
                SELECT o_code::text FROM bifrost_server.migrate_run_v1('', 't', 'flow', 1, 'x', {gen}, 2, encode(sha256('fixed'::bytea), 'hex'),
                    'dep-2', 4::smallint, 'fixed-node', '{"s":"adapted"}', '{}', 'adapter-digest', 'ops', 'a fixed program', 'p1', kt.u(150))
                """,
            LiveLeaseRefuses = true,
            Refused = "7",
            Applied = "1",
            Replaced = "7",
            Wrong = "11",
        },
        new()
        {
            Name = "kernel abandon",
            Deciding = "kernel_lock_for_operator_v1",
            Setup = StartReview,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = "SELECT o_code::text FROM bifrost_server.abandon_run_v1('', 't', 'flow', 1, 'x', {gen}, 2, 'ops', 'no fix')",
            LiveLeaseRefuses = true,
            Refused = "7",
            Applied = "1",
            Replaced = "7",
            Wrong = "11",
        },
        new()
        {
            Name = "kernel carrier materialize",
            Deciding = "materialize_carrier_v2",
            Setup = StartRun,
            Holder = RunHolder,
            Expiry = RunExpiry,
            Replacement = RunReplacement,
            Write = "SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), {gen}, kt.u(102), kt.u(103))::text",
            Refused = "false",
            Applied = "true",
            Replaced = "false",
            Wrong = "false",
        },
    ];

    /// <summary>Gets the name of each lease case, which is also its line in <c>scripts/ci/lock-wait-cases.tsv</c>.</summary>
    /// <returns>The case names.</returns>
    public static IEnumerable<string> LeaseCaseNames() =>
        LeaseWrites.SelectMany(write => LeaseVariants.Select(variant => write.Name + ", " + variant));

    /// <summary>
    /// Runs one lease case of one kernel function. The variant sets when the lease ends, what the holder changes before
    /// it releases, and which result and which stored change the case requires.
    /// </summary>
    /// <param name="caseName">The case: the name of the function, a comma, and the variant.</param>
    [Test]
    [MethodDataSource(nameof(LeaseCaseNames))]
    public async Task KernelLeaseWriteDecidesAfterItsLock(string caseName)
    {
        int split = caseName.LastIndexOf(", ", StringComparison.Ordinal);
        LeaseWrite spec = LeaseWrites.Single(write => write.Name == caseName[..split]);
        string variant = caseName[(split + 2)..];
        bool liveLease = variant is LiveLease or ReplacedOwner or WrongScope;

        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(spec.Setup.Replace("{lease}", liveLease ? "1 hour" : ProbeLease, StringComparison.Ordinal));
        if (variant == ClockReadBeforeTheLock)
        {
            await ReadClockAtEntryAsync(db, spec.Deciding);
        }

        string? beforeRelease = variant switch
        {
            ReplacedOwner => spec.Replacement,
            WrongScope => spec.WrongScopeRelease,
            _ => null,
        };
        string before = await db.TextAsync(LeaseFacts);
        string expectedUnchanged = beforeRelease is null ? before : await FactsAfterAsync(db, beforeRelease);
        string write = spec.Write.Replace("{gen}", variant == WrongScope && spec.WrongScopeRelease is null ? "2" : "1", StringComparison.Ordinal);

        var result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = caseName,
            ConnectionString = db.Source.ConnectionString,
            HolderSql = variant == WrongScope ? spec.WrongScopeHolder ?? spec.Holder : spec.Holder,
            LeaseExpirySql = liveLease ? $"SELECT clock_timestamp() + interval '{ProbeLease}'" : spec.Expiry,
            BlockedStatement = "bifrost_server.",
            HolderSqlBeforeRelease = beforeRelease,
            StartAfterExpiry = variant == ExpiredAtEntry,
            Write = token => CallCountingScansAsync(db, write, token),
        });

        string[] parts = result.RequireOutcome().Split('|');
        (string expected, bool writes) = Expect(spec, variant);
        await Assert.That(parts[0]).IsEqualTo(expected).Because(caseName);
        await Assert.That(parts[1]).IsEqualTo("0").Because($"{caseName}: the plan under contention is index-pinned and scans no kernel table");
        string after = await db.TextAsync(LeaseFacts);
        if (writes)
        {
            await Assert.That(after).IsNotEqualTo(before).Because($"{caseName}: an applied call writes");
        }
        else
        {
            await Assert.That(after).IsEqualTo(expectedUnchanged).Because($"{caseName}: a refused call writes nothing");
        }
    }

    /// <summary>
    /// The admission of a carried successor of a transition that rests or composes (task 4.1, DR-8): the pool that needs a
    /// carrier refuses an intent at its pending ceiling, as the allocator refuses a reservation, and the transition writes
    /// nothing. <c>commit_transition_v1</c> returns 17. <c>apply_wait_inputs_v1</c> and <c>start_children_v1</c> raise
    /// <c>BFK05</c>, so the input, the run and the parent stay as they were. The pool <c>p2</c> holds one pending row of
    /// another run before the call.
    /// </summary>
    /// <remarks>
    /// Control: the same call with a ceiling of ten has room and applies, so the ceiling, and nothing else, refuses the
    /// carried successor.
    /// </remarks>
    /// <param name="form">The transition: <c>commit</c>, <c>wait input</c> or <c>children</c>.</param>
    /// <param name="room">True for the control with room in the pool.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("commit", false)]
    [Arguments("commit", true)]
    [Arguments("wait input", false)]
    [Arguments("wait input", true)]
    [Arguments("children", false)]
    [Arguments("children", true)]
    public async Task ACarriedSuccessorThatItsPoolRefusesWritesNothing(string form, bool room)
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(form == "wait input"
            ? "SELECT kt.start('x', 100, interval '5 minutes'); SELECT kt.approval('x', 100, 1, interval '1 hour');"
            : "SELECT kt.start('x', 100, interval '1 hour')");
        await db.ExecuteAsync(
            "INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('t', 'wf:flow@1:other', 1); " +
            "SELECT bifrost_server.kernel_carrier_write_v1('t', 'wf:flow@1:other', 1, 'p2', kt.u(300), " +
            CarrierSuccessorIntent.Replace("{scope}", "wf:flow@1:other", StringComparison.Ordinal).Replace("next-op", "other-op", StringComparison.Ordinal) +
            "::jsonb, clock_timestamp())");
        string ceiling = room ? "\"cp\":10" : "\"cp\":1";
        string Intent(string scope) =>
            CarrierSuccessorIntent.Replace("{scope}", scope, StringComparison.Ordinal).Replace("\"cp\":10", ceiling, StringComparison.Ordinal);
        string call = form switch
        {
            "commit" => $$"""
                SELECT o_code::text FROM bifrost_server.commit_transition_v1('', 't', 'flow', 1, 'x', 1, 1, kt.u(102), kt.u(103),
                    false, 0::smallint, NULL, 'Running', 'second', 'eff', '{"s":2}', '{}', '', 'p2', kt.u(111), NULL,
                    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, p_carrier => {{Intent("wf:flow@1:x")}}::jsonb)
                """,
            "wait input" => $$"""
                SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
                FROM bifrost_server.apply_wait_inputs_v1('', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'],
                    ARRAY[1]::bigint[], ARRAY[2], ARRAY[1::smallint], ARRAY[kt.u(105)], ARRAY[kt.u(500)::text], ARRAY['Approved'],
                    p_actor => ARRAY['amy'], p_next_status => ARRAY['Running'], p_next_node => ARRAY['second'],
                    p_next_effect_scope => ARRAY['eff'], p_state => ARRAY['{"s":3}'], p_next_invocation => ARRAY[kt.u(111)],
                    p_next_pool => ARRAY['p2'], p_wait => true, p_next_carrier => ARRAY[{{Intent("wf:flow@1:x")}}]::jsonb[])
                """,
            _ => $$"""
                SELECT o_code::text FROM bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['x'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                    ARRAY[7::smallint], ARRAY[kt.u(120)], ARRAY['call'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[NULL::text], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid],
                    NULL::integer[], NULL::uuid[],
                    ARRAY[0], ARRAY[kt.u(120)], ARRAY[0], ARRAY[NULL::text], ARRAY['child'], ARRAY[1], ARRAY['x/child'], ARRAY[kt.u(130)],
                    ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{}'], ARRAY[''], ARRAY[''],
                    ARRAY[kt.u(131)], ARRAY['p2'], ARRAY[''], ARRAY['{}'], ARRAY[{{Intent("wf:child@1:x/child")}}]::jsonb[], p_wait => true)
                """,
        };
        string before = await db.TextAsync(LeaseFacts);
        string result;
        try
        {
            result = await db.TextAsync(call);
        }
        catch (PostgresException exception)
        {
            result = exception.SqlState;
        }

        string after = await db.TextAsync(LeaseFacts);
        if (room)
        {
            await Assert.That(result).IsEqualTo(form == "wait input" ? "0:1" : "1").Because($"{form}: the pool has room for the carried successor");
            await Assert.That(await db.TextAsync("SELECT count(*)::text FROM bifrost_allocation.workflow_pending WHERE pool = 'p2'")).IsEqualTo("2");
            return;
        }

        await Assert.That(result).IsEqualTo(form == "commit" ? "17" : "BFK05").Because($"{form}: the pool is at its pending ceiling");
        await Assert.That(after).IsEqualTo(before).Because($"{form}: a refused carried successor writes nothing");
    }

    /// <summary>
    /// The open observation of task 3.15: can a fence move only the generation row while <c>finish_carriers_v2</c> or
    /// <c>hand_off_v2</c> waits for the run row? These two functions read the generation row in the statement that waits,
    /// so they do not see a generation that only moved on its own row. The decision is that no fence of the product moves
    /// only that row. The public allocator fence (<c>PostgresAllocator.AdvanceGenerationAsync</c>) retires each open
    /// intent of the older generations in the same transaction. The operator verbs also supersede the intents and raise
    /// the generation of the run row, <c>migrate_run_v1</c> and <c>abandon_run_v1</c> change the run row too, and the work
    /// stop of the embedded host changes the revision and the status of the run row in the same transaction. The carrier
    /// functions take the run row and the intent row with a lock and check the generation, revision and status of the run
    /// and the open lease of the intent on the newest rows after the wait, so each such fence refuses the write.
    /// </summary>
    /// <remarks>
    /// Each case blocks the write behind a holder of the run row (seen through <c>pg_blocking_pids</c>), commits the fence
    /// in a third session, and then releases. The control fence moves only the generation row, which no product path
    /// does: the write then applies, so the case is sensitive to the move that the decision rules out.
    /// </remarks>
    /// <param name="name">The carrier write.</param>
    /// <param name="generationOnly">True for the control fence that moves only the generation row.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("kernel carrier finish", false)]
    [Arguments("kernel carrier finish", true)]
    [Arguments("kernel carrier hand-off", false)]
    [Arguments("kernel carrier hand-off", true)]
    public async Task AFenceDuringTheRunLockWaitRefusesTheCarrierWrite(string name, bool generationOnly)
    {
        LeaseWrite spec = LeaseWrites.Single(write => write.Name == name);
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync(spec.Setup.Replace("{lease}", "1 hour", StringComparison.Ordinal));
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(db.Source, timeout.Token);
        var holder = holderScope.Connection;
        await using var held = await holder.BeginTransactionAsync(timeout.Token);
        await using (var hold = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE", holder, held))
        {
            await hold.ExecuteNonQueryAsync(timeout.Token);
        }

        await using var writerScope = await WorkflowConnectionScope.OpenAsync(db.Source, timeout.Token);
        var writer = writerScope.Connection;
        await using var command = new NpgsqlCommand(spec.Write.Replace("{gen}", "1", StringComparison.Ordinal), writer);
        Task<object?> pending = command.ExecuteScalarAsync(timeout.Token);
        await db.WaitUntilBlockedAsync(holder, writer, pending, timeout.Token);

        await using (var fencerScope = await WorkflowConnectionScope.OpenAsync(db.Source, timeout.Token))
        await using (var fence = await fencerScope.Connection.BeginTransactionAsync(timeout.Token))
        {
            var fencer = fencerScope.Connection;
            if (generationOnly)
            {
                await using var raise = new NpgsqlCommand(
                    "UPDATE bifrost_allocation.generation SET generation = 2 WHERE tenant = 't' AND scope = 'wf:flow@1:x'", fencer, fence);
                await raise.ExecuteNonQueryAsync(timeout.Token);
            }
            else
            {
                var advanced = await new Bifrost.Durable.Allocation.PostgresAllocator().AdvanceGenerationAsync(fence, "t", "wf:flow@1:x", 2, timeout.Token);
                await Assert.That(advanced.Active).IsTrue();
            }

            await FencedCommit.CommitOnceAsync(fence, timeout.Token);
        }

        await held.RollbackAsync(timeout.Token);
        string result = await pending as string ?? string.Empty;
        string intent = await db.TextAsync("SELECT COALESCE(outcome_kind::text, 'open') FROM bifrost_allocation.intent WHERE work_id = kt.u(102)");
        if (generationOnly)
        {
            await Assert.That(result).IsEqualTo(spec.Applied).Because("a move of the generation row alone is not seen by the statement that waited");
            await Assert.That(intent).IsNotEqualTo("5");
            return;
        }

        await Assert.That(result).IsEqualTo(spec.Refused).Because("the allocator fence retired the intent, and the lock reads the newest intent row");
        await Assert.That(intent).IsEqualTo("5");
    }

    /// <summary>
    /// The room check of a lane start and of a queued claim reads <c>bifrost_allocation.workflow_pending</c> only through
    /// its partial indexes. Each index covers one class of dispatch stripe (-2, -1 and from 0), so the check asks once for
    /// each class. The broken copy asks once with no stripe condition, which no partial index serves, and it must scan
    /// the table. The case fails when the copy has nothing to break, because then it proves nothing. A function with no
    /// call here is checked for the stripe arms only: the cross-pool hand-off runs under contention in
    /// <see cref="KernelLeaseWriteDecidesAfterItsLock"/>, and the other two need a queued or waiting run.
    /// </summary>
    /// <param name="function">The function that checks the room of the pool.</param>
    /// <param name="call">The call of the function.</param>
    [Test]
    [Arguments("advance_leases_v2", "SELECT kt.start('s{n}', {n})")]
    [Arguments("claim_queued_leases_v2", "")]
    [Arguments("hand_off_cross_pool_v1", "")]
    [Arguments("kernel_advance_waiting_v1", "")]
    public async Task PoolRoomCheckReadsThePendingTableThroughItsIndexes(string function, string call)
    {
        await using var db = await KernelDatabase.CreateAsync();
        string definition = await db.TextAsync(
            "SELECT pg_get_functiondef(p.oid) FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace WHERE n.nspname = 'bifrost_server' AND p.proname = $1",
            function);
        const string Arm = " AND wp.dispatch_stripe = -2)";
        await Assert.That(definition.Contains(Arm, StringComparison.Ordinal)).IsTrue().Because($"{function} asks each stripe class");
        if (call.Length == 0)
        {
            return;
        }

        string correct = await CallCountingScansAsync(db, call.Replace("{n}", "100", StringComparison.Ordinal), CancellationToken.None);
        await Assert.That(correct.Split('|')[1]).IsEqualTo("0").Because($"{function}: the room check is index-pinned");

        int first = definition.IndexOf(Arm, StringComparison.Ordinal);
        await db.ExecuteAsync(string.Concat(definition.AsSpan(0, first), ")", definition.AsSpan(first + Arm.Length)));
        string broken = await CallCountingScansAsync(db, call.Replace("{n}", "200", StringComparison.Ordinal), CancellationToken.None);
        await Assert.That(broken.Split('|')[1]).Contains("bifrost_allocation.workflow_pending").Because($"{function}: the broken copy scans the table");
    }

    /// <summary>
    /// A host clock that is ten minutes wrong changes no due time. The caller passes only durations, or an instant that
    /// the database ignores when a duration is given, so each due time is the clock sample of the database plus the
    /// duration: a sleep that a wait registration opens, a timer that a parking opens, and a wait that an applied input
    /// opens. Each instant that a wrong host clock would give is ten minutes away from the stored value.
    /// </summary>
    [Test]
    public async Task HostClockThatIsTenMinutesWrongChangesNoDueTime()
    {
        await using var db = await KernelDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100); SELECT kt.start('b', 200)");

        await Assert.That(await db.TextAsync("""
            SELECT (o_deadline - o_now = interval '1 hour')::text || '/' || o_code
            FROM bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['a'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[2::smallint], ARRAY[kt.u(105)], ARRAY['nap'],
                ARRAY['{}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[interval '1 hour'], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], p_wait => true)
            """)).IsEqualTo("true/1");
        await Assert.That(await db.TextAsync("""
            SELECT ((SELECT due_at FROM bifrost_server.workflow_timer WHERE timer_id = kt.u(105))
                   = (SELECT recorded_at FROM bifrost_server.workflow_checkpoint AS c
                      JOIN bifrost_server.workflow_run AS r ON r.run_id = c.run_id AND r.revision = c.revision WHERE r.scope = 'a')
                     + interval '1 hour')::text
            """)).IsEqualTo("true");

        await Assert.That(await db.TextAsync("""
            WITH skewed AS MATERIALIZED (SELECT clock_timestamp() + interval '10 minutes' + interval '1 hour' AS host_due),
            parked AS MATERIALIZED (
                SELECT p.* FROM skewed CROSS JOIN LATERAL bifrost_server.park_timed_wait_v1(
                    ARRAY[0], ARRAY['p1'], ARRAY[1::smallint], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['b'], ARRAY[1]::bigint[], ARRAY[1],
                    ARRAY[kt.u(202)], ARRAY[kt.u(203)], ARRAY[kt.u(201)], ARRAY[skewed.host_due], ARRAY[''], ARRAY[''], ARRAY['{}'],
                    ARRAY['{}'], ARRAY[''], false, ARRAY[interval '1 hour']) AS p)
            SELECT count(*)::text FROM parked
            """)).IsEqualTo("1");
        await Assert.That(await db.TextAsync("""
            SELECT (q.not_before - r.updated_at = interval '1 hour')::text
            FROM bifrost_server.workflow_queue AS q
            JOIN bifrost_server.workflow_run AS r ON r.scope = q.scope
            WHERE q.scope = 'b'
            """)).IsEqualTo("true");
    }

    /// <summary>
    /// Replaces each clock read of a deciding function with the start time of the call, so the copy decides with a time
    /// from before its lock wait. It fails when the function has no clock read, because then the copy proves nothing.
    /// </summary>
    private static async Task ReadClockAtEntryAsync(KernelDatabase db, string function)
    {
        string definition = await db.TextAsync(
            "SELECT pg_get_functiondef(p.oid) FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace WHERE n.nspname = 'bifrost_server' AND p.proname = $1",
            function);
        if (!definition.Contains("clock_timestamp()", StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"The function {function} reads no clock, so the broken copy proves nothing.");
        }

        await db.ExecuteAsync(definition.Replace("clock_timestamp()", "statement_timestamp()", StringComparison.Ordinal));
    }

    /// <summary>Reads the facts that a change leaves, in a transaction that rolls back, so a case can compare to them.</summary>
    private static async Task<string> FactsAfterAsync(KernelDatabase db, string change)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Source);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync();
        await using (var apply = new NpgsqlCommand(change, connection, transaction))
        {
            await apply.ExecuteNonQueryAsync();
        }

        await using var read = new NpgsqlCommand(LeaseFacts, connection, transaction);
        string facts = (string)(await read.ExecuteScalarAsync())!;
        await transaction.RollbackAsync();
        return facts;
    }

    /// <summary>
    /// Runs the call in its own transaction and returns its result and the number of sequential scans of the kernel
    /// tables that the call made, separated by a bar: <c>0</c>, or each scanned table with its count. The count is the difference of two reads in the same transaction,
    /// because the counters of a session can still hold scans of earlier transactions that were not reported yet.
    /// </summary>
    private static async Task<string> CallCountingScansAsync(KernelDatabase db, string write, CancellationToken token)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Source, token);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(token);
        Dictionary<string, long> first = await ReadScansAsync(connection, transaction, token);
        await using var call = new NpgsqlCommand(write, connection, transaction);
        string result = await call.ExecuteScalarAsync(token) as string ?? string.Empty;
        Dictionary<string, long> second = await ReadScansAsync(connection, transaction, token);
        await FencedCommit.CommitOnceAsync(transaction, token);
        string scanned = string.Join(
            ",",
            second.Where(entry => entry.Value > first.GetValueOrDefault(entry.Key))
                .OrderBy(entry => entry.Key, StringComparer.Ordinal)
                .Select(entry => entry.Key + "=" + (entry.Value - first.GetValueOrDefault(entry.Key)).ToString(CultureInfo.InvariantCulture)));
        return result + "|" + (scanned.Length == 0 ? "0" : scanned);
    }

    /// <summary>Reads the sequential scans of each kernel table that the transaction of the connection has made.</summary>
    private static async Task<Dictionary<string, long>> ReadScansAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken token)
    {
        await using var scans = new NpgsqlCommand(KernelSequentialScans, connection, transaction);
        await using var reader = await scans.ExecuteReaderAsync(token);
        Dictionary<string, long> counts = new(StringComparer.Ordinal);
        while (await reader.ReadAsync(token))
        {
            counts[reader.GetString(0)] = reader.GetInt64(1);
        }

        return counts;
    }

    /// <summary>Returns the result that a variant requires and whether the call must write.</summary>
    private static (string Result, bool Writes) Expect(LeaseWrite spec, string variant) => variant switch
    {
        LeaseEndsInTheWait or ExpiredAtEntry => spec.LiveLeaseRefuses ? (spec.Applied, true) : (spec.Refused, false),
        LiveLease => spec.LiveLeaseRefuses ? (spec.Refused, false) : (spec.Applied, true),
        ReplacedOwner => (spec.Replaced, false),
        WrongScope => (spec.Wrong, false),
        ClockReadBeforeTheLock => spec.LiveLeaseRefuses ? (spec.Refused, false) : (spec.Applied, true),
        _ => throw new ArgumentOutOfRangeException(nameof(variant), variant, "An unknown lease variant."),
    };

    /// <summary>One kernel function that checks a lease, with the calls and the results of its lease cases.</summary>
    private sealed record LeaseWrite
    {
        /// <summary>Gets the first part of each case name.</summary>
        public required string Name { get; init; }

        /// <summary>Gets the function that samples the clock and decides on the lease. The broken copy replaces it.</summary>
        public required string Deciding { get; init; }

        /// <summary>Gets the SQL that makes the run. <c>{lease}</c> is the length of the lease or the deadline.</summary>
        public required string Setup { get; init; }

        /// <summary>Gets the SQL of the holder. It locks the generation row and the row of the lease.</summary>
        public required string Holder { get; init; }

        /// <summary>Gets the SQL of the holder in the wrong-scope case, when it differs from <see cref="Holder"/>.</summary>
        public string? WrongScopeHolder { get; init; }

        /// <summary>Gets the SQL that reads the end of the lease or the deadline.</summary>
        public required string Expiry { get; init; }

        /// <summary>Gets the SQL that the holder runs before it releases in the replaced-owner case.</summary>
        public required string Replacement { get; init; }

        /// <summary>Gets the call. <c>{gen}</c> is the generation of the claim.</summary>
        public required string Write { get; init; }

        /// <summary>
        /// Gets SQL that moves the generation of the scope before the release, for a function whose call names no
        /// generation. When it is null, the wrong-scope case calls with generation 2 instead.
        /// </summary>
        public string? WrongScopeRelease { get; init; }

        /// <summary>Gets a value indicating whether a live lease refuses the call, as for the operator functions.</summary>
        public bool LiveLeaseRefuses { get; init; }

        /// <summary>Gets the result of a call that the lease refuses.</summary>
        public required string Refused { get; init; }

        /// <summary>Gets the result of a call that applies.</summary>
        public required string Applied { get; init; }

        /// <summary>Gets the result when another owner replaced the lease during the wait.</summary>
        public required string Replaced { get; init; }

        /// <summary>Gets the result of a claim of the wrong generation scope.</summary>
        public required string Wrong { get; init; }
    }
}
