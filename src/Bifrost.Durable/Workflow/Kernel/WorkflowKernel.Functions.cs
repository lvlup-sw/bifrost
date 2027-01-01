// -----------------------------------------------------------------------
// <copyright file="WorkflowKernel.Functions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Bifrost.Concurrency;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The calls to the PL/pgSQL functions that let each workflow lane commit a flush as one top-level statement (#533 DR-5),
/// and to the functions of the kernel-owned lease (#533 DR-10).
/// </summary>
/// <remarks>
/// <para>
/// The <c>workflow</c> store creates the functions (<c>Bifrost.Schema</c>, migration <c>WorkflowKernel</c>). A function
/// is one implicit transaction, so a flush needs no <c>BEGIN</c>, <c>COMMIT</c> or planner pin statement: the planner
/// settings are function settings, and PL/pgSQL keeps the plans of its statements for the session. A function whose
/// body must change after a release gets a new name in a new migration, because hosts of two versions can share one
/// database.
/// </para>
/// <para>
/// A fused run holds its step lease in one of two forms. The kernel lease is on the <c>workflow_run</c> row, and a
/// <c>workflow_slot</c> row holds the pool place; every fused start takes this form. The carrier lease is an
/// <c>intent</c> row; a step that entered through the allocator has this form, and so has a run after an effect
/// permit. The lanes send kernel leases to the <c>lease</c> functions and carrier leases to the other two.
/// </para>
/// </remarks>
internal abstract partial class WorkflowKernel
{
    /// <summary>
    /// The first statement of a carrier call: it takes the runs of the batch in key order with <c>SKIP LOCKED</c>, then
    /// the intent rows of the taken runs, and returns the ordinal of each item whose run exists but was not taken. The
    /// aggregate over the intent locks is the preserved side of the join, so the intent rows are locked in each case.
    /// </summary>
    private const string CarrierLockSql = """
        WITH input AS MATERIALIZED (
            SELECT q.ord, q.tenant, q.name, q.version, q.scope, q.work_id, q.invocation_id
            FROM unnest($1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::uuid[], $7::uuid[])
                AS q(ord, tenant, name, version, scope, work_id, invocation_id)
        ),
        locked AS MATERIALIZED (
            SELECT q.ord, q.tenant, q.work_id, q.invocation_id
            FROM input AS q
            JOIN bifrost_server.workflow_run AS wr ON wr.tenant = q.tenant
                AND wr.workflow_name = q.name AND wr.workflow_version = q.version AND wr.scope = q.scope
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            FOR NO KEY UPDATE OF wr SKIP LOCKED
        ),
        held AS MATERIALIZED (
            SELECT 1
            FROM locked AS l
            JOIN bifrost_allocation.intent AS i ON i.tenant = l.tenant AND i.invocation_id = l.invocation_id
                AND i.work_id = l.work_id
            ORDER BY i.tenant COLLATE "C", i.invocation_id
            FOR NO KEY UPDATE OF i
        )
        SELECT b.ord
        FROM (SELECT count(*) AS n FROM held) AS h
        LEFT JOIN LATERAL (
            SELECT q.ord
            FROM input AS q
            WHERE h.n >= 0
              AND NOT EXISTS (SELECT 1 FROM locked AS l WHERE l.ord = q.ord)
              AND EXISTS (
                  SELECT 1 FROM bifrost_server.workflow_run AS wr
                  WHERE wr.tenant = q.tenant AND wr.workflow_name = q.name AND wr.workflow_version = q.version AND wr.scope = q.scope)
        ) AS b ON true
        """;

    /// <summary>
    /// Serialize carrier transitions with effect authorization. Lock runs in lane order before their
    /// intents. The next statement then reads a fresh snapshot including any permits that committed
    /// while we waited. Hold the locks until the transition commits. Both commands have the same
    /// prefix (ordinal, tenant, workflow, version, scope, generation, revision, work id). The parameter
    /// at <paramref name="invocationsIndex"/> (counted from zero) carries the invocation ids used by the
    /// permit check. The side arrays of a flush, when it has them, follow that parameter.
    /// </summary>
    /// <remarks>
    /// The runs are taken with <c>SKIP LOCKED</c>, so a run that another session holds never delays the other items of
    /// the flush (DR-7 rule 3). The result names each such item: its run exists in the snapshot of the statement and
    /// was not taken. The caller then rolls back, sends the call again without the busy items, and sends each busy item
    /// again alone, so its outcome is not lost.
    /// </remarks>
    /// <returns>The open transaction that holds the locks, and the ordinals of the busy items.</returns>
    private protected static async Task<(NpgsqlTransaction Transaction, List<int> Busy)> LockCarriersAsync(NpgsqlCommand lane, int invocationsIndex, bool skipHeld = true)
    {
        var connection = lane.Connection ?? throw new InvalidOperationException("Lane command has no open connection.");
        await using var setup = ResourceAcquisition.OwnAsync(
            await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted));
        await using var cmd = new NpgsqlCommand(
            skipHeld ? CarrierLockSql : CarrierLockSql.Replace(" SKIP LOCKED", string.Empty, StringComparison.Ordinal),
            connection,
            setup.Value);
        CopyCarrierLockParameters(lane.Parameters, cmd.Parameters, invocationsIndex);
        List<int> busy = await ReadBusyCarrierOrdinalsAsync(cmd);
        lane.Transaction = setup.Value;
        return (setup.Transfer(), busy);
    }

    private static void CopyCarrierLockParameters(
        NpgsqlParameterCollection source,
        NpgsqlParameterCollection destination,
        int invocationsIndex)
    {
        ReadOnlySpan<int> indices = [0, 1, 2, 3, 4, 7, invocationsIndex];
        for (int i = 0; i < indices.Length; i++)
        {
            NpgsqlParameter param = source[indices[i]];
            PgParamBuilder.For(destination).CopyArgument(param);
        }
    }

    private static async Task<List<int>> ReadBusyCarrierOrdinalsAsync(NpgsqlCommand cmd)
    {
        var busy = new List<int>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (PgRowReader.Over(reader).Int32OrNull(0) is { } ord)
            {
                busy.Add(ord);
            }
        }

        return busy;
    }

    /// <summary>
    /// Carrier lane calls (<see cref="HandOffCallSql"/> and <see cref="FinishCarriersCallSql"/>) take tenant, work and
    /// previous lease at positions 2, 8 and 9. Match every carrier invocation against durable permits before applying
    /// its transition. A null previous lease fails the equality fence for that row only. Preserve array order even when
    /// input keys repeat.
    /// </summary>
    /// <remarks>
    /// Kernel-leased calls (<see cref="HandOffLeaseCallSql"/> and <see cref="AdvanceLeasesCallSql"/>) pass <c>$9</c>
    /// directly because <c>bifrost_effects.review_case</c> enforces a foreign key to <c>bifrost_allocation.intent</c>
    /// and <c>materialize_carrier_v2</c> atomically locks <c>workflow_run</c>, inserts <c>intent</c>, and clears
    /// <c>wr.lease_id = NULL</c>. Any permit race causes the kernel update to fail its <c>wr.lease_id = inp.prev_lease_id</c>
    /// fence and fall back to the carrier statement on only the unapplied rows, where <see cref="CheckedLeasesHead"/>
    /// quarantines the run into <c>ReviewRequired</c> (<c>I-4</c>).
    /// </remarks>
    private const string CheckedLeasesHead = """
        ARRAY(
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM bifrost_effects.review_case AS r
                WHERE r.tenant = q.tenant AND r.invocation_id = q.invocation_id AND r.work_id = q.work_id
                  AND r.kind = 1 AND (r.observation IS NULL OR r.observation = 1)
            ) THEN NULL ELSE q.lease_id END
            FROM unnest($2::text[], $8::uuid[], $9::uuid[],
        """ + " ";

    private const string CheckedLeasesTail = """
        ::uuid[])
                WITH ORDINALITY AS q(tenant, work_id, lease_id, invocation_id, ord)
            ORDER BY q.ord)
        """;

    /// <summary>Each lane call appends its twelve side columns in function argument order.</summary>
    private const string SideFrom15 = ", $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26";
    private const string SideFrom18 = ", $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29";
    private const string SideFrom19 = ", $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30";
    private const string SideFrom27 = ", $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38";
    private const string SideFrom44 = ", $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54, $55";

    /// <summary>The zero-based position of the invocation ids in <see cref="HandOffCallSql"/>.</summary>
    internal const int HandOffInvocationsIndex = 17;

    /// <summary>The zero-based position of the invocation ids in <see cref="FinishCarriersCallSql"/>.</summary>
    internal const int FinishCarriersInvocationsIndex = 13;

    private const string HandOffCallHead =
        "SELECT o_ord, o_rotated_at FROM bifrost_server.hand_off_v2($1, $2, $3, $4, $5, $6, $7, $8, ";

    private const string HandOffCallTail = ", $10, $11, $12, $13, $14, $15, $16, $17";

    /// <summary>One step-lane flush of carrier leases: every hand-off of the batch.</summary>
    internal const string HandOffCallSql = HandOffCallHead + CheckedLeasesHead + "$18" + CheckedLeasesTail + HandOffCallTail + ")";

    /// <summary><see cref="HandOffCallSql"/> for a flush that has side records: the twelve side arrays are $19 to $30.</summary>
    internal const string HandOffWithSideRecordsCallSql =
        HandOffCallHead + CheckedLeasesHead + "$18" + CheckedLeasesTail + HandOffCallTail + SideFrom19 + ")";

    private const string HandOffLeaseCallHead =
        "SELECT o_ord, o_code, o_rotated_at FROM bifrost_server.hand_off_lease_v2($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, false";

    /// <summary>One step-lane flush of kernel leases: every hand-off of the batch.</summary>
    /// <remarks>
    /// The call does not wait for a locked run (<c>p_wait</c> is false). Each item has one row with its result code:
    /// <see cref="ResultApplied"/>, <see cref="ResultStale"/> or <see cref="ResultBusy"/>. The statement is the one of
    /// the first version; only its lock clause skips a locked run.
    /// </remarks>
    internal const string HandOffLeaseCallSql = HandOffLeaseCallHead + ")";

    /// <summary><see cref="HandOffLeaseCallSql"/> for a flush that has side records: the twelve side arrays are $18 to $29.</summary>
    internal const string HandOffLeaseWithSideRecordsCallSql = HandOffLeaseCallHead + SideFrom18 + ")";

    /// <summary>Scalar compact fast path for pure-kernel same-pool step handoffs returning one row when all items apply.</summary>
    internal const string HandOffLeaseCompactCallSql =
        "SELECT o_all_applied, o_rotated_at FROM bifrost_server.hand_off_lease_compact_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)";

    private const string FinishCarriersCallHead =
        "SELECT o_ord FROM bifrost_server.finish_carriers_v2($1, $2, $3, $4, $5, $6, $7, $8, ";

    private const string FinishCarriersCallTail = ", $10, $11, $12, $13";

    /// <summary>The finishes of carrier leases in a slot-lane flush.</summary>
    internal const string FinishCarriersCallSql =
        FinishCarriersCallHead + CheckedLeasesHead + "$14" + CheckedLeasesTail + FinishCarriersCallTail + ")";

    /// <summary><see cref="FinishCarriersCallSql"/> for a flush that has side records: the twelve side arrays are $15 to $26.</summary>
    internal const string FinishCarriersWithSideRecordsCallSql =
        FinishCarriersCallHead + CheckedLeasesHead + "$14" + CheckedLeasesTail + FinishCarriersCallTail + SideFrom15 + ")";

    private const string AdvanceLeasesCallHead =
        "SELECT o_kind, o_ord, o_started_at, o_admitted_at FROM bifrost_server.advance_leases_v2(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, " +
        "$13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, " +
        "$32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43, false";

    /// <summary>One slot-lane flush: the finishes of kernel leases first, then the starts, so a start sees the slots the finishes freed.</summary>
    /// <remarks>
    /// The call has 43 parameters and does not wait for a locked run (<c>p_wait</c> is false): a finish whose run
    /// another session holds comes back with the kind <see cref="SlotResultFinishBusy"/>.
    /// </remarks>
    internal const string AdvanceLeasesCallSql = AdvanceLeasesCallHead + ")";

    /// <summary>
    /// <see cref="AdvanceLeasesCallSql"/> for a flush that has side records: no format array, then the twelve side arrays
    /// as $44 to $55. The function writes the records in the commit of the finishes, before it locks the pool row.
    /// </summary>
    internal const string AdvanceLeasesWithSideRecordsCallSql = AdvanceLeasesCallHead + ", NULL" + SideFrom44 + ")";

    private const string HandOffCrossPoolCallHead =
        "SELECT o_ord, o_code, o_admitted, o_committed_at, o_lease_expires_at, o_carried FROM bifrost_server.hand_off_cross_pool_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, false";

    /// <summary>One cross-pool flush: every step of the batch whose successor runs in another pool, in one exchange.</summary>
    /// <remarks>
    /// Parameters 1 to 24 are the item arrays of <c>hand_off_cross_pool_v1</c>, 25 is the lease duration and 26 asks for
    /// the generation check. The call does not wait for a locked run. Each item has one row with its result code.
    /// </remarks>
    internal const string HandOffCrossPoolCallSql = HandOffCrossPoolCallHead + ")";

    /// <summary><see cref="HandOffCrossPoolCallSql"/> for a flush that has side records: the twelve side arrays are $27 to $38.</summary>
    internal const string HandOffCrossPoolWithSideRecordsCallSql = HandOffCrossPoolCallHead + SideFrom27 + ")";

    /// <summary>
    /// Makes the cross-pool call of a flush that has a carrier source or a carrier target (DR-8). The two carrier arrays
    /// go by name after the other arguments, at the next two positions: <c>p_source_carrier</c> and <c>p_carrier</c>. A
    /// flush with neither sends <see cref="HandOffCrossPoolCallSql"/> unchanged.
    /// </summary>
    /// <param name="sideRecords">True when the flush has side records ($27 to $38).</param>
    /// <returns>The statement.</returns>
    internal static string HandOffCrossPoolCarrierCallSql(bool sideRecords)
    {
        int next = sideRecords ? 27 + KernelSideArrays.ArrayCount : 27;
        return HandOffCrossPoolCallHead + (sideRecords ? SideFrom27 : string.Empty) +
            ", p_source_carrier => $" + next.ToString(System.Globalization.CultureInfo.InvariantCulture) +
            ", p_carrier => $" + (next + 1).ToString(System.Globalization.CultureInfo.InvariantCulture) + ")";
    }

    /// <summary>Gives back the pool places of kernel leases whose runs left the lanes; the answer is the number of places.</summary>
    internal const string ReleaseSlotCallSql =
        "SELECT bifrost_server.release_slot_v2($1, $2, $3, $4)";

    /// <summary>Takes over kernel leases that expired or whose yield time passed, and removes slot rows that no lease uses.</summary>
    internal const string ClaimExpiredLeasesCallSql =
        "SELECT o_tenant, o_workflow_name, o_workflow_version, o_scope, o_work_id, o_invocation_id, o_taken_at, " +
        "o_lease_id, o_lease_expires_at, o_attempt, o_deployment_id, o_graph_digest, o_generation, o_revision, " +
        "o_current_node, o_effect_scope, o_state, o_loops, o_staged, o_run_origin " +
        "FROM bifrost_server.claim_expired_leases_v2($1, $2, $3, $4, $5, $6, $7, $8, $9)";

    /// <summary>Admits the oldest eligible due queued kernel runs on a pool when no pending or fairness work waits ahead of them.</summary>
    internal const string ClaimQueuedLeasesCallSql =
        "SELECT o_tenant, o_workflow_name, o_workflow_version, o_scope, o_work_id, o_invocation_id, o_taken_at, " +
        "o_lease_id, o_lease_expires_at, o_attempt, o_deployment_id, o_graph_digest, o_generation, o_revision, " +
        "o_current_node, o_effect_scope, o_state, o_loops, o_staged, o_run_origin " +
        "FROM bifrost_server.claim_queued_leases_v2($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";

    /// <summary>
    /// Parks timed retry backoffs in <c>bifrost_server.workflow_queue</c> and releases the held slots. The twentieth
    /// argument <c>p_delays</c> holds one duration for each row, and the function adds it to its own clock sample.
    /// </summary>
    internal const string ParkTimedWaitCallSql =
        "SELECT o_ord, o_parked_at FROM bifrost_server.park_timed_wait_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)";

    /// <summary>Leases due sleep, signal-timeout, and approval-timeout cursors in-place on <c>bifrost_server.workflow_queue</c>.</summary>
    internal const string ClaimDueWaitsCallSql =
        "SELECT o_queue_kind, o_tenant, o_wf_name, o_wf_ver, o_scope, o_invocation_id, o_deployment_id, o_graph_digest, " +
        "o_generation, o_revision, o_current_node, o_effect_scope, o_state_json, o_loops_json, o_staged_json, o_origin_json " +
        "FROM bifrost_server.claim_due_waits_v1($1, $2, $3, $4, $5)";

    /// <summary>Leases up to 256 due wait cursors and returns the remaining exact pool wake horizon in one SQL round-trip.</summary>
    internal const string ClaimDueWaitsWithHorizonCallSql =
        "SELECT o_is_horizon, o_queue_kind, o_tenant, o_wf_name, o_wf_ver, o_scope, o_invocation_id, o_deployment_id, " +
        "o_graph_digest, o_generation, o_revision, o_current_node, o_effect_scope, o_state_json, o_loops_json, " +
        "o_staged_json, o_origin_json, o_next_due_at, o_earliest_lease_expires_at " +
        "FROM bifrost_server.claim_due_waits_v2($1, $2, $3, $4, $5, $6, $7)";

    /// <summary>Fuses late signal delivery with immediate post-wait step-lease claim in one SQL transaction.</summary>
    internal const string DeliverSignalAndClaimCallSql =
        "SELECT o_code, o_revision, o_now, o_lease_expires_at, o_admitted " +
        "FROM bifrost_server.deliver_signal_and_claim_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, " +
        "$16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28)";

    /// <summary>Fuses approval decision recording with immediate post-wait step-lease claim in one SQL transaction.</summary>
    internal const string RecordApprovalAndClaimCallSql =
        "SELECT o_code, o_revision, o_now, o_lease_expires_at, o_admitted " +
        "FROM bifrost_server.record_approval_and_claim_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, " +
        "$16, $17, $18, $19, $20, $21, $22, $23, $24, $25)";

    /// <summary>Completes a parallel arm and atomically transfers its slot to the parent join when the final arm settles on the same pool.</summary>
    internal const string FinishParallelArmAndFoldJoinCallSql =
        "SELECT o_arm_applied, o_join_folded, o_parent_run_id, o_parent_tenant, o_parent_wf_name, o_parent_wf_ver, " +
        "o_parent_scope, o_parent_generation, o_parent_revision, o_parent_node, o_parent_state, o_parent_loops, " +
        "o_parent_lease_expires_at, o_arm_outcomes_json " +
        "FROM bifrost_server.finish_parallel_arm_and_fold_join_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)";

    /// <summary>Lock-free append-only caller-transaction run admission taking zero shared pool-row locks (PG010).</summary>
    internal const string EnqueueCallerTxRunCallSql =
        "SELECT o_admitted, o_run_id, o_started_at " +
        "FROM bifrost_server.enqueue_caller_tx_run_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, " +
        "$21, $22, $23, $24, $25, $26, $27, $28)";

    /// <summary>
    /// Reads the snapshots of up to 128 runs, the programs the host does not hold, and the settled children, arms and
    /// ledger entries of those runs, in one exchange and one statement. The arguments are the four key arrays (tenant,
    /// workflow name, version, scope), the digests that the host holds, and the byte limit of the result. The read takes
    /// no lock, so a held run does not delay it, and it writes nothing.
    /// </summary>
    /// <remarks>
    /// Rows come by <c>o_kind</c>, ordered by key position: 1 run, 2 program, 3 settled child, 4 settled arm, 5 ledger
    /// entry. A row with <c>o_truncated</c> true came without its large columns; read that run again.
    /// </remarks>
    internal const string ReadSnapshotsCallSql =
        "SELECT o_kind, o_ord, o_index, o_run_id, o_generation, o_revision, o_status, o_node, o_effect_scope, o_origin, " +
        "o_deployment_id, o_graph_digest, o_format, o_state, o_loops, o_staged, o_visit_kind, o_visit_id, o_visit_status, " +
        "o_visit_deadline, o_visit_wake_token, o_visit_name, o_input_id, o_input_name, o_input_payload, o_input_actor, " +
        "o_input_at, o_outcome, o_program, o_now, o_truncated, o_updated_at " +
        "FROM bifrost_server.read_workflow_snapshots_v1($1, $2, $3, $4, $5, $6)";

    /// <summary>The result kind of a run row in <see cref="ReadSnapshotsCallSql"/>.</summary>
    internal const short SnapshotKindRun = 1;

    /// <summary>The result kind of a program row in <see cref="ReadSnapshotsCallSql"/>.</summary>
    internal const short SnapshotKindProgram = 2;

    /// <summary>The result kind of a settled child row in <see cref="ReadSnapshotsCallSql"/>.</summary>
    internal const short SnapshotKindChild = 3;

    /// <summary>The result kind of a settled arm row in <see cref="ReadSnapshotsCallSql"/>.</summary>
    internal const short SnapshotKindArm = 4;

    /// <summary>The result kind of a ledger entry row in <see cref="ReadSnapshotsCallSql"/>.</summary>
    internal const short SnapshotKindLedger = 5;

    /// <summary>
    /// Commits a wait, its visit and its timer in one exchange, and releases the pool place. The 39 arguments are those
    /// of <c>register_wait_v1</c> in order: the service schema, the run key, the expected generation and revision, the
    /// expected claim, the wait kind and visit id, the node and the new checkpoint, the pool, the delay or the deadline,
    /// the wake token, the signal name and schema, the grant and the prompt, the generation check, the wait mode, the
    /// twelve side arrays and the recovery epoch.
    /// </summary>
    /// <remarks>The result is one row: the code, the new revision, the clock sample, the deadline and the oldest eligible buffered signal.</remarks>
    internal const string RegisterWaitCallSql =
        "SELECT o_code, o_revision, o_now, o_deadline, o_signal_id, o_signal_delivery_id, o_signal_payload, o_signal_actor, o_signal_at " +
        "FROM bifrost_server.register_wait_v1(" + Arguments40 + ")";

    /// <summary>
    /// Starts the children of a subworkflow node or the arms of a fork in one exchange. The 57 arguments are those of
    /// <c>start_children_v1</c> in order: the service schema, the parent key, the expected generation and revision, the
    /// expected claim, the wait kind and wait id, the node and the new checkpoint, the pool, the join node, the eligible
    /// calls, the eighteen child arrays, the generation check, the wait mode, the twelve side arrays, the recovery epoch,
    /// the loop counters of the children, the consumed call, the member list, the carrier intents of the children and an
    /// optional lapsed carrier invocation of the parent.
    /// </summary>
    /// <remarks>The result is one row: the code, the new revision of the parent, the clock sample and the number of new runs.</remarks>
    internal const string StartChildrenCallSql =
        "SELECT o_code, o_revision, o_now, o_started FROM bifrost_server.start_children_v1(" + Arguments57 + ")";

    internal const string AdmitQueuedCarrierCallSql =
        "SELECT bifrost_server.admit_queued_carrier_v1(" + Arguments12 + ")";

    /// <summary>
    /// Applies approvals, signals, timers and parent wakes to at most 128 waiting runs in one exchange. The 68 arguments
    /// are those of <c>apply_wait_inputs_v1</c> in order: the service schema, the pool, 39 item arrays, the four pool
    /// limits, the lease duration, the ordering policy, the generation check, the wait mode, the held digests, the byte
    /// limit, the twelve side arrays, the recovery epoch and the carrier intents of the dispatch successors.
    /// </summary>
    /// <remarks>The result is one row for each item, with its ordinal and one of the 15 result codes.</remarks>
    internal const string ApplyWaitInputsCallSql =
        "SELECT o_ord, o_code, o_generation, o_revision, o_now, o_admitted, o_lease_expires_at, o_status, o_node, o_effect_scope, " +
        "o_state, o_loops, o_staged, o_origin, o_deployment_id, o_graph_digest, o_format, o_visit_id, o_visit_deadline, " +
        "o_visit_wake_token, o_input_id, o_input_name, o_input_payload, o_input_actor, o_input_at, o_program, o_visit_opened_at " +
        "FROM bifrost_server.apply_wait_inputs_v1(" + Arguments68 + ")";

    internal const short QueueKindStart = 0;

    internal const short QueueKindRetryBackoff = 1;

    internal const short QueueKindSleepWake = 2;

    internal const short QueueKindResumedContinuation = 3;

    internal const short QueueKindSignalTimeout = 4;

    internal const short QueueKindApprovalTimeout = 5;

    /// <summary>The queue kind of a run-ready row: an input waits for the run, and the row is due at once.</summary>
    internal const short QueueKindRunReady = 6;

    /// <summary>The wait kind of a sleep in <see cref="RegisterWaitCallSql"/> and <see cref="ApplyWaitInputsCallSql"/>.</summary>
    internal const short WaitKindSleep = 2;

    /// <summary>The wait kind of a signal wait.</summary>
    internal const short WaitKindSignal = 4;

    /// <summary>The wait kind of an approval.</summary>
    internal const short WaitKindApproval = 5;

    /// <summary>The wait kind of a run that continues to wait for its children.</summary>
    internal const short WaitKindChildren = 7;

    /// <summary>The wait kind of a run that goes to review. Only <see cref="RegisterWaitCallSql"/> takes it.</summary>
    internal const short WaitKindReview = 9;

    /// <summary>The input kind of an approval decision in <see cref="ApplyWaitInputsCallSql"/>.</summary>
    internal const short WaitInputKindApproval = 1;

    /// <summary>The input kind of a signal.</summary>
    internal const short WaitInputKindSignal = 2;

    /// <summary>The input kind of a timer: a sleep that is due, or the timeout of a signal wait or of an approval.</summary>
    internal const short WaitInputKindTimer = 3;

    /// <summary>The input kind of a parent wake: a settled child or a ready join.</summary>
    internal const short WaitInputKindParentWake = 4;

    /// <summary>The input kind that discards a buffered signal with a receipt.</summary>
    internal const short WaitInputKindDiscardSignal = 5;

    /// <summary>Fixed-arity calls use positional parameters throughout, including the recovery fence.</summary>
    private const string Arguments12 = "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12";
    private const string Arguments14 = Arguments12 + ", $13, $14";
    private const string Arguments21 = Arguments14 + ", $15, $16, $17, $18, $19, $20, $21";
    private const string Arguments40 = Arguments21 + ", $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40";
    private const string Arguments52 = Arguments40 + ", $41, $42, $43, $44, $45, $46, $47, $48, $49, $50, $51, $52";
    private const string Arguments57 = Arguments52 + ", $53, $54, $55, $56, $57";
    private const string Arguments68 = Arguments57 + ", $58, $59, $60, $61, $62, $63, $64, $65, $66, $67, $68";

    /// <summary>The result kind of a finished run in <see cref="AdvanceLeasesCallSql"/>.</summary>
    internal const short SlotResultFinish = 1;

    /// <summary>The result kind of a started run in <see cref="AdvanceLeasesCallSql"/>.</summary>
    internal const short SlotResultStart = 2;

    /// <summary>The result kind of a start rejected because the kernel queue reached its pending limit.</summary>
    internal const short SlotResultQueueFull = 4;

    /// <summary>
    /// The result kind of a finish in <see cref="AdvanceLeasesCallSql"/> whose run another session holds. Nothing is
    /// written for it. The lane sends the same finish again, alone.
    /// </summary>
    internal const short SlotResultFinishBusy = 7;

    /// <summary>The result code of an item that the function committed.</summary>
    internal const short ResultApplied = (short)WaitInputCode.Applied;

    /// <summary>The result code of an item whose claim is not the current one. Nothing is written for it.</summary>
    internal const short ResultStale = (short)WaitInputCode.Stale;

    /// <summary>
    /// The result code of an item whose run another session holds. Nothing is written for it, and the caller sends the
    /// same item again with no new read and no new decision.
    /// </summary>
    internal const short ResultBusy = (short)WaitInputCode.Busy;

    /// <summary>
    /// The code of <c>hand_off_cross_pool_v1</c> for a carrier intent whose target pool row is absent or configured with
    /// other limits, ordering or fairness than the intent. Nothing is written.
    /// </summary>
    internal const short ResultCarrierPoolMismatch = 16;

    /// <summary>
    /// The code of <c>hand_off_cross_pool_v1</c> for a carrier intent whose pool, tenant or fairness key has its pending
    /// ceiling. Nothing is written.
    /// </summary>
    internal const short ResultCarrierPendingOverloaded = 17;
}
