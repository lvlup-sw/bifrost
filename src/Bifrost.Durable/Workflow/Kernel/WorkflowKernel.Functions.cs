// -----------------------------------------------------------------------
// <copyright file="WorkflowKernel.Functions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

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
    /// Serialize carrier transitions with effect authorization. Lock runs in lane order before their
    /// intents. The next statement then reads a fresh snapshot including any permits that committed
    /// while we waited. Hold the locks until the transition commits. Both commands have the same
    /// prefix (ordinal, tenant, workflow, version, scope, generation, revision, work id). The last
    /// parameter carries the invocation ids used by the permit check.
    /// </summary>
    private protected static async Task<NpgsqlTransaction> LockCarriersAsync(NpgsqlCommand lane)
    {
        var connection = lane.Connection!;
        var tx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted);
        try
        {
            await using var cmd = new NpgsqlCommand(
                """
                WITH locked AS MATERIALIZED (
                    SELECT q.tenant, q.work_id, q.invocation_id
                    FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                        AS q(tenant, name, version, scope, work_id, invocation_id)
                    JOIN bifrost_server.workflow_run AS wr ON wr.tenant = q.tenant
                        AND wr.workflow_name = q.name AND wr.workflow_version = q.version AND wr.scope = q.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    FOR NO KEY UPDATE OF wr
                )
                SELECT 1 FROM locked AS l
                JOIN bifrost_allocation.intent AS i ON i.tenant = l.tenant AND i.invocation_id = l.invocation_id
                    AND i.work_id = l.work_id
                ORDER BY i.tenant COLLATE "C", i.invocation_id
                FOR NO KEY UPDATE OF i
                """, connection, tx);
            foreach (int index in new[] { 1, 2, 3, 4, 7, lane.Parameters.Count - 1 })
            {
                cmd.Parameters.AddWithValue(lane.Parameters[index].Value!);
            }

            await cmd.ExecuteNonQueryAsync();
            lane.Transaction = tx;
            return tx;
        }
        catch (Exception)
        {
            await tx.DisposeAsync();
            throw;
        }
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
    /// and <c>materialize_carrier_v1</c> atomically locks <c>workflow_run</c>, inserts <c>intent</c>, and clears
    /// <c>wr.lease_id = NULL</c>. Any permit race causes the kernel update to fail its <c>wr.lease_id = inp.prev_lease_id</c>
    /// fence and fall back to the carrier statement on only the unapplied rows, where <see cref="CheckedLeases"/>
    /// quarantines the run into <c>ReviewRequired</c> (<c>I-4</c>).
    /// </remarks>
    private static string CheckedLeases(string invocations) => $"""
        ARRAY(
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM bifrost_effects.review_case AS r
                WHERE r.tenant = q.tenant AND r.invocation_id = q.invocation_id AND r.work_id = q.work_id
                  AND r.kind = 1 AND (r.observation IS NULL OR r.observation = 1)
            ) THEN NULL ELSE q.lease_id END
            FROM unnest($2::text[], $8::uuid[], $9::uuid[], {invocations}::uuid[])
                WITH ORDINALITY AS q(tenant, work_id, lease_id, invocation_id, ord)
            ORDER BY q.ord)
        """;

    /// <summary>One step-lane flush of carrier leases: every hand-off of the batch.</summary>
    internal static readonly string HandOffCallSql =
        "SELECT o_ord, o_rotated_at FROM bifrost_server.hand_off_v1($1, $2, $3, $4, $5, $6, $7, $8, " + CheckedLeases("$18") + ", $10, $11, $12, $13, $14, $15, $16, $17)";

    /// <summary>One step-lane flush of kernel leases: every hand-off of the batch.</summary>
    internal const string HandOffLeaseCallSql =
        "SELECT o_ord, o_rotated_at FROM bifrost_server.hand_off_lease_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)";

    /// <summary>The finishes of carrier leases in a slot-lane flush.</summary>
    internal static readonly string FinishCarriersCallSql =
        "SELECT o_ord FROM bifrost_server.finish_carriers_v1($1, $2, $3, $4, $5, $6, $7, $8, " + CheckedLeases("$14") + ", $10, $11, $12, $13)";

    /// <summary>One slot-lane flush: the finishes of kernel leases first, then the starts, so a start sees the slots the finishes freed.</summary>
    internal const string AdvanceLeasesCallSql =
        "SELECT o_kind, o_ord, o_started_at, o_admitted_at FROM bifrost_server.advance_leases_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, " +
        "$13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, " +
        "$33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43, $44)";

    /// <summary>Gives back the pool places of kernel leases whose runs left the lanes; the answer is the number of places.</summary>
    internal const string ReleaseSlotCallSql =
        "SELECT bifrost_server.release_slot_v1($1, $2, $3, $4)";

    /// <summary>Takes over kernel leases that expired or whose yield time passed, and removes slot rows that no lease uses.</summary>
    internal const string ClaimExpiredLeasesCallSql =
        "SELECT o_tenant, o_workflow_name, o_workflow_version, o_scope, o_work_id, o_invocation_id, o_taken_at, " +
        "o_lease_id, o_lease_expires_at, o_attempt, o_deployment_id, o_graph_digest, o_generation, o_revision, " +
        "o_current_node, o_effect_scope, o_state, o_loops, o_staged, o_run_origin " +
        "FROM bifrost_server.claim_expired_leases_v1($1, $2, $3, $4, $5, $6, $7, $8, $9)";

    /// <summary>Admits the oldest eligible due queued kernel runs on a pool when no pending or fairness work waits ahead of them.</summary>
    internal const string ClaimQueuedLeasesCallSql =
        "SELECT o_tenant, o_workflow_name, o_workflow_version, o_scope, o_work_id, o_invocation_id, o_taken_at, " +
        "o_lease_id, o_lease_expires_at, o_attempt, o_deployment_id, o_graph_digest, o_generation, o_revision, " +
        "o_current_node, o_effect_scope, o_state, o_loops, o_staged, o_run_origin " +
        "FROM bifrost_server.claim_queued_leases_v2($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";

    /// <summary>Parks timed retry backoffs or durable sleep cursors in <c>bifrost_server.workflow_queue</c>, releasing held slots.</summary>
    internal const string ParkTimedWaitCallSql =
        "SELECT o_ord, o_parked_at FROM bifrost_server.park_timed_wait_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)";

    /// <summary>Leases due sleep wake cursors in-place on <c>bifrost_server.workflow_queue</c> for continuation evaluation.</summary>
    internal const string ClaimDueSleepsCallSql =
        "SELECT o_tenant, o_workflow_name, o_workflow_version, o_scope, o_cursor_id, o_deployment_id, o_graph_digest, " +
        "o_generation, o_revision, o_current_node, o_effect_scope, o_state, o_loops, o_staged, o_run_origin " +
        "FROM bifrost_server.claim_due_sleeps_v1($1, $2, $3, $4, $5)";

    /// <summary>Leases due sleep, signal-timeout, and approval-timeout cursors in-place on <c>bifrost_server.workflow_queue</c>.</summary>
    internal const string ClaimDueWaitsCallSql =
        "SELECT o_queue_kind, o_tenant, o_wf_name, o_wf_ver, o_scope, o_invocation_id, o_deployment_id, o_graph_digest, " +
        "o_generation, o_revision, o_current_node, o_effect_scope, o_state_json, o_loops_json, o_staged_json, o_origin_json " +
        "FROM bifrost_server.claim_due_waits_v1($1, $2, $3, $4, $5)";

    /// <summary>Advances a waiting run after a due sleep or external wait into settlement, another wait, or a dispatch step.</summary>
    internal const string AdvanceWaitingRunCallSql =
        "SELECT o_applied, o_admitted, o_taken_at, o_expires_at FROM bifrost_server.advance_waiting_run_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27)";

    internal const short QueueKindStart = 0;

    internal const short QueueKindRetryBackoff = 1;

    internal const short QueueKindSleepWake = 2;

    internal const short QueueKindResumedContinuation = 3;

    internal const short QueueKindSignalTimeout = 4;

    internal const short QueueKindApprovalTimeout = 5;

    /// <summary>The result kind of a finished run in <see cref="AdvanceLeasesCallSql"/>.</summary>
    internal const short SlotResultFinish = 1;

    /// <summary>The result kind of a started run in <see cref="AdvanceLeasesCallSql"/>.</summary>
    internal const short SlotResultStart = 2;

    /// <summary>The result kind of a start rejected because the kernel queue reached its pending limit.</summary>
    internal const short SlotResultQueueFull = 4;
}
