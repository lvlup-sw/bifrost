// -----------------------------------------------------------------------
// <copyright file="WorkflowKernel.Functions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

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
    /// <summary>One step-lane flush of carrier leases: every hand-off of the batch.</summary>
    internal const string HandOffCallSql =
        "SELECT o_ord, o_rotated_at FROM bifrost_server.hand_off_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)";

    /// <summary>One step-lane flush of kernel leases: every hand-off of the batch.</summary>
    internal const string HandOffLeaseCallSql =
        "SELECT o_ord, o_rotated_at FROM bifrost_server.hand_off_lease_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";

    /// <summary>The finishes of carrier leases in a slot-lane flush.</summary>
    internal const string FinishCarriersCallSql =
        "SELECT o_ord FROM bifrost_server.finish_carriers_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";

    /// <summary>One slot-lane flush: the finishes of kernel leases first, then the starts, so a start sees the slots the finishes freed.</summary>
    internal const string AdvanceLeasesCallSql =
        "SELECT o_kind, o_ord, o_started_at, o_admitted_at FROM bifrost_server.advance_leases_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, " +
        "$13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, " +
        "$33, $34, $35, $36, $37, $38, $39)";

    /// <summary>Gives back the pool places of kernel leases whose runs left the lanes; the answer is the number of places.</summary>
    internal const string ReleaseSlotCallSql =
        "SELECT bifrost_server.release_slot_v1($1, $2, $3, $4)";

    /// <summary>Takes over kernel leases that expired or whose yield time passed, and removes slot rows that no lease uses.</summary>
    internal const string ClaimExpiredLeasesCallSql =
        "SELECT o_tenant, o_workflow_name, o_workflow_version, o_scope, o_work_id, o_invocation_id, o_taken_at, " +
        "o_lease_id, o_lease_expires_at, o_attempt, o_deployment_id, o_graph_digest, o_generation, o_revision, " +
        "o_current_node, o_effect_scope, o_state, o_loops, o_staged " +
        "FROM bifrost_server.claim_expired_leases_v1($1, $2, $3)";

    /// <summary>The result kind of a finished run in <see cref="AdvanceLeasesCallSql"/>.</summary>
    internal const short SlotResultFinish = 1;

    /// <summary>The result kind of a started run in <see cref="AdvanceLeasesCallSql"/>.</summary>
    internal const short SlotResultStart = 2;
}
