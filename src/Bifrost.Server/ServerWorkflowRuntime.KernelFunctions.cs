// -----------------------------------------------------------------------
// <copyright file="ServerWorkflowRuntime.KernelFunctions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

namespace Bifrost.Server;

/// <summary>
/// The calls to the PL/pgSQL functions that let each workflow lane commit a flush as one top-level statement (#533 DR-5).
/// </summary>
/// <remarks>
/// The <c>workflow</c> store creates the functions (<c>Bifrost.Schema</c>, migration <c>WorkflowKernel</c>). A function
/// is one implicit transaction, so a flush needs no <c>BEGIN</c>, <c>COMMIT</c> or planner pin statement: the planner
/// settings are function settings, and PL/pgSQL keeps the plans of its statements for the session. A function whose
/// body must change after a release gets a new name in a new migration, because hosts of two versions can share one
/// database.
/// </remarks>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>One step-lane flush: every hand-off of the batch.</summary>
    internal const string HandOffCallSql =
        "SELECT o_ord, o_rotated_at FROM bifrost_server.hand_off_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)";

    /// <summary>One slot-lane flush: the finishes first, then the starts, so a start sees the slots the finishes freed.</summary>
    internal const string AdvanceSlotsCallSql =
        "SELECT o_kind, o_ord, o_started_at, o_admitted_at FROM bifrost_server.advance_slots_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, " +
        "$14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, " +
        "$38, $39, $40, $41, $42, $43, $44)";

    /// <summary>The result kind of a finished run in <see cref="AdvanceSlotsCallSql"/>.</summary>
    internal const short SlotResultFinish = 1;

    /// <summary>The result kind of a started run in <see cref="AdvanceSlotsCallSql"/>.</summary>
    internal const short SlotResultStart = 2;
}
