// =============================================================================
// <copyright file="20270101000025_DropUnwiredWorkflowFunctionsAndFoldJoinSideRecord.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Drops unreachable and superseded <c>bifrost_server</c> SQL functions (<c>renew_leases_v1</c>,
/// <c>lock_children_parents_v1</c>, <c>deliver_signals_and_claim_batch_v1</c>,
/// <c>record_approvals_and_claim_batch_v1</c>, <c>commit_lane_batch_v1</c>, and
/// <c>finish_parallel_arms_and_fold_joins_batch_v1</c>) (<c>U-23</c>, <c>PG017</c>).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20270101000025_DropUnwiredWorkflowFunctionsAndFoldJoinSideRecord")]
internal sealed class DropUnwiredWorkflowFunctionsAndFoldJoinSideRecord : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string DropUnwiredFunctionsSql = """
        DROP FUNCTION IF EXISTS bifrost_server.renew_leases_v1(text[], text[], integer[], text[], uuid[], uuid[], interval, boolean, boolean, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.lock_children_parents_v1(integer[], text[], text[], integer[], text[], uuid[]);
        DROP FUNCTION IF EXISTS bifrost_server.deliver_signals_and_claim_batch_v1(text, text, integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], uuid[], uuid[], uuid[], boolean[], interval, integer, integer, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.record_approvals_and_claim_batch_v1(text, integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], uuid[], uuid[], uuid[], boolean[], interval, integer, integer, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.commit_lane_batch_v1(text, bigint, uuid[], integer[], bytea[], smallint[], text[], jsonb[], text);
        DROP FUNCTION IF EXISTS bifrost_server.finish_parallel_arms_and_fold_joins_batch_v1(text, integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], uuid[], integer[], uuid[], uuid[], interval, text, bigint);
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(DropUnwiredFunctionsSql);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
