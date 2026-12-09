// =============================================================================
// <copyright file="20261204000027_WorkflowPendingDeadlineIndex.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Indexes <c>workflow_pending (dispatch_deadline)</c> so one deadline sweeper replaces per-visit scheduled admission outbox envelopes on batch pools.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000027_WorkflowPendingDeadlineIndex")]
internal sealed class WorkflowPendingDeadlineIndex : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateIndex(
            name: "workflow_pending_deadline",
            schema: "bifrost_allocation",
            table: "workflow_pending",
            column: "dispatch_deadline");

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 27,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
