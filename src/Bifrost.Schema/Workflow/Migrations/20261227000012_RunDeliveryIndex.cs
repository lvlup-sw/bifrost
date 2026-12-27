// =============================================================================
// <copyright file="20261227000012_RunDeliveryIndex.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Indexes the delivery id in <c>workflow_run.run_origin</c>, so a start in the transaction of the caller finds an
/// earlier run of the same delivery without a scan of the table.
/// </summary>
/// <remarks>
/// <para>
/// The delivery id is a hash of the tenant, the job and the delivery key, so it selects by itself and the index holds
/// no other column. The index is partial: a run without a delivery id adds no entry. No statement changes
/// <c>run_origin</c> of a stored generation, so a hand-off stays a HOT update.
/// </para>
/// <para>
/// The index is not unique. The delivery receipt and the lock of the delivery decide which start wins (U-17). A start with
/// a scope of its own can store a run with the delivery id of a run in another scope before that check, and a unique
/// index would then fail the whole page of starts of the lane, or the upgrade of a store that has such rows.
/// </para>
/// <para>
/// A store migration runs in one transaction, so it cannot build the index concurrently. The build holds a <c>SHARE</c>
/// lock on <c>workflow_run</c>, which stops writes. An upgrade of a store with data needs stopped hosts, so no host waits.
/// </para>
/// </remarks>
[DbContext(typeof(WorkflowContext))]
[Migration("20261227000012_RunDeliveryIndex")]
internal sealed class RunDeliveryIndex : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE INDEX workflow_run_delivery_idx
                ON bifrost_server.workflow_run (((run_origin->>'d') COLLATE "C"))
                WHERE run_origin->>'d' IS NOT NULL;
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
