// =============================================================================
// <copyright file="20270101000057_DropUnwiredAllocatorFunctions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Drops unreachable <c>bifrost_allocation</c> SQL functions (<c>workflow_relaxed_draw</c>,
/// <c>check_operator_owner</c>, and <c>guard_grant</c>) so every active schema routine is reachable
/// from production runtime code or an active trigger (<c>U-23</c>, <c>PG017</c>).
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20270101000057_DropUnwiredAllocatorFunctions")]
internal sealed class DropUnwiredAllocatorFunctions : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            DROP FUNCTION IF EXISTS bifrost_allocation.workflow_relaxed_draw(bigint, integer);
            DROP FUNCTION IF EXISTS bifrost_allocation.check_operator_owner();
            DROP FUNCTION IF EXISTS bifrost_allocation.guard_grant();
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 57,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
