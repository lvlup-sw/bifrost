// =============================================================================
// <copyright file="20261225000055_DropCoordinatorRecord.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Drops the retired coordinator and legacy import tables and the old operations index projection.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261225000055_DropCoordinatorRecord")]
internal sealed class DropCoordinatorRecord : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            DROP TABLE IF EXISTS bifrost_allocation.coordinator_record CASCADE;
            DROP TABLE IF EXISTS bifrost_allocation.legacy_import;
            DROP FUNCTION IF EXISTS bifrost_allocation.capture_operations_run();
            DROP FUNCTION IF EXISTS bifrost_allocation.project_operations_run(text, uuid, jsonb, boolean);
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 55,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
