using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000007_RelaxedPriority")]
internal sealed class RelaxedPriority : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<int>(
            name: "relaxed_version", schema: "strategos_allocation", table: "pool",
            type: "integer", nullable: false, defaultValueSql: "0");

        migrationBuilder.AddColumn<int>(
            name: "relaxed_sizing_input", schema: "strategos_allocation", table: "pool",
            type: "integer", nullable: false, defaultValueSql: "0");

        migrationBuilder.AddColumn<bool>(
            name: "relaxed_explicit", schema: "strategos_allocation", table: "pool",
            type: "boolean", nullable: false, defaultValueSql: "false");

        migrationBuilder.AddColumn<int>(
            name: "relaxed_stripes", schema: "strategos_allocation", table: "pool",
            type: "integer", nullable: false, defaultValueSql: "0");

        migrationBuilder.AddColumn<long>(
            name: "last_workflow_position", schema: "strategos_allocation", table: "pool",
            type: "bigint", nullable: false, defaultValueSql: "0");

        migrationBuilder.AddCheckConstraint(name: "pool_last_workflow_position_check", schema: "strategos_allocation", table: "pool", sql: "(last_workflow_position >= 0)");

        migrationBuilder.AddCheckConstraint(name: "pool_check2", schema: "strategos_allocation", table: "pool", sql: "(((relaxed_version = 0) AND (relaxed_sizing_input = 0) AND (NOT relaxed_explicit) AND (relaxed_stripes = 0)) OR ((relaxed_version = 1) AND (relaxed_sizing_input > 0) AND (workflow_capacity IS NOT NULL) AND (fairness_pending IS NULL) AND ((relaxed_stripes >= 1) AND (relaxed_stripes <= 1024)) AND ((relaxed_stripes & (relaxed_stripes - 1)) = 0)))");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 7, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
