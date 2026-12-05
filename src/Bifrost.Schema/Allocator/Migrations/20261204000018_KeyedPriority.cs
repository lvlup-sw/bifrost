using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000018_KeyedPriority")]
internal sealed class KeyedPriority : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<long>(
            name: "key_turn", schema: "strategos_allocation", table: "workflow_pending",
            type: "bigint", nullable: true);
        migrationBuilder.DropCheckConstraint(name: "pool_check2", schema: "strategos_allocation", table: "pool");
        migrationBuilder.AddCheckConstraint(name: "pool_check2", schema: "strategos_allocation", table: "pool",
            sql: "(((relaxed_version = 0) AND (relaxed_sizing_input = 0) AND (NOT relaxed_explicit) AND (relaxed_stripes = 0)) OR ((relaxed_version = 1) AND (relaxed_sizing_input > 0) AND (workflow_capacity IS NOT NULL) AND ((relaxed_stripes >= 1) AND (relaxed_stripes <= 1024)) AND ((relaxed_stripes & (relaxed_stripes - 1)) = 0)))");
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 18, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
