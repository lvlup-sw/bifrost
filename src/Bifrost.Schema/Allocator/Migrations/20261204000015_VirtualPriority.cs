using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000015_VirtualPriority")]
internal sealed class VirtualPriority : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<string>(name: "virtual_policy", schema: "strategos_allocation", table: "pool",
            type: "text", nullable: true);
        migrationBuilder.AddColumn<long>(name: "virtual_time", schema: "strategos_allocation", table: "workflow_pending",
            type: "bigint", nullable: true);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 15, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
