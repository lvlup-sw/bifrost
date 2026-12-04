using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000011_WorkPoolSearch")]
internal sealed class WorkPoolSearch : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateIndex(
            name: "intent_retained_pool_search", schema: "strategos_allocation", table: "intent",
            columns: ["tenant", "pool", "admitted_at", "work_id"],
            filter: "((work_id IS NOT NULL) AND (pruned_at IS NULL))",
            descending: [false, false, true, true]);

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 11, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
