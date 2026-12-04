using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000009_WorkSearch")]
internal sealed class WorkSearch : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateIndex(
            name: "intent_retained_scope_search", schema: "strategos_allocation", table: "intent",
            columns: ["tenant", "scope", "generation", "admitted_at", "work_id"],
            filter: "((work_id IS NOT NULL) AND (pruned_at IS NULL))");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 9, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
