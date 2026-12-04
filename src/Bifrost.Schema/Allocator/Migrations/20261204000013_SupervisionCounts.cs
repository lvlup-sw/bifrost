using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000013_SupervisionCounts")]
internal sealed class SupervisionCounts : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<bool>(
            name: "supervisor_waiting", schema: "strategos_allocation", table: "intent",
            type: "boolean", nullable: true);

        migrationBuilder.AddColumn<DateTime>(
            name: "supervisor_retry_at", schema: "strategos_allocation", table: "intent",
            type: "timestamp with time zone", nullable: true);

        migrationBuilder.AddCheckConstraint(name: "intent_check4", schema: "strategos_allocation", table: "intent", sql: "((supervisor_retry_at IS NULL) OR (supervisor_waiting IS FALSE))");

        migrationBuilder.Sql("""
            -- A released lease with a durable external recheck proves a wait. Other older rows stay unknown.
            UPDATE strategos_allocation.intent SET supervisor_waiting = true
            WHERE outcome_kind IS NULL AND external_recheck_at IS NOT NULL;
            """);

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 13, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
