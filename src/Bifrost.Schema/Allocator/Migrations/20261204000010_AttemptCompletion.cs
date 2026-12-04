using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000010_AttemptCompletion")]
internal sealed class AttemptCompletion : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropCheckConstraint(name: "attempt_event_kind_check", table: "attempt_event", schema: "strategos_allocation");

        migrationBuilder.AddColumn<long>(
            name: "outcome_revision", schema: "strategos_allocation", table: "attempt_event",
            type: "bigint", nullable: true);

        migrationBuilder.AddUniqueConstraint(name: "attempt_event_outcome_once", schema: "strategos_allocation", table: "attempt_event", columns: ["tenant", "work_id", "outcome_revision"]);

        migrationBuilder.AddCheckConstraint(name: "attempt_event_kind_check", schema: "strategos_allocation", table: "attempt_event", sql: "(kind = ANY (ARRAY[1, 2, 3]))");

        migrationBuilder.AddCheckConstraint(name: "attempt_event_completion_check", schema: "strategos_allocation", table: "attempt_event", sql: "((kind = 3) = (outcome_revision IS NOT NULL))");

        migrationBuilder.AddForeignKey(
            name: "attempt_event_outcome", schema: "strategos_allocation", table: "attempt_event",
            columns: ["tenant", "work_id", "outcome_revision"],
            principalSchema: "strategos_allocation", principalTable: "outcome",
            principalColumns: ["tenant", "work_id", "revision"]);

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 10, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
