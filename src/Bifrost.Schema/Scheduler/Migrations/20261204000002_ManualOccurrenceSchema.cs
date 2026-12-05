using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000002_ManualOccurrenceSchema")]
internal sealed class ManualOccurrenceSchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropCheckConstraint(name: "occurrence_disposition_check", table: "occurrence", schema: "strategos_schedule");

        migrationBuilder.DropUniqueConstraint(name: "occurrence_service_tenant_schedule_key_generation_nominal_a_key", table: "occurrence", schema: "strategos_schedule");

        migrationBuilder.AddColumn<bool>(
            name: "is_manual", schema: "strategos_schedule", table: "occurrence",
            type: "boolean", nullable: false, defaultValueSql: "false");

        migrationBuilder.AddCheckConstraint(name: "occurrence_disposition_check", schema: "strategos_schedule", table: "occurrence", sql: "((disposition >= 0) AND (disposition <= 4))");

        migrationBuilder.CreateIndex(
            name: "occurrences_calendar_identity", schema: "strategos_schedule", table: "occurrence",
            columns: ["service", "tenant", "schedule_key", "generation", "nominal_at"],
            unique: true,
            filter: "(NOT is_manual)");

        migrationBuilder.CreateIndex(
            name: "occurrences_manual_pending", schema: "strategos_schedule", table: "occurrence",
            columns: ["service"],
            filter: "(is_manual AND (disposition = 0))");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 2, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
