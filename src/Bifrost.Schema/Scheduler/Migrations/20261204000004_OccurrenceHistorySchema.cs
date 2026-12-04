using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000004_OccurrenceHistorySchema")]
internal sealed class OccurrenceHistorySchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateIndex(
            name: "occurrence_history", schema: "strategos_schedule", table: "occurrence",
            columns: ["service", "tenant", "schedule_key", "nominal_at", "id"]);

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 4, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
