using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000006_OccurrenceRetentionSchema")]
internal sealed class OccurrenceRetentionSchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<DateTime>(
            name: "delivered_at", schema: "strategos_schedule", table: "occurrence",
            type: "timestamp with time zone", nullable: true);

        migrationBuilder.AddCheckConstraint(name: "occurrence_delivered_at", schema: "strategos_schedule", table: "occurrence", sql: "((delivered_at IS NULL) OR ((disposition = 1) AND (work_id IS NOT NULL)))");

        migrationBuilder.CreateIndex(
            name: "occurrence_hot_delivery_history", schema: "strategos_schedule", table: "occurrence",
            columns: ["service", "tenant", "schedule_key", "is_manual", "delivered_at", "id"],
            filter: "((disposition = 1) AND (work_id IS NOT NULL) AND (delivered_at IS NOT NULL) AND (NOT archived))")
            .Annotation("Npgsql:IndexInclude", new[] { "deadline" });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 6, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
