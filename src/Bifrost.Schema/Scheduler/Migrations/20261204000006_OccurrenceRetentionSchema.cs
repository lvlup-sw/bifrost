using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000006_OccurrenceRetentionSchema")]
internal sealed class OccurrenceRetentionSchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_schedule.occurrence ADD COLUMN delivered_at timestamptz;
            ALTER TABLE strategos_schedule.occurrence ADD CONSTRAINT occurrence_delivered_at
                CHECK (delivered_at IS NULL OR (disposition = 1 AND work_id IS NOT NULL));
            CREATE INDEX occurrence_hot_delivery_history ON strategos_schedule.occurrence
                (service, tenant, schedule_key, is_manual, delivered_at, id) INCLUDE (deadline)
                WHERE disposition = 1 AND work_id IS NOT NULL AND delivered_at IS NOT NULL AND NOT archived;

            INSERT INTO strategos_schedule.migration(version) VALUES (6);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
