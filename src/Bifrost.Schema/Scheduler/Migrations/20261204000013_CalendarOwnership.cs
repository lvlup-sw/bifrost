using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000013_CalendarOwnership")]
internal sealed class CalendarOwnership : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_schedule.occurrence ADD COLUMN workflow_owner boolean;
            CREATE UNIQUE INDEX occurrence_owner ON bifrost_schedule.occurrence(service,tenant,schedule_key)
                WHERE workflow_owner IS NOT NULL;
            CREATE UNIQUE INDEX occurrence_successor ON bifrost_schedule.occurrence(service,tenant,schedule_key)
                WHERE disposition = 0 AND reason = 'OverlapPending';
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 13, schema: "bifrost_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
