using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000014_CalendarReplica")]
internal sealed class CalendarReplica : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_schedule.occurrence ADD COLUMN observed_at timestamptz, ADD COLUMN scheduler text, ADD COLUMN publisher text;
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 14, schema: "bifrost_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
