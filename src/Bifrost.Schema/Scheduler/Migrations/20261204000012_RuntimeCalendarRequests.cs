using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000012_RuntimeCalendarRequests")]
internal sealed class RuntimeCalendarRequests : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_schedule.calendar_request (
                service text COLLATE "C" NOT NULL, tenant text COLLATE "C" NOT NULL,
                schedule_key text COLLATE "C" NOT NULL, request_id uuid NOT NULL,
                fingerprint text NOT NULL, receipt jsonb NOT NULL,
                PRIMARY KEY(service, tenant, schedule_key, request_id)
            );
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 12, schema: "bifrost_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
