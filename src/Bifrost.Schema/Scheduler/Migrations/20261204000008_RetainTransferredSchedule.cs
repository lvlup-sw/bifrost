using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000008_RetainTransferredSchedule")]
internal sealed class RetainTransferredSchedule : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION strategos_schedule.retain_transferred_schedule() RETURNS trigger
            LANGUAGE plpgsql AS $body$
            BEGIN
                RAISE EXCEPTION 'The transferred schedule is read-only' USING ERRCODE = '23514';
            END;
            $body$;

            INSERT INTO strategos_schedule.migration(version) VALUES (8);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
