using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000010_OccurrenceReason")]
internal sealed class OccurrenceReason : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<string>(name: "reason", schema: "strategos_schedule", table: "occurrence",
            type: "text", nullable: true);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 10, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
