using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000009_CleanupFence")]
internal sealed class CleanupFence : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<bool>(
            name: "cleanup_fenced", schema: "strategos_schedule", table: "portable_handover",
            type: "boolean", nullable: false, defaultValueSql: "false");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 9, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
