using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000003_ScheduleCapacitySchema")]
internal sealed class ScheduleCapacitySchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropCheckConstraint(name: "occurrence_disposition_check", table: "occurrence", schema: "strategos_schedule");

        migrationBuilder.AddCheckConstraint(name: "occurrence_disposition_check", schema: "strategos_schedule", table: "occurrence", sql: "((disposition >= 0) AND (disposition <= 5))");

        migrationBuilder.CreateTable(
            name: "capacity", schema: "strategos_schedule",
            columns: table => new
            {
                service = table.Column<string>(type: "text", nullable: false, collation: "C"),
                schedules_per_tenant = table.Column<int>(type: "integer", nullable: false),
                schedules_per_service = table.Column<int>(type: "integer", nullable: false),
                pending_per_tenant = table.Column<int>(type: "integer", nullable: false),
                pending_per_service = table.Column<int>(type: "integer", nullable: false),
                manual_slots_per_service = table.Column<int>(type: "integer", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "capacity_schedules_per_tenant_check", sql: "(schedules_per_tenant > 0)");
                table.CheckConstraint(name: "capacity_schedules_per_service_check", sql: "(schedules_per_service > 0)");
                table.CheckConstraint(name: "capacity_pending_per_tenant_check", sql: "(pending_per_tenant > 0)");
                table.CheckConstraint(name: "capacity_pending_per_service_check", sql: "(pending_per_service > 0)");
                table.CheckConstraint(name: "capacity_manual_slots_per_service_check", sql: "(manual_slots_per_service > 0)");
                table.PrimaryKey(name: "capacity_pkey", columns: x => x.service);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 3, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
