using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000007_PortableHandover")]
internal sealed class PortableHandover : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "portable_handover", schema: "strategos_schedule",
            columns: table => new
            {
                source_key = table.Column<string>(type: "text", nullable: false, collation: "C"),
                decision = table.Column<Guid>(type: "uuid", nullable: false),
                request_digest = table.Column<string>(type: "text", nullable: false, collation: "C"),
                service = table.Column<string>(type: "text", nullable: false, collation: "C"),
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                schedule_key = table.Column<string>(type: "text", nullable: false, collation: "C"),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "portable_handover_pkey", columns: x => x.source_key);
                table.UniqueConstraint(name: "portable_handover_decision_key", columns: x => x.decision);
                table.UniqueConstraint(name: "portable_handover_service_tenant_schedule_key_key", columns: x => new { x.service, x.tenant, x.schedule_key });
            });

        migrationBuilder.CreateTable(
            name: "portable_manual_receipt", schema: "strategos_schedule",
            columns: table => new
            {
                service = table.Column<string>(type: "text", nullable: false, collation: "C"),
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                schedule_key = table.Column<string>(type: "text", nullable: false, collation: "C"),
                request_id = table.Column<string>(type: "text", nullable: false, collation: "C"),
                original_id = table.Column<string>(type: "text", nullable: false, collation: "C"),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "portable_manual_receipt_pkey", columns: x => new { x.service, x.tenant, x.schedule_key, x.request_id });
                table.ForeignKey(
                    name: "portable_manual_receipt_service_tenant_schedule_key_fkey",
                    columns: x => new { x.service, x.tenant, x.schedule_key },
                    principalSchema: "strategos_schedule", principalTable: "portable_handover",
                    principalColumns: ["service", "tenant", "schedule_key"]);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 7, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
