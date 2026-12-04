using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000001_Schema")]
internal sealed class Schema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema("strategos_schedule");

        migrationBuilder.CreateTable(
            name: "migration", schema: "strategos_schedule",
            columns: table => new
            {
                version = table.Column<int>(type: "integer", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "migration_pkey", columns: x => x.version);
            });

        migrationBuilder.CreateTable(
            name: "schedule", schema: "strategos_schedule",
            columns: table => new
            {
                service = table.Column<string>(type: "text", nullable: false, collation: "C"),
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                schedule_key = table.Column<string>(type: "text", nullable: false, collation: "C"),
                generation = table.Column<long>(type: "bigint", nullable: false),
                fingerprint = table.Column<string>(type: "text", nullable: false),
                next_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                body = table.Column<string>(type: "jsonb", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "schedule_generation_check", sql: "(generation > 0)");
                table.PrimaryKey(name: "schedule_pkey", columns: x => new { x.service, x.tenant, x.schedule_key });
            });

        migrationBuilder.CreateIndex(
            name: "schedule_due", schema: "strategos_schedule", table: "schedule",
            columns: ["service", "next_at", "tenant", "schedule_key"],
            filter: "(next_at IS NOT NULL)");

        migrationBuilder.CreateTable(
            name: "occurrence", schema: "strategos_schedule",
            columns: table => new
            {
                id = table.Column<string>(type: "text", nullable: false, collation: "C"),
                service = table.Column<string>(type: "text", nullable: false, collation: "C"),
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                schedule_key = table.Column<string>(type: "text", nullable: false, collation: "C"),
                generation = table.Column<long>(type: "bigint", nullable: false),
                nominal_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                deadline = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                available_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                body = table.Column<string>(type: "jsonb", nullable: false),
                disposition = table.Column<short>(type: "smallint", nullable: false, defaultValueSql: "0"),
                lease_token = table.Column<Guid>(type: "uuid", nullable: true),
                lease_expires_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                work_id = table.Column<Guid>(type: "uuid", nullable: true),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "occurrence_generation_check", sql: "(generation > 0)");
                table.CheckConstraint(name: "occurrence_disposition_check", sql: "((disposition >= 0) AND (disposition <= 3))");
                table.CheckConstraint(name: "occurrence_check", sql: "((lease_token IS NULL) = (lease_expires_at IS NULL))");
                table.CheckConstraint(name: "occurrence_check1", sql: "((lease_token IS NULL) OR (disposition = 0))");
                table.CheckConstraint(name: "occurrence_check2", sql: "((work_id IS NULL) OR (disposition = 1))");
                table.PrimaryKey(name: "occurrence_pkey", columns: x => x.id);
                table.UniqueConstraint(name: "occurrence_service_tenant_schedule_key_generation_nominal_a_key", columns: x => new { x.service, x.tenant, x.schedule_key, x.generation, x.nominal_at });
                table.ForeignKey(
                    name: "occurrence_service_tenant_schedule_key_fkey",
                    columns: x => new { x.service, x.tenant, x.schedule_key },
                    principalSchema: "strategos_schedule", principalTable: "schedule",
                    principalColumns: ["service", "tenant", "schedule_key"]);
            });

        migrationBuilder.CreateIndex(
            name: "occurrences_pending", schema: "strategos_schedule", table: "occurrence",
            columns: ["service", "nominal_at", "tenant", "schedule_key", "id"],
            filter: "(disposition = 0)");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 1, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
