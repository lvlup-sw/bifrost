using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000008_AttemptHistory")]
internal sealed class AttemptHistory : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "attempt_event", schema: "strategos_allocation",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                work_id = table.Column<Guid>(type: "uuid", nullable: false),
                sequence = table.Column<long>(type: "bigint", nullable: false),
                attempt = table.Column<long>(type: "bigint", nullable: false),
                kind = table.Column<short>(type: "smallint", nullable: false),
                recorded_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                lease_fingerprint = table.Column<byte[]>(type: "bytea", nullable: true),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "attempt_event_sequence_check", sql: "(sequence > 0)");
                table.CheckConstraint(name: "attempt_event_check", sql: "((attempt > 0) AND (attempt <= sequence))");
                table.CheckConstraint(name: "attempt_event_kind_check", sql: "(kind = ANY (ARRAY[1, 2]))");
                table.CheckConstraint(name: "attempt_event_lease_fingerprint_check", sql: "(octet_length(lease_fingerprint) = 32)");
                table.CheckConstraint(name: "attempt_event_check1", sql: "((kind = 1) = (lease_fingerprint IS NOT NULL))");
                table.PrimaryKey(name: "attempt_event_pkey", columns: x => new { x.tenant, x.work_id, x.sequence });
                table.ForeignKey(
                    name: "attempt_event_tenant_work_id_fkey",
                    columns: x => new { x.tenant, x.work_id },
                    principalSchema: "strategos_allocation", principalTable: "intent",
                    principalColumns: ["tenant", "work_id"]);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 8, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
