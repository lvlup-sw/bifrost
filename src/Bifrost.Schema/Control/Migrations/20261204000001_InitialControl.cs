using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Control.Migrations;

[DbContext(typeof(ControlContext))]
[Migration("20261204000001_InitialControl")]
internal sealed class InitialControl : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema("strategos_recovery_control");

        migrationBuilder.CreateTable(
            name: "installation", schema: "strategos_recovery_control",
            columns: table => new
            {
                installation = table.Column<string>(type: "text", nullable: false),
                workload_system = table.Column<string>(type: "text", nullable: false),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                phase = table.Column<short>(type: "smallint", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "installation_epoch_check", sql: "(epoch > 0)");
                table.CheckConstraint(name: "installation_phase_check", sql: "((phase >= 0) AND (phase <= 2))");
                table.PrimaryKey(name: "installation_pkey", columns: x => x.installation);
            });

        migrationBuilder.Sql("LOCK TABLE strategos_recovery_control.installation IN EXCLUSIVE MODE");

        migrationBuilder.CreateTable(
            name: "fence", schema: "strategos_recovery_control",
            columns: table => new
            {
                installation = table.Column<string>(type: "text", nullable: false),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                evidence_id = table.Column<string>(type: "text", nullable: false),
                restore_point_id = table.Column<string>(type: "text", nullable: false),
                restored_through = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                fenced_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "fence_pkey", columns: x => new { x.installation, x.epoch });
                table.UniqueConstraint(name: "fence_installation_evidence_id_key", columns: x => new { x.installation, x.evidence_id });
                table.ForeignKey(
                    name: "fence_installation_fkey",
                    columns: x => x.installation,
                    principalSchema: "strategos_recovery_control", principalTable: "installation",
                    principalColumns: ["installation"]);
            });

        migrationBuilder.CreateTable(
            name: "scope", schema: "strategos_recovery_control",
            columns: table => new
            {
                installation = table.Column<string>(type: "text", nullable: false),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                tenant = table.Column<string>(type: "text", nullable: false),
                scope = table.Column<string>(type: "text", nullable: false),
                evidence_id = table.Column<string>(type: "text", nullable: false),
                report = table.Column<string>(type: "jsonb", nullable: false),
                cleared = table.Column<bool>(type: "boolean", nullable: false),
                observed_through = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "scope_pkey", columns: x => new { x.installation, x.epoch, x.tenant, x.scope });
                table.ForeignKey(
                    name: "scope_installation_fkey",
                    columns: x => x.installation,
                    principalSchema: "strategos_recovery_control", principalTable: "installation",
                    principalColumns: ["installation"]);
            });

        migrationBuilder.CreateTable(
            name: "scope_observation", schema: "strategos_recovery_control",
            columns: table => new
            {
                installation = table.Column<string>(type: "text", nullable: false),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                tenant = table.Column<string>(type: "text", nullable: false),
                scope = table.Column<string>(type: "text", nullable: false),
                evidence_id = table.Column<string>(type: "text", nullable: false),
                report = table.Column<string>(type: "jsonb", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "scope_observation_pkey", columns: x => new { x.installation, x.epoch, x.tenant, x.scope, x.evidence_id });
                table.ForeignKey(
                    name: "scope_observation_installation_fkey",
                    columns: x => x.installation,
                    principalSchema: "strategos_recovery_control", principalTable: "installation",
                    principalColumns: ["installation"]);
            });

        migrationBuilder.CreateTable(
            name: "permit", schema: "strategos_recovery_control",
            columns: table => new
            {
                id = table.Column<Guid>(type: "uuid", nullable: false),
                installation = table.Column<string>(type: "text", nullable: false),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                tenant = table.Column<string>(type: "text", nullable: true),
                scope = table.Column<string>(type: "text", nullable: true),
                operation_id = table.Column<Guid>(type: "uuid", nullable: false),
                mutation = table.Column<short>(type: "smallint", nullable: false),
                disposition = table.Column<short>(type: "smallint", nullable: false, defaultValueSql: "0"),
                started_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
                resolved_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                workload_receipt = table.Column<bool>(type: "boolean", nullable: false, defaultValueSql: "false"),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "permit_mutation_check", sql: "((mutation >= 0) AND (mutation <= 4))");
                table.CheckConstraint(name: "permit_disposition_check", sql: "((disposition >= 0) AND (disposition <= 3))");
                table.CheckConstraint(name: "permit_check", sql: "((tenant IS NULL) = (scope IS NULL))");
                table.PrimaryKey(name: "permit_pkey", columns: x => x.id);
                table.ForeignKey(
                    name: "permit_installation_fkey",
                    columns: x => x.installation,
                    principalSchema: "strategos_recovery_control", principalTable: "installation",
                    principalColumns: ["installation"]);
            });

        migrationBuilder.CreateIndex(
            name: "ix_strategos_recovery_unsettled", schema: "strategos_recovery_control", table: "permit",
            columns: ["installation", "epoch", "disposition"],
            filter: "(disposition = ANY (ARRAY[0, 3]))");

        migrationBuilder.CreateIndex(
            name: "ix_strategos_recovery_rewind", schema: "strategos_recovery_control", table: "permit",
            columns: ["installation", "tenant", "scope", "epoch"],
            filter: "(disposition = ANY (ARRAY[0, 1, 3]))");

        migrationBuilder.CreateTable(
            name: "effect_send", schema: "strategos_recovery_control",
            columns: table => new
            {
                installation = table.Column<string>(type: "text", nullable: false),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                tenant = table.Column<string>(type: "text", nullable: false),
                scope = table.Column<string>(type: "text", nullable: false),
                effect_id = table.Column<Guid>(type: "uuid", nullable: false),
                operation_id = table.Column<Guid>(type: "uuid", nullable: false),
                work_id = table.Column<Guid>(type: "uuid", nullable: false),
                destination = table.Column<string>(type: "text", nullable: false),
                payload_digest = table.Column<string>(type: "text", nullable: false),
                first_send_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                replay_until = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                send_revision = table.Column<long>(type: "bigint", nullable: false),
                recorded_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "effect_send_send_revision_check", sql: "(send_revision > 0)");
                table.PrimaryKey(name: "effect_send_pkey", columns: x => new { x.installation, x.effect_id, x.send_revision });
                table.ForeignKey(
                    name: "effect_send_installation_fkey",
                    columns: x => x.installation,
                    principalSchema: "strategos_recovery_control", principalTable: "installation",
                    principalColumns: ["installation"]);
            });

        migrationBuilder.CreateIndex(
            name: "ix_strategos_recovery_effect_send_scope", schema: "strategos_recovery_control", table: "effect_send",
            columns: ["installation", "tenant", "scope", "epoch"]);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
