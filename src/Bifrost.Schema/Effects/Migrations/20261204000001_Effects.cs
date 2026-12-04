using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000001_Effects")]
internal sealed class Effects : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema("strategos_effects");

        migrationBuilder.CreateTable(
            name: "migration", schema: "strategos_effects",
            columns: table => new
            {
                version = table.Column<int>(type: "integer", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "migration_pkey", columns: x => x.version);
            });

        migrationBuilder.CreateTable(
            name: "review_case", schema: "strategos_effects",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                scope = table.Column<string>(type: "text", nullable: false, collation: "C"),
                generation = table.Column<long>(type: "bigint", nullable: false),
                invocation_id = table.Column<Guid>(type: "uuid", nullable: false),
                case_id = table.Column<Guid>(type: "uuid", nullable: false),
                work_id = table.Column<Guid>(type: "uuid", nullable: true),
                kind = table.Column<short>(type: "smallint", nullable: false),
                occurrence_id = table.Column<Guid>(type: "uuid", nullable: true),
                item_key = table.Column<string>(type: "text", nullable: true, collation: "C"),
                destination = table.Column<string>(type: "text", nullable: true, collation: "C"),
                account = table.Column<string>(type: "text", nullable: true, collation: "C"),
                adapter_version = table.Column<string>(type: "text", nullable: true, collation: "C"),
                payload_digest = table.Column<string>(type: "text", nullable: true),
                replay_ticks = table.Column<long>(type: "bigint", nullable: true),
                first_send_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                replay_until = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                last_send_revision = table.Column<long>(type: "bigint", nullable: true),
                created_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
                revision = table.Column<long>(type: "bigint", nullable: false, defaultValueSql: "1"),
                owner = table.Column<string>(type: "text", nullable: true),
                observation = table.Column<short>(type: "smallint", nullable: true),
                evidence = table.Column<string>(type: "text", nullable: true),
                proof_revision = table.Column<long>(type: "bigint", nullable: true),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "review_case_generation_check", sql: "(generation > 0)");
                table.CheckConstraint(name: "review_case_kind_check", sql: "((kind >= 0) AND (kind <= 2))");
                table.CheckConstraint(name: "review_case_revision_check", sql: "(revision > 0)");
                table.CheckConstraint(name: "review_case_observation_check", sql: "((observation >= 1) AND (observation <= 3))");
                table.CheckConstraint(name: "review_case_check", sql: "(((kind = 0) AND (work_id IS NULL) AND (occurrence_id IS NULL) AND (first_send_at IS NULL)) OR ((kind = ANY (ARRAY[1, 2])) AND (work_id IS NOT NULL) AND (occurrence_id IS NOT NULL) AND (item_key IS NOT NULL) AND (destination IS NOT NULL) AND (account IS NOT NULL) AND (adapter_version IS NOT NULL) AND (payload_digest IS NOT NULL) AND (replay_ticks IS NOT NULL) AND (first_send_at IS NOT NULL) AND (replay_until IS NOT NULL) AND (last_send_revision IS NOT NULL)))");
                table.CheckConstraint(name: "review_case_check1", sql: "((last_send_revision IS NULL) OR ((last_send_revision >= 1) AND (last_send_revision <= revision)))");
                table.CheckConstraint(name: "review_case_check2", sql: "((observation IS NULL) = (evidence IS NULL))");
                table.CheckConstraint(name: "review_case_check3", sql: "((proof_revision IS NULL) OR (observation = 2))");
                table.PrimaryKey(name: "review_case_pkey", columns: x => new { x.tenant, x.case_id });
                table.UniqueConstraint(name: "review_case_tenant_invocation_id_occurrence_id_item_key_key", columns: x => new { x.tenant, x.invocation_id, x.occurrence_id, x.item_key });
                table.ForeignKey(
                    name: "review_case_tenant_invocation_id_fkey",
                    columns: x => new { x.tenant, x.invocation_id },
                    principalSchema: "strategos_allocation", principalTable: "intent",
                    principalColumns: ["tenant", "invocation_id"]);
            });

        migrationBuilder.CreateIndex(
            name: "effect_case_visit", schema: "strategos_effects", table: "review_case",
            columns: ["tenant", "scope", "generation", "invocation_id", "created_at", "case_id"]);

        migrationBuilder.CreateTable(
            name: "event", schema: "strategos_effects",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                case_id = table.Column<Guid>(type: "uuid", nullable: false),
                revision = table.Column<long>(type: "bigint", nullable: false),
                recorded_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
                lease_id = table.Column<Guid>(type: "uuid", nullable: true),
                observation = table.Column<short>(type: "smallint", nullable: true),
                evidence = table.Column<string>(type: "text", nullable: true),
                proof_revision = table.Column<long>(type: "bigint", nullable: true),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "event_pkey", columns: x => new { x.tenant, x.case_id, x.revision });
                table.ForeignKey(
                    name: "event_tenant_case_id_fkey",
                    columns: x => new { x.tenant, x.case_id },
                    principalSchema: "strategos_effects", principalTable: "review_case",
                    principalColumns: ["tenant", "case_id"]);
            });

        migrationBuilder.CreateTable(
            name: "decision", schema: "strategos_effects",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                decision_id = table.Column<Guid>(type: "uuid", nullable: false),
                case_id = table.Column<Guid>(type: "uuid", nullable: false),
                case_revision = table.Column<long>(type: "bigint", nullable: false),
                actor = table.Column<string>(type: "text", nullable: false),
                reason = table.Column<string>(type: "text", nullable: false),
                fingerprint = table.Column<string>(type: "text", nullable: false),
                work_revision = table.Column<long>(type: "bigint", nullable: true),
                workflow_revision = table.Column<long>(type: "bigint", nullable: true),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "decision_pkey", columns: x => new { x.tenant, x.decision_id });
                table.ForeignKey(
                    name: "decision_tenant_case_id_case_revision_fkey",
                    columns: x => new { x.tenant, x.case_id, x.case_revision },
                    principalSchema: "strategos_effects", principalTable: "event",
                    principalColumns: ["tenant", "case_id", "revision"]);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 1, schema: "strategos_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
