using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000003_Publication")]
internal sealed class Publication : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropCheckConstraint(name: "review_case_kind_check", table: "review_case", schema: "strategos_effects");

        migrationBuilder.DropCheckConstraint(name: "review_case_check", table: "review_case", schema: "strategos_effects");

        migrationBuilder.AddCheckConstraint(name: "effect_case_kind", schema: "strategos_effects", table: "review_case", sql: "((kind >= 0) AND (kind <= 3))");

        migrationBuilder.AddCheckConstraint(name: "effect_case_fields", schema: "strategos_effects", table: "review_case", sql: "(((kind = 0) AND (work_id IS NULL) AND (occurrence_id IS NULL) AND (first_send_at IS NULL)) OR ((kind = ANY (ARRAY[1, 2, 3])) AND (work_id IS NOT NULL) AND (occurrence_id IS NOT NULL) AND (item_key IS NOT NULL) AND (destination IS NOT NULL) AND (account IS NOT NULL) AND (adapter_version IS NOT NULL) AND (payload_digest IS NOT NULL) AND (replay_ticks IS NOT NULL) AND (first_send_at IS NOT NULL) AND (replay_until IS NOT NULL) AND (last_send_revision IS NOT NULL)))");

        migrationBuilder.CreateIndex(
            name: "publication_unsettled_destination", schema: "strategos_effects", table: "review_case",
            columns: ["tenant", "scope", "destination", "account", "generation", "created_at", "case_id"],
            filter: "((kind = 3) AND ((observation IS NULL) OR (observation = 1)))");

        migrationBuilder.CreateTable(
            name: "publication_anchor", schema: "strategos_effects",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                case_id = table.Column<Guid>(type: "uuid", nullable: false),
                workflow_id = table.Column<Guid>(type: "uuid", nullable: false),
                workflow_revision = table.Column<long>(type: "bigint", nullable: false),
                workflow_name = table.Column<string>(type: "text", nullable: false),
                workflow_version = table.Column<int>(type: "integer", nullable: false),
                graph_digest = table.Column<string>(type: "text", nullable: false),
                activation_id = table.Column<string>(type: "text", nullable: false),
                work_id = table.Column<Guid>(type: "uuid", nullable: false),
                outcome_revision = table.Column<long>(type: "bigint", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "publication_anchor_workflow_revision_check", sql: "(workflow_revision > 0)");
                table.CheckConstraint(name: "publication_anchor_workflow_version_check", sql: "(workflow_version > 0)");
                table.CheckConstraint(name: "publication_anchor_outcome_revision_check", sql: "(outcome_revision > 0)");
                table.PrimaryKey(name: "publication_anchor_pkey", columns: x => new { x.tenant, x.case_id });
                table.ForeignKey(
                    name: "publication_anchor_tenant_case_id_fkey",
                    columns: x => new { x.tenant, x.case_id },
                    principalSchema: "strategos_effects", principalTable: "review_case",
                    principalColumns: ["tenant", "case_id"]);
                table.ForeignKey(
                    name: "publication_anchor_tenant_work_id_outcome_revision_fkey",
                    columns: x => new { x.tenant, x.work_id, x.outcome_revision },
                    principalSchema: "strategos_allocation", principalTable: "outcome",
                    principalColumns: ["tenant", "work_id", "revision"]);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 3, schema: "strategos_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
