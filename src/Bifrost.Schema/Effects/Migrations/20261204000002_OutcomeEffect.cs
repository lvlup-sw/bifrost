using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000002_OutcomeEffect")]
internal sealed class OutcomeEffect : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "outcome_effect", schema: "strategos_effects",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                scope = table.Column<string>(type: "text", nullable: false, collation: "C"),
                generation = table.Column<long>(type: "bigint", nullable: false),
                invocation_id = table.Column<Guid>(type: "uuid", nullable: false),
                work_id = table.Column<Guid>(type: "uuid", nullable: false),
                outcome_revision = table.Column<long>(type: "bigint", nullable: false),
                case_id = table.Column<Guid>(type: "uuid", nullable: false),
                case_revision = table.Column<long>(type: "bigint", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "outcome_effect_generation_check", sql: "(generation > 0)");
                table.PrimaryKey(name: "outcome_effect_pkey", columns: x => new { x.tenant, x.work_id, x.outcome_revision });
                table.ForeignKey(
                    name: "outcome_effect_tenant_invocation_id_fkey",
                    columns: x => new { x.tenant, x.invocation_id },
                    principalSchema: "strategos_allocation", principalTable: "intent",
                    principalColumns: ["tenant", "invocation_id"]);
                table.ForeignKey(
                    name: "outcome_effect_tenant_work_id_outcome_revision_fkey",
                    columns: x => new { x.tenant, x.work_id, x.outcome_revision },
                    principalSchema: "strategos_allocation", principalTable: "outcome",
                    principalColumns: ["tenant", "work_id", "revision"]);
                table.ForeignKey(
                    name: "outcome_effect_tenant_case_id_case_revision_fkey",
                    columns: x => new { x.tenant, x.case_id, x.case_revision },
                    principalSchema: "strategos_effects", principalTable: "event",
                    principalColumns: ["tenant", "case_id", "revision"]);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 2, schema: "strategos_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
