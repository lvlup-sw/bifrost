using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000005_AttemptStepMemo")]
internal sealed class AttemptStepMemoization : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "attempt_step_memo",
            schema: "bifrost_effects",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                effect_scope = table.Column<string>(type: "text", nullable: false),
                step_key = table.Column<string>(type: "text", nullable: false),
                schema_id = table.Column<string>(type: "text", nullable: true),
                payload = table.Column<string>(type: "jsonb", nullable: false),
                recorded_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
            },
            constraints: table => table.PrimaryKey(name: "attempt_step_memo_pkey", columns: x => new { x.tenant, x.effect_scope, x.step_key }));

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 5, schema: "bifrost_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
