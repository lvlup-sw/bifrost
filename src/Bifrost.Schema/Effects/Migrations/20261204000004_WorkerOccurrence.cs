using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000004_WorkerOccurrence")]
internal sealed class WorkerOccurrence : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateIndex(
            name: "worker_effect_occurrence", schema: "strategos_effects", table: "review_case",
            columns: ["tenant", "occurrence_id", "item_key"],
            filter: "(kind = ANY (ARRAY[1, 2]))");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 4, schema: "strategos_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
