using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000004_WorkerOccurrence")]
internal sealed class WorkerOccurrence : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE INDEX worker_effect_occurrence ON strategos_effects.review_case
                (tenant, occurrence_id, item_key)
                WHERE kind IN (1, 2);

            INSERT INTO strategos_effects.migration(version) VALUES (4);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
