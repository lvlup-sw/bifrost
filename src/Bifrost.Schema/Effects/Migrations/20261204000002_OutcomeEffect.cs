using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000002_OutcomeEffect")]
internal sealed class OutcomeEffect : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE strategos_effects.outcome_effect (
                tenant text COLLATE "C" NOT NULL,
                scope text COLLATE "C" NOT NULL,
                generation bigint NOT NULL CHECK (generation > 0),
                invocation_id uuid NOT NULL,
                work_id uuid NOT NULL,
                outcome_revision bigint NOT NULL,
                case_id uuid NOT NULL,
                case_revision bigint NOT NULL,
                PRIMARY KEY (tenant, work_id, outcome_revision),
                FOREIGN KEY (tenant, invocation_id) REFERENCES strategos_allocation.intent (tenant, invocation_id),
                FOREIGN KEY (tenant, work_id, outcome_revision) REFERENCES strategos_allocation.outcome (tenant, work_id, revision),
                FOREIGN KEY (tenant, case_id, case_revision) REFERENCES strategos_effects.event (tenant, case_id, revision)
            );

            INSERT INTO strategos_effects.migration(version) VALUES (2);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
