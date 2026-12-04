using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000003_Publication")]
internal sealed class Publication : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_effects.review_case
                DROP CONSTRAINT review_case_kind_check,
                DROP CONSTRAINT review_case_check,
                ADD CONSTRAINT effect_case_kind CHECK (kind BETWEEN 0 AND 3),
                ADD CONSTRAINT effect_case_fields CHECK (
                    (kind = 0 AND work_id IS NULL AND occurrence_id IS NULL AND first_send_at IS NULL)
                    OR (kind IN (1, 2, 3) AND work_id IS NOT NULL AND occurrence_id IS NOT NULL AND item_key IS NOT NULL
                         AND destination IS NOT NULL AND account IS NOT NULL AND adapter_version IS NOT NULL
                         AND payload_digest IS NOT NULL AND replay_ticks IS NOT NULL AND first_send_at IS NOT NULL
                         AND replay_until IS NOT NULL AND last_send_revision IS NOT NULL));

            CREATE TABLE strategos_effects.publication_anchor (
                tenant text COLLATE "C" NOT NULL,
                case_id uuid NOT NULL,
                workflow_id uuid NOT NULL,
                workflow_revision bigint NOT NULL CHECK (workflow_revision > 0),
                workflow_name text NOT NULL,
                workflow_version integer NOT NULL CHECK (workflow_version > 0),
                graph_digest text NOT NULL,
                activation_id text NOT NULL,
                work_id uuid NOT NULL,
                outcome_revision bigint NOT NULL CHECK (outcome_revision > 0),
                PRIMARY KEY (tenant, case_id),
                FOREIGN KEY (tenant, case_id) REFERENCES strategos_effects.review_case (tenant, case_id),
                FOREIGN KEY (tenant, work_id, outcome_revision) REFERENCES strategos_allocation.outcome (tenant, work_id, revision)
            );

            CREATE INDEX publication_unsettled_destination ON strategos_effects.review_case
                (tenant, scope, destination, account, generation, created_at, case_id)
                WHERE kind = 3 AND (observation IS NULL OR observation = 1);

            INSERT INTO strategos_effects.migration(version) VALUES (3);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
