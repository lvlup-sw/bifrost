using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261204000001_Effects")]
internal sealed class Effects : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE SCHEMA IF NOT EXISTS strategos_effects;

            CREATE TABLE IF NOT EXISTS strategos_effects.migration (
                version integer PRIMARY KEY
            );

            CREATE TABLE IF NOT EXISTS strategos_effects.review_case (
                tenant text COLLATE "C" NOT NULL,
                scope text COLLATE "C" NOT NULL,
                generation bigint NOT NULL CHECK (generation > 0),
                invocation_id uuid NOT NULL,
                case_id uuid NOT NULL,
                work_id uuid,
                kind smallint NOT NULL CHECK (kind BETWEEN 0 AND 2),
                occurrence_id uuid,
                item_key text COLLATE "C",
                destination text COLLATE "C",
                account text COLLATE "C",
                adapter_version text COLLATE "C",
                payload_digest text,
                replay_ticks bigint,
                first_send_at timestamptz,
                replay_until timestamptz,
                last_send_revision bigint,
                created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
                owner text,
                observation smallint CHECK (observation BETWEEN 1 AND 3),
                evidence text,
                proof_revision bigint,
                PRIMARY KEY (tenant, case_id),
                UNIQUE (tenant, invocation_id, occurrence_id, item_key),
                FOREIGN KEY (tenant, invocation_id) REFERENCES strategos_allocation.intent (tenant, invocation_id),
                CHECK ((kind = 0 AND work_id IS NULL AND occurrence_id IS NULL AND first_send_at IS NULL)
                       OR (kind IN (1, 2) AND work_id IS NOT NULL AND occurrence_id IS NOT NULL AND item_key IS NOT NULL
                           AND destination IS NOT NULL AND account IS NOT NULL AND adapter_version IS NOT NULL
                           AND payload_digest IS NOT NULL AND replay_ticks IS NOT NULL AND first_send_at IS NOT NULL
                           AND replay_until IS NOT NULL AND last_send_revision IS NOT NULL)),
                CHECK (last_send_revision IS NULL OR last_send_revision BETWEEN 1 AND revision),
                CHECK ((observation IS NULL) = (evidence IS NULL)),
                CHECK (proof_revision IS NULL OR observation = 2)
            );

            CREATE INDEX IF NOT EXISTS effect_case_visit ON strategos_effects.review_case
                (tenant, scope, generation, invocation_id, created_at, case_id);

            CREATE TABLE IF NOT EXISTS strategos_effects.event (
                tenant text COLLATE "C" NOT NULL,
                case_id uuid NOT NULL,
                revision bigint NOT NULL,
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                lease_id uuid,
                observation smallint,
                evidence text,
                proof_revision bigint,
                PRIMARY KEY (tenant, case_id, revision),
                FOREIGN KEY (tenant, case_id) REFERENCES strategos_effects.review_case (tenant, case_id)
            );

            CREATE TABLE IF NOT EXISTS strategos_effects.decision (
                tenant text COLLATE "C" NOT NULL,
                decision_id uuid NOT NULL,
                case_id uuid NOT NULL,
                case_revision bigint NOT NULL,
                actor text NOT NULL,
                reason text NOT NULL,
                fingerprint text NOT NULL,
                work_revision bigint,
                workflow_revision bigint,
                PRIMARY KEY (tenant, decision_id),
                FOREIGN KEY (tenant, case_id, case_revision) REFERENCES strategos_effects.event (tenant, case_id, revision)
            );

            INSERT INTO strategos_effects.migration(version) VALUES (1);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
