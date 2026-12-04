using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000002_AllocationAndRetention")]
internal sealed class AllocationAndRetention : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE SCHEMA strategos_allocation; CREATE TABLE strategos_allocation.migration(version integer PRIMARY KEY);
            CREATE SCHEMA IF NOT EXISTS strategos_allocation;

            CREATE TABLE IF NOT EXISTS strategos_allocation.generation (
                tenant text COLLATE "C" NOT NULL,
                scope text COLLATE "C" NOT NULL,
                generation bigint NOT NULL CHECK (generation > 0),
                PRIMARY KEY (tenant, scope)
            );

            -- Serializes decisions competing for the same pool's capacity.
            CREATE TABLE IF NOT EXISTS strategos_allocation.pool (
                pool text COLLATE "C" PRIMARY KEY
            );

            -- Receipts stay with the visit after work is closed. The unique operation key is
            -- independent of generation so a late retry cannot allocate a second receipt.
            CREATE TABLE IF NOT EXISTS strategos_allocation.intent (
                tenant text COLLATE "C" NOT NULL,
                invocation_id uuid NOT NULL,
                scope text COLLATE "C" NOT NULL,
                generation bigint NOT NULL CHECK (generation > 0),
                pool text COLLATE "C" NOT NULL,
                operation_key text COLLATE "C" NOT NULL,
                request_fingerprint bytea NOT NULL CHECK (octet_length(request_fingerprint) = 32),
                payload text NOT NULL,
                deadline timestamptz NOT NULL,
                work_id uuid,
                admitted_at timestamptz,
                lease_id uuid,
                lease_expires_at timestamptz,
                outcome_kind smallint,
                revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
                PRIMARY KEY (tenant, invocation_id),
                UNIQUE (tenant, pool, scope, operation_key),
                UNIQUE (tenant, work_id),
                FOREIGN KEY (tenant, scope) REFERENCES strategos_allocation.generation (tenant, scope),
                CHECK ((work_id IS NULL) = (admitted_at IS NULL)),
                CHECK ((lease_id IS NULL) = (lease_expires_at IS NULL)),
                CHECK (lease_id IS NULL OR (work_id IS NOT NULL AND outcome_kind IS NULL)),
                CHECK ((outcome_kind IS NULL) = (revision = 0)),
                CHECK (outcome_kind IS NULL OR (work_id IS NOT NULL AND outcome_kind BETWEEN 1 AND 4))
            );

            CREATE INDEX IF NOT EXISTS intent_open_pool ON strategos_allocation.intent (pool, tenant)
                WHERE work_id IS NOT NULL AND outcome_kind IS NULL;

            CREATE TABLE IF NOT EXISTS strategos_allocation.outcome (
                tenant text COLLATE "C" NOT NULL,
                work_id uuid NOT NULL,
                revision bigint NOT NULL CHECK (revision > 0),
                outcome_kind smallint NOT NULL CHECK (outcome_kind BETWEEN 1 AND 4),
                result_reference text,
                reason text,
                lease_id uuid,
                decision_id uuid,
                expected_revision bigint,
                actor text,
                decision_reason text,
                recorded_at timestamptz NOT NULL,
                PRIMARY KEY (tenant, work_id, revision),
                UNIQUE (tenant, work_id, lease_id),
                UNIQUE (tenant, work_id, decision_id),
                FOREIGN KEY (tenant, work_id) REFERENCES strategos_allocation.intent (tenant, work_id),
                CHECK ((outcome_kind = 1) = (result_reference IS NOT NULL)),
                CHECK ((decision_id IS NULL) = (expected_revision IS NULL)),
                CHECK ((decision_id IS NULL) = (actor IS NULL)),
                CHECK ((decision_id IS NULL) = (decision_reason IS NULL)),
                CHECK (lease_id IS NULL OR decision_id IS NULL)
            );
            ALTER TABLE strategos_allocation.intent
                ALTER COLUMN payload DROP NOT NULL,
                ADD COLUMN receipt_replay_until timestamptz,
                ADD COLUMN pruned_at timestamptz,
                DROP CONSTRAINT intent_check4,
                ADD CONSTRAINT intent_outcome_kind CHECK (outcome_kind IS NULL OR (work_id IS NOT NULL AND outcome_kind BETWEEN 1 AND 5)),
                ADD CONSTRAINT intent_pruned_payload CHECK ((payload IS NULL) = (pruned_at IS NOT NULL)),
                ADD CONSTRAINT intent_pruned_receipt CHECK (
                    pruned_at IS NULL OR (
                        work_id IS NOT NULL AND outcome_kind IS NOT NULL AND outcome_kind IN (1, 2, 3, 5)
                        AND receipt_replay_until IS NOT NULL AND pruned_at >= receipt_replay_until
                    )
                );

            ALTER TABLE strategos_allocation.outcome
                DROP CONSTRAINT outcome_outcome_kind_check,
                ADD CONSTRAINT outcome_kind_check CHECK (outcome_kind BETWEEN 1 AND 5);

            INSERT INTO strategos_allocation.migration(version) VALUES (2);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
