using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Lets workflow visits be recorded while a batch grant of the same pool or key runs.
/// </summary>
/// <remarks>
/// <para>
/// Seeding a key turn took the key's advisory lock exclusively, so every recorder and every retirement of one key ran
/// one at a time until commit. A seed is <c>ON CONFLICT DO NOTHING</c> and needs exclusion only from a retirement or
/// sweep that would delete the turn, so <c>claim_turn_locks</c> now takes seed locks shared. Seeds still wait for their
/// locks in any order, as in migration 25, and retirements and sweeps keep its ordering rule. A shared lock conflicts
/// with fewer holders than an exclusive one, so the change adds no wait edge. A retirement in a transaction that seeded
/// the same key has already claimed that id, so it only tries the upgrade. Another transaction's shared seed lock makes
/// the try fail, and the retirement skips the key as it already does for a held lock.
/// </para>
/// <para>
/// A retirement claimed the locks of every key it deleted from. It now claims only the keys that its own statement's
/// snapshot shows as emptied, and re-checks each under the lock as before. A key that still has pending rows keeps its
/// turn either way, so its lock was never needed.
/// </para>
/// <para>
/// <c>grant_workflow_batch</c> locks the pool row <c>FOR NO KEY UPDATE</c> instead of <c>FOR UPDATE</c>. Grants still
/// exclude each other, and the update the grant makes to the row takes the same lock. A durable recorder that holds
/// <c>FOR KEY SHARE</c> on the pool row no longer waits for it. The function is long and otherwise unchanged, so the
/// migration rewrites only that clause and refuses to run if the clause is not where it expects.
/// </para>
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000026_ConcurrentWorkflowRecording")]
internal sealed class ConcurrentWorkflowRecording : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.claim_turn_locks(p_locks bigint[], p_mode text)
            RETURNS bigint[]
            LANGUAGE plpgsql AS $$
            DECLARE
                xact text := pg_current_xact_id()::text;
                state text := current_setting('bifrost.turn_lock_high', true);
                high bigint;
                lock_id bigint;
                claimed bigint[] := '{}';
            BEGIN
                IF p_mode NOT IN ('seed', 'retire', 'sweep') THEN
                    RAISE EXCEPTION 'Unknown turn lock mode %', p_mode;
                END IF;

                IF state IS NOT NULL AND split_part(state, ':', 1) = xact THEN
                    high := split_part(state, ':', 2)::bigint;
                END IF;

                FOR lock_id IN SELECT DISTINCT l FROM unnest(p_locks) AS l WHERE l IS NOT NULL ORDER BY l LOOP
                    IF p_mode = 'seed' THEN
                        PERFORM pg_advisory_xact_lock_shared(lock_id);
                    ELSIF p_mode = 'retire' AND (high IS NULL OR lock_id > high) THEN
                        PERFORM pg_advisory_xact_lock(lock_id);
                    ELSIF NOT pg_try_advisory_xact_lock(lock_id) THEN
                        CONTINUE;
                    END IF;
                    claimed := claimed || lock_id;
                    high := greatest(high, lock_id);
                END LOOP;

                IF high IS NOT NULL THEN
                    PERFORM set_config('bifrost.turn_lock_high', xact || ':' || high::text, false);
                END IF;
                RETURN claimed;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.retire_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE
                claimed bigint[];
            BEGIN
                claimed := bifrost_allocation.claim_turn_locks(
                    ARRAY(
                        SELECT DISTINCT bifrost_allocation.turn_lock_id(d.pool, d.tenant, d.dispatch_key)
                        FROM (SELECT DISTINCT pool, tenant, dispatch_key FROM deleted WHERE dispatch_stripe >= 0) AS d
                        WHERE NOT EXISTS (
                            SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = d.pool AND p.tenant = d.tenant AND p.dispatch_key = d.dispatch_key
                              AND p.dispatch_stripe >= 0)),
                    'retire');
                IF cardinality(claimed) = 0 THEN
                    RETURN NULL;
                END IF;

                DELETE FROM bifrost_allocation.workflow_key_turn AS t
                USING (SELECT DISTINCT pool, tenant, dispatch_key FROM deleted WHERE dispatch_stripe >= 0) AS d
                WHERE t.pool = d.pool AND t.tenant = d.tenant AND t.key = d.dispatch_key
                    AND bifrost_allocation.turn_lock_id(d.pool, d.tenant, d.dispatch_key) = ANY(claimed)
                    AND NOT EXISTS (
                        SELECT 1 FROM (
                            SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = d.pool AND p.tenant = d.tenant AND p.dispatch_key = d.dispatch_key
                              AND p.dispatch_stripe >= 0
                            ORDER BY p.dispatch_stripe DESC, p.dispatch_rank DESC, p.position DESC
                            LIMIT 1
                        ) AS live_tail);
                RETURN NULL;
            END
            $$;
            """);

        migrationBuilder.Sql("""
            DO $$
            DECLARE
                definition text := pg_get_functiondef('bifrost_allocation.grant_workflow_batch'::regproc);
                rewritten text;
            BEGIN
                rewritten := regexp_replace(definition,
                    'FROM bifrost_allocation\.pool AS p\s+WHERE p\.pool = p_pool\s+FOR UPDATE;',
                    E'FROM bifrost_allocation.pool AS p\n    WHERE p.pool = p_pool\n    FOR NO KEY UPDATE;');
                IF rewritten = definition OR rewritten ~ 'WHERE p\.pool = p_pool\s+FOR UPDATE;' THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected pool-row lock.';
                END IF;

                EXECUTE rewritten;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 26, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
