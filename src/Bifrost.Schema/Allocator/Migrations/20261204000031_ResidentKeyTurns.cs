// =============================================================================
// <copyright file="20261204000031_ResidentKeyTurns.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Keeps hot key turns resident across dispatch batches, skips advisory turn locks when a key turn is already resident,
/// includes <c>dispatch_stripe</c> in <c>dispatch_key_position</c> for index-only head probes, and retires idle keys lazily
/// in bounded <c>pg_try_advisory_xact_lock</c> batches.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000031_ResidentKeyTurns")]
internal sealed class ResidentKeyTurns : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropIndex(
            name: "dispatch_key_position",
            schema: "bifrost_allocation",
            table: "workflow_pending");

        migrationBuilder.CreateIndex(
            name: "dispatch_key_position",
            schema: "bifrost_allocation",
            table: "workflow_pending",
            columns: new[] { "pool", "tenant", "dispatch_key", "position" },
            filter: "((dispatch_stripe >= 0) AND (dispatch_key <> ''::text))")
            .Annotation("Npgsql:IndexInclude", new[] { "dispatch_stripe", "invocation_id", "dispatch_scope", "dispatch_generation", "dispatch_deadline" });

        migrationBuilder.Sql("""
            DROP TRIGGER IF EXISTS workflow_pending_retire_turn ON bifrost_allocation.workflow_pending;

            CREATE OR REPLACE FUNCTION bifrost_allocation.retire_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.sweep_idle_key_turns(p_pool text, p_limit integer DEFAULT 64)
            RETURNS integer
            LANGUAGE plpgsql AS $$
            DECLARE
                idle_locks bigint[];
                swept integer := 0;
            BEGIN
                SELECT array_agg(bifrost_allocation.turn_lock_id(c.pool, c.tenant, c.key))
                INTO idle_locks
                FROM (
                    SELECT t.pool, t.tenant, t.key
                    FROM bifrost_allocation.workflow_key_turn AS t
                    WHERE t.pool = p_pool
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                          WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                            AND p.dispatch_stripe >= 0)
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.pool_shard_key AS psk
                          WHERE psk.pool = t.pool AND psk.tenant = t.tenant AND psk.key = t.key
                            AND psk.active_count > 0)
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.intent AS i
                          WHERE i.pool = t.pool AND i.tenant = t.tenant
                            AND ((t.key <> '' AND i.fairness_key = t.key) OR (t.key = '' AND i.fairness_key IS NULL))
                            AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL)
                    LIMIT greatest(1, p_limit)
                    FOR UPDATE OF t SKIP LOCKED
                ) AS c;

                IF idle_locks IS NULL OR cardinality(idle_locks) = 0 THEN
                    RETURN 0;
                END IF;

                idle_locks := bifrost_allocation.claim_turn_locks(idle_locks, 'sweep');
                IF cardinality(idle_locks) = 0 THEN
                    RETURN 0;
                END IF;

                DELETE FROM bifrost_allocation.workflow_key_turn AS t
                WHERE t.pool = p_pool
                  AND bifrost_allocation.turn_lock_id(t.pool, t.tenant, t.key) = ANY(idle_locks)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                      WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                        AND p.dispatch_stripe >= 0)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.pool_shard_key AS psk
                      WHERE psk.pool = t.pool AND psk.tenant = t.tenant AND psk.key = t.key
                        AND psk.active_count > 0)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.intent AS i
                      WHERE i.pool = t.pool AND i.tenant = t.tenant
                        AND ((t.key <> '' AND i.fairness_key = t.key) OR (t.key = '' AND i.fairness_key IS NULL))
                        AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL);
                GET DIAGNOSTICS swept = ROW_COUNT;
                RETURN swept;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.seed_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE
                missing_locks bigint[];
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM inserted WHERE dispatch_stripe >= 0) THEN
                    RETURN NULL;
                END IF;

                WITH distinct_keys AS MATERIALIZED (
                    SELECT DISTINCT pool, tenant, dispatch_key
                    FROM inserted
                    WHERE dispatch_stripe >= 0
                ), resident AS MATERIALIZED (
                    SELECT t.pool, t.tenant, t.key
                    FROM bifrost_allocation.workflow_key_turn AS t
                    JOIN distinct_keys AS k
                      ON t.pool = k.pool AND t.tenant = k.tenant AND t.key = k.dispatch_key
                    FOR KEY SHARE OF t
                )
                SELECT array_agg(bifrost_allocation.turn_lock_id(k.pool, k.tenant, k.dispatch_key))
                INTO missing_locks
                FROM distinct_keys AS k
                LEFT JOIN resident AS r
                  ON r.pool = k.pool AND r.tenant = k.tenant AND r.key = k.dispatch_key
                WHERE r.pool IS NULL;

                IF missing_locks IS NOT NULL AND cardinality(missing_locks) > 0 THEN
                    PERFORM bifrost_allocation.claim_turn_locks(missing_locks, 'seed');

                    INSERT INTO bifrost_allocation.workflow_key_turn (pool, tenant, key, last_turn)
                    SELECT DISTINCT pool, tenant, dispatch_key, 0
                    FROM inserted
                    WHERE dispatch_stripe >= 0
                    ON CONFLICT (pool, tenant, key) DO NOTHING;
                END IF;

                INSERT INTO bifrost_allocation.pool_shard_key (pool, shard, tenant, key, active_count, last_turn)
                SELECT ps.pool, ps.shard, k.tenant, k.dispatch_key, 0, 0
                FROM (
                    SELECT DISTINCT pool, tenant, dispatch_key
                    FROM inserted
                    WHERE dispatch_stripe >= 0
                ) AS k
                JOIN bifrost_allocation.pool_shard AS ps ON ps.pool = k.pool
                WHERE NOT EXISTS (
                    SELECT 1 FROM bifrost_allocation.pool_shard_key AS psk
                    WHERE psk.pool = ps.pool AND psk.shard = ps.shard AND psk.tenant = k.tenant AND psk.key = k.dispatch_key)
                ON CONFLICT (pool, shard, tenant, key) DO NOTHING;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.grant_relaxed_shard_batch(
                p_pool text,
                p_shard integer,
                p_wanted integer,
                p_key_cap integer,
                p_retention interval,
                p_max_window interval,
                p_claim boolean,
                p_lease_duration interval)
            RETURNS TABLE(
                tenant text,
                invocation_id uuid,
                work_id uuid,
                admitted_at timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz,
                dispatch_rank bigint,
                assigned_shard integer)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            AS $$
            DECLARE
                owner_sr bifrost_allocation.pool_shard%ROWTYPE;
                rows_out integer;
                steal_lo integer;
                steal_hi integer;
            BEGIN
                SELECT * INTO owner_sr
                FROM bifrost_allocation.pool_shard AS ps
                WHERE ps.pool = p_pool AND ps.shard = p_shard
                FOR UPDATE;
                IF NOT FOUND OR owner_sr.active_count >= owner_sr.capacity THEN
                    RETURN;
                END IF;

                RETURN QUERY
                SELECT * FROM bifrost_allocation.grant_relaxed_shard_core(
                    p_pool, p_shard, owner_sr.stripe_start, owner_sr.stripe_end,
                    p_wanted, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration);

                GET DIAGNOSTICS rows_out = ROW_COUNT;
                IF rows_out > 0 THEN
                    RETURN;
                END IF;

                FOR steal_lo, steal_hi IN
                    SELECT ps.stripe_start, ps.stripe_end
                    FROM bifrost_allocation.pool_shard AS ps
                    WHERE ps.pool = p_pool AND ps.shard <> p_shard
                      AND EXISTS (
                          SELECT 1 FROM bifrost_allocation.workflow_pending AS wp
                          WHERE wp.pool = p_pool
                            AND wp.dispatch_stripe >= ps.stripe_start AND wp.dispatch_stripe <= ps.stripe_end
                            AND wp.dispatch_stripe >= 0)
                    ORDER BY ((ps.shard - p_shard + ps.shard_count) % ps.shard_count)
                LOOP
                    RETURN QUERY
                    SELECT * FROM bifrost_allocation.grant_relaxed_shard_core(
                        p_pool, p_shard, steal_lo, steal_hi,
                        p_wanted, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration);
                    GET DIAGNOSTICS rows_out = ROW_COUNT;
                    IF rows_out > 0 THEN
                        RETURN;
                    END IF;
                END LOOP;

                PERFORM bifrost_allocation.sweep_idle_key_turns(p_pool, 64);
            END
            $$;

            DO $$
            DECLARE
                definition text := pg_get_functiondef('bifrost_allocation.grant_workflow_batch'::regproc);
                rewritten text;
            BEGIN
                rewritten := regexp_replace(definition,
                    'IF kt_count = 0 THEN RETURN; END IF;',
                    'IF kt_count = 0 THEN PERFORM bifrost_allocation.sweep_idle_key_turns(p_pool, 64); RETURN; END IF;');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected kt_count = 0 return.';
                END IF;

                definition := rewritten;
                rewritten := regexp_replace(definition,
                    'IF cardinality\(visits\) = 0 THEN RETURN; END IF;',
                    'IF cardinality(visits) = 0 THEN IF NOT is_fifo AND NOT is_pool_wide THEN PERFORM bifrost_allocation.sweep_idle_key_turns(p_pool, 64); END IF; RETURN; END IF;',
                    'g');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected empty visits return.';
                END IF;

                EXECUTE rewritten;
            END
            $$;

            DO $$
            DECLARE
                core_def text := pg_get_functiondef('bifrost_allocation.grant_relaxed_shard_core'::regproc);
                handoff_def text := pg_get_functiondef('bifrost_allocation.handoff_relaxed_shard_batch'::regproc);
                rewritten text;
            BEGIN
                rewritten := regexp_replace(
                    core_def,
                    'SELECT p\.position\s+FROM bifrost_allocation\.workflow_pending AS p\s+WHERE p\.pool = p_pool AND p\.tenant = psk\.tenant AND p\.dispatch_key = psk\.key\s+AND p\.dispatch_stripe >= p_stripe_start AND p\.dispatch_stripe <= p_stripe_end\s+AND p\.dispatch_stripe >= 0\s+AND \(NOT rotate_keys OR p\.dispatch_key <> ''''\)\s+AND p\.dispatch_deadline > batch_now\s+ORDER BY p\.position\s+LIMIT 1',
                    'SELECT CASE WHEN NOT rotate_keys OR probe.position <= psk.last_turn THEN psk.last_turn ELSE coalesce((SELECT p2.position FROM bifrost_allocation.workflow_pending AS p2 WHERE p2.pool = p_pool AND p2.tenant = psk.tenant AND p2.dispatch_key = psk.key AND p2.dispatch_stripe >= p_stripe_start AND p2.dispatch_stripe <= p_stripe_end AND p2.dispatch_stripe >= 0 AND p2.dispatch_key <> '''' AND p2.dispatch_deadline > batch_now ORDER BY p2.position LIMIT 1), probe.position) END AS position FROM (SELECT p.position FROM bifrost_allocation.workflow_pending AS p WHERE p.pool = p_pool AND p.tenant = psk.tenant AND p.dispatch_key = psk.key AND p.dispatch_stripe >= p_stripe_start AND p.dispatch_stripe <= p_stripe_end AND p.dispatch_stripe >= 0 AND (NOT rotate_keys OR p.dispatch_key <> '''') AND p.dispatch_deadline > batch_now ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position LIMIT 1) AS probe');
                IF rewritten = core_def THEN
                    RAISE EXCEPTION 'grant_relaxed_shard_core does not have the expected eligible_keys head probe.';
                END IF;
                EXECUTE rewritten;

                rewritten := regexp_replace(
                    handoff_def,
                    'SELECT p\.position\s+FROM bifrost_allocation\.workflow_pending AS p\s+WHERE p\.pool = p_pool AND p\.tenant = psk\.tenant AND p\.dispatch_key = psk\.key\s+AND p\.dispatch_stripe >= sr\.stripe_start AND p\.dispatch_stripe <= sr\.stripe_end\s+AND p\.dispatch_stripe >= 0\s+AND \(NOT rotate_keys OR p\.dispatch_key <> ''''\)\s+AND p\.dispatch_deadline > batch_now\s+ORDER BY p\.position\s+LIMIT 1',
                    'SELECT CASE WHEN NOT rotate_keys OR probe.position <= psk.last_turn THEN psk.last_turn ELSE coalesce((SELECT p2.position FROM bifrost_allocation.workflow_pending AS p2 WHERE p2.pool = p_pool AND p2.tenant = psk.tenant AND p2.dispatch_key = psk.key AND p2.dispatch_stripe >= sr.stripe_start AND p2.dispatch_stripe <= sr.stripe_end AND p2.dispatch_stripe >= 0 AND p2.dispatch_key <> '''' AND p2.dispatch_deadline > batch_now ORDER BY p2.position LIMIT 1), probe.position) END AS position FROM (SELECT p.position FROM bifrost_allocation.workflow_pending AS p WHERE p.pool = p_pool AND p.tenant = psk.tenant AND p.dispatch_key = psk.key AND p.dispatch_stripe >= sr.stripe_start AND p.dispatch_stripe <= sr.stripe_end AND p.dispatch_stripe >= 0 AND (NOT rotate_keys OR p.dispatch_key <> '''') AND p.dispatch_deadline > batch_now ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position LIMIT 1) AS probe');
                IF rewritten = handoff_def THEN
                    RAISE EXCEPTION 'handoff_relaxed_shard_batch does not have the expected eligible_keys head probe.';
                END IF;
                EXECUTE rewritten;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 31,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
