using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Takes key-turn locks in one global order, so dispatch transactions cannot deadlock on them.
/// </summary>
/// <remarks>
/// <para>
/// A key turn (<c>workflow_key_turn</c>) must exist while its key has pending rows: dispatch grants only keys that
/// have a turn. Admission adds pending rows and then creates the turn under the key's transaction-scoped advisory
/// lock. Retirement deletes the turn of a key it emptied, under the same lock, in a statement that starts after the
/// lock is held, so it sees every committed change to the key. The lock is held to commit.
/// </para>
/// <para>
/// Each statement took its keys' locks in sorted order, but a transaction can run several such statements: a relaxed
/// handoff deletes pending rows in its own grant and again in the grants that steal from other shards. Two handoffs
/// could therefore take two keys' locks in opposite orders. PostgreSQL aborted one of them as a deadlock after
/// <c>deadlock_timeout</c>, and a 20,000-job <c>KeyedRelaxed</c> drain fell from about 12,500 to about 7,500 jobs/s
/// in roughly one run in six. Migration 23 bounded the handoff's steal with a 25 ms <c>lock_timeout</c>, which breaks
/// that cycle but rolls the steal back, and leaves the same cycle open on every other path that retires keys in more
/// than one statement, such as a grant that runs its own stripes and then steals.
/// </para>
/// <para>
/// <c>claim_turn_locks</c> now takes every turn lock. A transaction waits for a lock only when its id is higher than
/// every turn lock it already holds; the highest id is kept in <c>bifrost.turn_lock_high</c>, tagged with the
/// transaction id. A wait cycle would need some transaction to wait for a lower id than one it holds, so there is
/// none. A lower id is only tried. Admission still waits for it, because a key with pending rows must have its turn.
/// Retirement skips the key instead and leaves the turn in place. Such a turn has no pending rows; it costs one index
/// probe in dispatch, and a later retirement or the empty-pool sweep removes it. This happens only when a transaction
/// retires keys out of order while another transaction holds one of them.
/// </para>
/// <para>
/// The empty-pool sweep at the end of <c>grant_relaxed_shard_batch</c> deleted idle turns without any lock. When an
/// admission was adding a row to an idle key, the sweep could not see the uncommitted row and deleted the turn the
/// admission had kept, which left that key's pending work without a turn. The sweep now only tries each lock and
/// skips a key whose lock is held. The replaced function keeps the <c>enable_seqscan = off</c> setting of migration
/// 24.
/// </para>
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000025_OrderedKeyTurnLocks")]
internal sealed class OrderedKeyTurnLocks : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_allocation.turn_lock_id(p_pool text, p_tenant text, p_key text)
            RETURNS bigint
            LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
                SELECT hashtext(p_pool || ':' || p_tenant || ':' || p_key)::bigint
            $$;

            CREATE FUNCTION bifrost_allocation.claim_turn_locks(p_locks bigint[], p_mode text)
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
                    IF p_mode <> 'sweep' AND (high IS NULL OR lock_id > high) THEN
                        PERFORM pg_advisory_xact_lock(lock_id);
                    ELSIF NOT pg_try_advisory_xact_lock(lock_id) THEN
                        IF p_mode <> 'seed' THEN
                            CONTINUE;
                        END IF;
                        PERFORM pg_advisory_xact_lock(lock_id);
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

            CREATE OR REPLACE FUNCTION bifrost_allocation.seed_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM bifrost_allocation.claim_turn_locks(
                    ARRAY(
                        SELECT DISTINCT bifrost_allocation.turn_lock_id(i.pool, i.tenant, i.dispatch_key)
                        FROM inserted AS i
                        WHERE i.dispatch_stripe >= 0),
                    'seed');

                INSERT INTO bifrost_allocation.workflow_key_turn (pool, tenant, key, last_turn)
                SELECT DISTINCT pool, tenant, dispatch_key, 0
                FROM inserted
                WHERE dispatch_stripe >= 0
                ON CONFLICT (pool, tenant, key) DO NOTHING;

                INSERT INTO bifrost_allocation.pool_shard_key (pool, shard, tenant, key, active_count, last_turn)
                SELECT DISTINCT ps.pool, ps.shard, k.tenant, k.dispatch_key, 0, 0
                FROM (
                    SELECT DISTINCT pool, tenant, dispatch_key
                    FROM inserted
                    WHERE dispatch_stripe >= 0
                ) AS k
                JOIN bifrost_allocation.pool_shard AS ps ON ps.pool = k.pool
                ON CONFLICT (pool, shard, tenant, key) DO NOTHING;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.retire_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE
                claimed bigint[];
            BEGIN
                claimed := bifrost_allocation.claim_turn_locks(
                    ARRAY(
                        SELECT DISTINCT bifrost_allocation.turn_lock_id(d.pool, d.tenant, d.dispatch_key)
                        FROM deleted AS d
                        WHERE d.dispatch_stripe >= 0),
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
                idle_locks bigint[];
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

                SELECT array_agg(bifrost_allocation.turn_lock_id(t.pool, t.tenant, t.key))
                INTO idle_locks
                FROM bifrost_allocation.workflow_key_turn AS t
                WHERE t.pool = p_pool
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                      WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                        AND p.dispatch_stripe >= 0);

                IF idle_locks IS NOT NULL THEN
                    idle_locks := bifrost_allocation.claim_turn_locks(idle_locks, 'sweep');
                    DELETE FROM bifrost_allocation.workflow_key_turn AS t
                    WHERE t.pool = p_pool
                      AND bifrost_allocation.turn_lock_id(t.pool, t.tenant, t.key) = ANY(idle_locks)
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                          WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                            AND p.dispatch_stripe >= 0);
                END IF;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 25, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
