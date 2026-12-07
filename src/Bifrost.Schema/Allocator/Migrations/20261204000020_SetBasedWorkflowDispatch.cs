using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000020_SetBasedWorkflowDispatch")]
internal sealed class SetBasedWorkflowDispatch : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)

    {
        migrationBuilder.AddColumn<long>(
            name: "dispatch_rank", schema: "strategos_allocation", table: "workflow_pending",
            type: "bigint", nullable: true);

        migrationBuilder.Sql("""
            DROP TRIGGER IF EXISTS seed_key_turn ON strategos_allocation.workflow_pending;
            DROP TRIGGER IF EXISTS retire_key_turn ON strategos_allocation.workflow_pending;
            DROP FUNCTION IF EXISTS strategos_allocation.seed_key_turn();
            DROP FUNCTION IF EXISTS strategos_allocation.retire_key_turn();
            DROP INDEX IF EXISTS strategos_allocation.dispatch_stripe_rank;

            CREATE FUNCTION strategos_allocation.workflow_stripe(pos bigint, stripes integer) RETURNS integer
            IMMUTABLE STRICT LANGUAGE plpgsql AS $$
            DECLARE h bit(64);
            BEGIN
                IF stripes <= 1 THEN RETURN 0; END IF;
                h := pos::bit(64);
                h := strategos_allocation.dispatch_multiply(h # (h >> 30), 13787848793156543929);
                h := strategos_allocation.dispatch_multiply(h # (h >> 27), 10723151780598845931);
                RETURN ((h # (h >> 31))::bigint & (stripes - 1))::integer;
            END
            $$;

            UPDATE strategos_allocation.workflow_pending AS p
            SET dispatch_key = coalesce(p.dispatch_key, coalesce(i.fairness_key, '')),
                dispatch_stripe = strategos_allocation.workflow_stripe(p.position, pool.relaxed_stripes),
                dispatch_rank = coalesce(p.virtual_time, -p.priority::bigint),
                dispatch_scope = coalesce(p.dispatch_scope, i.scope),
                dispatch_generation = coalesce(p.dispatch_generation, i.generation),
                dispatch_deadline = coalesce(p.dispatch_deadline, i.deadline)
            FROM strategos_allocation.intent AS i
            JOIN strategos_allocation.pool AS pool ON pool.pool = i.pool
            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id;

            UPDATE strategos_allocation.workflow_key_turn
            SET last_turn = coalesce(last_turn, 0)
            WHERE last_turn IS NULL;

            INSERT INTO strategos_allocation.workflow_key_turn (pool, tenant, key, last_turn)
            SELECT p.pool, p.tenant, p.dispatch_key, coalesce(max(p.key_turn), 0)
            FROM strategos_allocation.workflow_pending AS p
            GROUP BY p.pool, p.tenant, p.dispatch_key
            ON CONFLICT (pool, tenant, key) DO UPDATE
                SET last_turn = greatest(strategos_allocation.workflow_key_turn.last_turn, EXCLUDED.last_turn);
            """);

        migrationBuilder.AlterColumn<long>(
            name: "last_turn", schema: "strategos_allocation", table: "workflow_key_turn",
            type: "bigint", nullable: false,
            oldClrType: typeof(long), oldType: "bigint", oldNullable: true);

        migrationBuilder.AddCheckConstraint(
            name: "workflow_key_turn_last_turn_check", schema: "strategos_allocation", table: "workflow_key_turn",
            sql: "(last_turn >= 0)");

        migrationBuilder.AlterColumn<string>(
            name: "dispatch_key", schema: "strategos_allocation", table: "workflow_pending",
            type: "text", nullable: false, collation: "C",
            oldClrType: typeof(string), oldType: "text", oldNullable: true, oldCollation: "C");

        migrationBuilder.AlterColumn<int>(
            name: "dispatch_stripe", schema: "strategos_allocation", table: "workflow_pending",
            type: "integer", nullable: false,
            oldClrType: typeof(int), oldType: "integer", oldNullable: true);

        migrationBuilder.AlterColumn<long>(
            name: "dispatch_rank", schema: "strategos_allocation", table: "workflow_pending",
            type: "bigint", nullable: false,
            oldClrType: typeof(long), oldType: "bigint", oldNullable: true);

        migrationBuilder.AlterColumn<string>(
            name: "dispatch_scope", schema: "strategos_allocation", table: "workflow_pending",
            type: "text", nullable: false, collation: "C",
            oldClrType: typeof(string), oldType: "text", oldNullable: true, oldCollation: "C");

        migrationBuilder.AlterColumn<long>(
            name: "dispatch_generation", schema: "strategos_allocation", table: "workflow_pending",
            type: "bigint", nullable: false,
            oldClrType: typeof(long), oldType: "bigint", oldNullable: true);

        migrationBuilder.AlterColumn<DateTime>(
            name: "dispatch_deadline", schema: "strategos_allocation", table: "workflow_pending",
            type: "timestamp with time zone", nullable: false,
            oldClrType: typeof(DateTime), oldType: "timestamp with time zone", oldNullable: true);

        migrationBuilder.DropIndex(
            name: "workflow_pending_pool_order", schema: "strategos_allocation", table: "workflow_pending");

        migrationBuilder.CreateIndex(
            name: "workflow_pending_fifo", schema: "strategos_allocation", table: "workflow_pending",
            columns: ["pool", "position"]);

        migrationBuilder.CreateIndex(
            name: "workflow_pending_pool_rank", schema: "strategos_allocation", table: "workflow_pending",
            columns: ["pool", "dispatch_rank", "position"]);

        migrationBuilder.CreateIndex(
            name: "workflow_pending_lane_stripe_rank", schema: "strategos_allocation", table: "workflow_pending",
            columns: ["pool", "tenant", "dispatch_key", "dispatch_stripe", "dispatch_rank", "position"]);

        migrationBuilder.Sql("""
            CREATE FUNCTION strategos_allocation.prepare_workflow_pending() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE pool_stripes integer;
            BEGIN
                IF NEW.dispatch_scope IS NOT NULL AND NEW.dispatch_key IS NOT NULL AND NEW.dispatch_generation IS NOT NULL AND NEW.dispatch_deadline IS NOT NULL THEN
                    IF NEW.dispatch_rank IS NULL THEN
                        NEW.dispatch_rank := coalesce(NEW.virtual_time, -NEW.priority::bigint);
                    END IF;
                    IF NEW.dispatch_stripe IS NULL THEN
                        NEW.dispatch_stripe := 0;
                    ELSIF NEW.dispatch_stripe < 0 THEN
                        NEW.dispatch_stripe := strategos_allocation.workflow_stripe(NEW.position, -NEW.dispatch_stripe);
                    END IF;
                    RETURN NEW;
                END IF;
                SELECT coalesce(i.fairness_key, ''), p.relaxed_stripes, i.scope, i.generation, i.deadline
                    INTO STRICT NEW.dispatch_key, pool_stripes, NEW.dispatch_scope, NEW.dispatch_generation, NEW.dispatch_deadline
                FROM strategos_allocation.intent AS i
                JOIN strategos_allocation.pool AS p ON p.pool = NEW.pool
                WHERE i.tenant = NEW.tenant AND i.invocation_id = NEW.invocation_id;
                NEW.dispatch_rank := coalesce(NEW.virtual_time, -NEW.priority::bigint);
                NEW.dispatch_stripe := strategos_allocation.workflow_stripe(NEW.position, pool_stripes);
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER prepare_workflow_pending BEFORE INSERT ON strategos_allocation.workflow_pending
                FOR EACH ROW EXECUTE FUNCTION strategos_allocation.prepare_workflow_pending();

            CREATE FUNCTION strategos_allocation.sync_workflow_pending_rank() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                NEW.dispatch_rank := coalesce(NEW.virtual_time, -NEW.priority::bigint);
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER sync_workflow_pending_rank BEFORE UPDATE OF priority, virtual_time ON strategos_allocation.workflow_pending
                FOR EACH ROW EXECUTE FUNCTION strategos_allocation.sync_workflow_pending_rank();

            CREATE FUNCTION strategos_allocation.seed_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO strategos_allocation.workflow_key_turn (pool, tenant, key, last_turn)
                SELECT DISTINCT pool, tenant, dispatch_key, 0
                FROM inserted
                ON CONFLICT (pool, tenant, key) DO NOTHING;
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER seed_workflow_turn AFTER INSERT ON strategos_allocation.workflow_pending
                REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT EXECUTE FUNCTION strategos_allocation.seed_workflow_turn();

            CREATE FUNCTION strategos_allocation.retire_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                DELETE FROM strategos_allocation.workflow_key_turn AS t
                USING (SELECT DISTINCT pool, tenant, dispatch_key FROM deleted) AS d
                WHERE t.pool = d.pool AND t.tenant = d.tenant AND t.key = d.dispatch_key
                    AND NOT EXISTS (
                        SELECT 1 FROM strategos_allocation.workflow_pending AS p
                        WHERE p.pool = d.pool AND p.tenant = d.tenant AND p.dispatch_key = d.dispatch_key);
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER retire_workflow_turn AFTER DELETE ON strategos_allocation.workflow_pending
                REFERENCING OLD TABLE AS deleted FOR EACH STATEMENT EXECUTE FUNCTION strategos_allocation.retire_workflow_turn();

            DROP TRIGGER log_admitted_work ON strategos_allocation.intent;
            DROP TRIGGER log_inserted_work ON strategos_allocation.intent;
            DROP TRIGGER log_work_attempt ON strategos_allocation.attempt_event;
            DROP TRIGGER log_work_outcome ON strategos_allocation.outcome;

            CREATE OR REPLACE FUNCTION strategos_allocation.log_admitted_work() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO strategos_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                    jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                    true
                FROM new_rows AS n
                JOIN old_rows AS o USING (tenant, invocation_id)
                WHERE o.work_id IS NULL AND n.work_id IS NOT NULL;
                RETURN NULL;
            END
            $$;

            CREATE FUNCTION strategos_allocation.log_inserted_work() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO strategos_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                    jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                    true
                FROM new_rows AS n
                WHERE n.work_id IS NOT NULL;
                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION strategos_allocation.log_work_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO strategos_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                SELECT n.tenant, n.work_id,
                    coalesce(prev.revision, 0) + row_number() OVER (PARTITION BY n.tenant, n.work_id ORDER BY n.sequence),
                    CASE n.kind WHEN 1 THEN 'lease-granted' ELSE 'lease-expired' END,
                    n.recorded_at,
                    CASE
                        WHEN prev.snapshot->>'terminal' = 'true' THEN
                            (coalesce(prev.snapshot, '{}'::jsonb) || jsonb_build_object('attempts', n.attempt))
                            || jsonb_build_object('state', prev.snapshot->'state', 'eligible', NULL)
                        ELSE
                            coalesce(prev.snapshot, '{}'::jsonb) || jsonb_build_object('attempts', n.attempt)
                    END,
                    coalesce(prev.from_admission, false)
                FROM (SELECT * FROM new_rows WHERE kind IN (1, 2)) AS n
                LEFT JOIN LATERAL (
                    SELECT h.revision, h.snapshot, h.from_admission
                    FROM strategos_allocation.work_history AS h
                    WHERE h.tenant = n.tenant AND h.work_id = n.work_id
                    ORDER BY h.revision DESC
                    LIMIT 1
                ) AS prev ON true
                ORDER BY n.tenant, n.work_id, n.sequence;
                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION strategos_allocation.log_work_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO strategos_allocation.work_history
                    (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission, decision_id, actor, evidence)
                SELECT n.tenant, n.work_id,
                    coalesce(prev.revision, 0) + row_number() OVER (PARTITION BY n.tenant, n.work_id ORDER BY n.revision),
                    'outcome', n.recorded_at,
                    CASE
                        WHEN (n.lease_id IS NOT NULL AND n.outcome_kind = 2 AND n.reason IS DISTINCT FROM 'DeadlineElapsed')
                             AND base.snap->>'failures' IS NOT NULL AND NOT (base.snap ? 'launch')
                        THEN base.snap || jsonb_build_object('failures', (base.snap->>'failures')::bigint + 1)
                        ELSE base.snap
                    END,
                    coalesce(prev.from_admission, false),
                    n.decision_id, n.actor, n.decision_reason
                FROM new_rows AS n
                LEFT JOIN LATERAL (
                    SELECT h.revision, h.snapshot, h.from_admission
                    FROM strategos_allocation.work_history AS h
                    WHERE h.tenant = n.tenant AND h.work_id = n.work_id
                    ORDER BY h.revision DESC
                    LIMIT 1
                ) AS prev ON true
                CROSS JOIN LATERAL (
                    SELECT coalesce(prev.snapshot, '{}'::jsonb) || jsonb_build_object(
                        'state', CASE n.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
                            WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
                        'terminal', true, 'eligible', NULL,
                        'failureCode', CASE WHEN n.outcome_kind = 2 THEN
                            CASE WHEN n.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END) AS snap
                ) AS base
                ORDER BY n.tenant, n.work_id, n.revision;
                RETURN NULL;
            END
            $$;

            CREATE TRIGGER log_admitted_work AFTER UPDATE ON strategos_allocation.intent
                REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION strategos_allocation.log_admitted_work();

            CREATE TRIGGER log_inserted_work AFTER INSERT ON strategos_allocation.intent
                REFERENCING NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION strategos_allocation.log_inserted_work();

            CREATE TRIGGER log_work_attempt AFTER INSERT ON strategos_allocation.attempt_event
                REFERENCING NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION strategos_allocation.log_work_attempt();

            CREATE TRIGGER log_work_outcome AFTER INSERT ON strategos_allocation.outcome
                REFERENCING NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION strategos_allocation.log_work_outcome();

            CREATE FUNCTION strategos_allocation.workflow_relaxed_draw_slow(
                seed_pos bigint,
                stripes integer,
                OUT a integer,
                OUT b integer,
                OUT origin integer)
            IMMUTABLE STRICT LANGUAGE plpgsql AS $$
            DECLARE
                low32 bigint := (seed_pos # (seed_pos >> 32)) & 4294967295;
                seed32 bigint := CASE WHEN low32 >= 2147483648 THEN low32 - 4294967296 ELSE low32 END;
                subtraction bigint := CASE WHEN seed32 = -2147483648 THEN 2147483647 ELSE abs(seed32) END;
                arr bigint[] := array_fill(0::bigint, ARRAY[56]);
                mj bigint := 161803398 - subtraction;
                mk bigint := 1;
                ii integer;
                diff bigint;
                r bigint;
            BEGIN
                arr[55] := mj;
                FOR i IN 1..54 LOOP
                    ii := (21 * i) % 55;
                    arr[ii] := mk;
                    mk := ((mj - mk + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                    IF mk < 0 THEN
                        mk := ((mk + 2147483647 + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                    END IF;
                    mj := arr[ii];
                END LOOP;
                FOR k IN 1..4 LOOP
                    FOR i IN 1..55 LOOP
                        diff := ((arr[i] - arr[1 + (i + 30) % 55] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                        IF diff < 0 THEN
                            diff := ((diff + 2147483647 + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                        END IF;
                        arr[i] := diff;
                    END LOOP;
                END LOOP;
                r := ((arr[1] - arr[22] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                IF r = 2147483647 THEN r := r - 1; END IF;
                IF r < 0 THEN r := r + 2147483647; END IF;
                a := trunc((r::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer;
                r := ((arr[2] - arr[23] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                IF r = 2147483647 THEN r := r - 1; END IF;
                IF r < 0 THEN r := r + 2147483647; END IF;
                b := trunc((r::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer;
                r := ((arr[3] - arr[24] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                IF r = 2147483647 THEN r := r - 1; END IF;
                IF r < 0 THEN r := r + 2147483647; END IF;
                origin := trunc((r::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer;
            END
            $$;

            CREATE FUNCTION strategos_allocation.workflow_relaxed_draw(seed_pos bigint, stripes integer)
            RETURNS TABLE(a integer, b integer, origin integer)
            IMMUTABLE STRICT LANGUAGE sql AS $$
                SELECT trunc((((1559595546 + seed_pos * 1121899819) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer,
                       trunc((((1755192844 + seed_pos * 630111683) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer,
                       trunc((((1649316166 + seed_pos * 1501065279) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer
                WHERE seed_pos BETWEEN 0 AND 161803398
                UNION ALL
                SELECT s.a, s.b, s.origin
                FROM strategos_allocation.workflow_relaxed_draw_slow(seed_pos, stripes) AS s
                WHERE seed_pos > 161803398
            $$;

            CREATE FUNCTION strategos_allocation.grant_workflow_batch(
                p_pool text,
                p_wanted integer,
                p_pool_cap integer,
                p_tenant_cap integer,
                p_key_cap integer,
                p_key_pending integer,
                p_ordering text,
                p_relaxed_version integer,
                p_relaxed_sizing integer,
                p_relaxed_explicit boolean,
                p_relaxed_stripes integer,
                p_retention interval,
                p_max_window interval,
                p_claim boolean,
                p_lease_duration interval,
                p_skip_precheck boolean DEFAULT false)
            RETURNS TABLE(
                tenant text,
                invocation_id uuid,
                work_id uuid,
                admitted_at timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql AS $$
            DECLARE
                rotation strategos_allocation.pool%ROWTYPE;
                prior_tenant text;
                prior_position bigint;
                active_total integer;
                room integer;
                batch_now timestamptz := clock_timestamp();
                is_fifo boolean := (p_ordering = 'fifo:1');
                is_pool_wide boolean := (p_ordering LIKE '%:1' AND p_ordering <> 'fifo:1');
                rotate_keys boolean := (p_key_cap > 0 AND p_ordering <> 'fifo:1' AND p_ordering NOT LIKE '%:1');
                is_relaxed boolean := (p_relaxed_version = 1);
                unconstrained boolean;
                picked_tenant text;
                picked_lane text;
                cand_invocation uuid;
                cand_position bigint;
                cand_scope text;
                cand_generation bigint;
                draw_a integer;
                draw_b integer;
                draw_origin integer;
                kt_tenants text[] := '{}';
                kt_lanes text[] := '{}';
                kt_turns bigint[] := '{}';
                kt_t_busy integer[] := '{}';
                kt_k_busy integer[] := '{}';
                kt_empty boolean[] := '{}';
                kt_count integer := 0;
                best_idx integer;
                best_wrap integer;
                cur_wrap integer;
                new_turn bigint;
                prefix_len integer;
                all_candidates_valid boolean;
                busy_tenants text[] := '{}';
                busy_lanes text[] := '{}';
                tenants text[] := '{}';
                lanes text[] := '{}';
                visits uuid[] := '{}';
                positions bigint[] := '{}';
                scopes text[] := '{}';
                generations bigint[] := '{}';
                turns bigint[] := '{}';
                rows_written integer;
            BEGIN
                IF p_wanted < 1 OR p_pool_cap < 1 OR p_tenant_cap < 1 OR (p_claim AND p_lease_duration <= interval '0') THEN
                    RAISE EXCEPTION 'Invalid workflow grant batch bounds.';
                END IF;

                IF NOT p_skip_precheck THEN
                    SELECT p.* INTO rotation
                    FROM strategos_allocation.pool AS p
                    WHERE p.pool = p_pool
                      AND coalesce(p.virtual_policy, '') = p_ordering
                      AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) =
                          (p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit, p_relaxed_stripes)
                      AND coalesce(p.fairness_pending, 0) = p_key_pending
                      AND coalesce(p.fairness_concurrency, 0) = p_key_cap;
                    IF NOT FOUND THEN
                        RAISE EXCEPTION 'The physical pool is configured with a different priority topology.';
                    END IF;

                    IF (SELECT count(*) FROM (
                            SELECT 1 FROM strategos_allocation.intent AS i
                            WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL
                            LIMIT p_pool_cap) AS open_rows) >= p_pool_cap THEN
                        RETURN;
                    END IF;
                END IF;

                SELECT p.* INTO rotation
                FROM strategos_allocation.pool AS p
                WHERE p.pool = p_pool
                  AND coalesce(p.virtual_policy, '') = p_ordering
                  AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) =
                      (p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit, p_relaxed_stripes)
                  AND coalesce(p.fairness_pending, 0) = p_key_pending
                  AND coalesce(p.fairness_concurrency, 0) = p_key_cap
                FOR UPDATE;
                IF NOT FOUND THEN
                    RAISE EXCEPTION 'The physical pool is configured with a different priority topology.';
                END IF;

                prior_tenant := rotation.last_workflow_tenant;
                prior_position := rotation.last_workflow_position;

                SELECT coalesce(array_agg(i.tenant), '{}'), coalesce(array_agg(coalesce(i.fairness_key, '')), '{}')
                INTO busy_tenants, busy_lanes
                FROM strategos_allocation.intent AS i
                WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL;
                active_total := cardinality(busy_tenants);
                room := least(p_wanted, p_pool_cap - active_total);
                IF room <= 0 THEN RETURN; END IF;

                IF (is_fifo OR is_pool_wide)
                   AND active_total + room <= p_tenant_cap
                   AND (p_key_cap = 0 OR active_total + room <= p_key_cap) THEN
                    IF is_fifo THEN
                        WITH front AS MATERIALIZED (
                            SELECT p.tenant, p.dispatch_key AS lane_key, p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_deadline AS deadline,
                                   row_number() OVER (ORDER BY p.position) AS ord
                            FROM strategos_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool
                            ORDER BY p.position
                            LIMIT room
                        ), valid_check AS MATERIALIZED (
                            SELECT coalesce(bool_and(
                                f.deadline > batch_now
                                AND EXISTS (
                                    SELECT 1 FROM strategos_allocation.generation AS g
                                    WHERE g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation)
                                AND EXISTS (
                                    SELECT 1 FROM strategos_allocation.intent AS i
                                    WHERE i.tenant = f.tenant AND i.invocation_id = f.invocation_id AND i.work_id IS NULL
                                      AND i.deadline > batch_now
                                      AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                                      AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL)))), true) AS all_ok
                            FROM front AS f
                        ), locked AS MATERIALIZED (
                            SELECT f.tenant, f.lane_key, f.invocation_id, f.position, f.ord
                            FROM front AS f
                            CROSS JOIN valid_check AS vc
                            JOIN strategos_allocation.generation AS g
                              ON g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation
                            JOIN strategos_allocation.intent AS i
                              ON i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                            JOIN strategos_allocation.workflow_pending AS p
                              ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                            WHERE vc.all_ok AND p.pool = p_pool
                            ORDER BY f.ord
                            FOR SHARE OF g SKIP LOCKED
                            FOR UPDATE OF i, p SKIP LOCKED
                        ), cutoff AS (
                            SELECT coalesce(min(f.ord) FILTER (WHERE l.ord IS NULL), (SELECT count(*) + 1 FROM front)) - 1 AS max_ord
                            FROM front AS f
                            LEFT JOIN locked AS l ON l.ord = f.ord
                        )
                        SELECT CASE WHEN vc.all_ok THEN coalesce(array_agg(l.tenant ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}') END,
                               coalesce(array_agg(l.lane_key ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.invocation_id ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.position ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}')
                        INTO tenants, lanes, visits, positions
                        FROM valid_check AS vc
                        CROSS JOIN cutoff AS c
                        LEFT JOIN locked AS l ON true
                        GROUP BY vc.all_ok, c.max_ord;
                    ELSE
                        WITH front AS MATERIALIZED (
                            SELECT p.tenant, p.dispatch_key AS lane_key, p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_deadline AS deadline,
                                   row_number() OVER (ORDER BY p.dispatch_rank, p.position) AS ord
                            FROM strategos_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool
                            ORDER BY p.dispatch_rank, p.position
                            LIMIT room
                        ), valid_check AS MATERIALIZED (
                            SELECT coalesce(bool_and(
                                f.deadline > batch_now
                                AND EXISTS (
                                    SELECT 1 FROM strategos_allocation.generation AS g
                                    WHERE g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation)
                                AND EXISTS (
                                    SELECT 1 FROM strategos_allocation.intent AS i
                                    WHERE i.tenant = f.tenant AND i.invocation_id = f.invocation_id AND i.work_id IS NULL
                                      AND i.deadline > batch_now
                                      AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                                      AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL)))), true) AS all_ok
                            FROM front AS f
                        ), locked AS MATERIALIZED (
                            SELECT f.tenant, f.lane_key, f.invocation_id, f.position, f.ord
                            FROM front AS f
                            CROSS JOIN valid_check AS vc
                            JOIN strategos_allocation.generation AS g
                              ON g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation
                            JOIN strategos_allocation.intent AS i
                              ON i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                            JOIN strategos_allocation.workflow_pending AS p
                              ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                            WHERE vc.all_ok AND p.pool = p_pool
                            ORDER BY f.ord
                            FOR SHARE OF g SKIP LOCKED
                            FOR UPDATE OF i, p SKIP LOCKED
                        ), cutoff AS (
                            SELECT coalesce(min(f.ord) FILTER (WHERE l.ord IS NULL), (SELECT count(*) + 1 FROM front)) - 1 AS max_ord
                            FROM front AS f
                            LEFT JOIN locked AS l ON l.ord = f.ord
                        )
                        SELECT CASE WHEN vc.all_ok THEN coalesce(array_agg(l.tenant ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}') END,
                               coalesce(array_agg(l.lane_key ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.invocation_id ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.position ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}')
                        INTO tenants, lanes, visits, positions
                        FROM valid_check AS vc
                        CROSS JOIN cutoff AS c
                        LEFT JOIN locked AS l ON true
                        GROUP BY vc.all_ok, c.max_ord;
                    END IF;

                    IF tenants IS NOT NULL THEN
                        IF cardinality(visits) = 0 THEN RETURN; END IF;
                        turns := array_fill(0::bigint, ARRAY[cardinality(visits)]);
                        prior_tenant := tenants[cardinality(tenants)];
                        prior_position := positions[cardinality(positions)];
                        room := 0;
                    ELSE
                        tenants := '{}';
                        lanes := '{}';
                        visits := '{}';
                        positions := '{}';
                    END IF;
                END IF;

                IF room > 0 AND NOT is_fifo AND NOT is_pool_wide THEN
                    IF (SELECT count(*) FROM (
                            SELECT 1 FROM strategos_allocation.workflow_key_turn AS t
                            WHERE t.pool = p_pool LIMIT 257) AS tc) <= 256 THEN
                        SELECT coalesce(array_agg(q.tenant ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.lane_key ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.init_turn ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.t_cnt ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.k_cnt ORDER BY q.ord), '{}')
                        INTO kt_tenants, kt_lanes, kt_turns, kt_t_busy, kt_k_busy
                        FROM (
                            SELECT t.tenant,
                                   t.key AS lane_key,
                                   CASE WHEN rotate_keys THEN greatest(h.position, t.last_turn) ELSE 0::bigint END AS init_turn,
                                   coalesce(bt.t_cnt, 0)::integer AS t_cnt,
                                   coalesce(bk.k_cnt, 0)::integer AS k_cnt,
                                   row_number() OVER (ORDER BY t.tenant COLLATE "C", t.key COLLATE "C") AS ord
                            FROM strategos_allocation.workflow_key_turn AS t
                            CROSS JOIN LATERAL (
                                SELECT p.position
                                FROM strategos_allocation.workflow_pending AS p
                                WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                                ORDER BY p.position
                                LIMIT 1
                            ) AS h
                            LEFT JOIN (
                                SELECT b.tn, count(*) AS t_cnt
                                FROM unnest(busy_tenants) AS b(tn)
                                GROUP BY b.tn
                            ) AS bt ON bt.tn = t.tenant
                            LEFT JOIN (
                                SELECT b.tn, b.ln, count(*) AS k_cnt
                                FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln)
                                GROUP BY b.tn, b.ln
                            ) AS bk ON bk.tn = t.tenant AND bk.ln = t.key
                            WHERE t.pool = p_pool
                        ) AS q;
                        kt_count := cardinality(kt_tenants);
                        IF kt_count = 0 THEN RETURN; END IF;
                        kt_empty := array_fill(false, ARRAY[kt_count]);
                    END IF;

                    FOR slot IN 1..room LOOP
                        IF is_relaxed AND p_relaxed_stripes > 1 THEN
                            IF prior_position BETWEEN 0 AND 161803398 THEN
                                draw_a := trunc((((1559595546 + prior_position * 1121899819) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_b := trunc((((1755192844 + prior_position * 630111683) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_origin := trunc((((1649316166 + prior_position * 1501065279) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                            ELSE
                                SELECT s.a, s.b, s.origin INTO STRICT draw_a, draw_b, draw_origin
                                FROM strategos_allocation.workflow_relaxed_draw_slow(prior_position, p_relaxed_stripes) AS s;
                            END IF;
                        END IF;

                        IF kt_count > 0 THEN
                            LOOP
                                best_idx := 0;
                                best_wrap := 2;
                                FOR idx IN 1..kt_count LOOP
                                    IF NOT kt_empty[idx]
                                       AND kt_t_busy[idx] < p_tenant_cap
                                       AND (NOT rotate_keys OR kt_k_busy[idx] < p_key_cap) THEN
                                        cur_wrap := CASE
                                            WHEN prior_tenant IS NULL OR (kt_tenants[idx] COLLATE "C") > (prior_tenant COLLATE "C") THEN 0
                                            ELSE 1
                                        END;
                                        IF best_idx = 0 OR cur_wrap < best_wrap THEN
                                            best_idx := idx;
                                            best_wrap := cur_wrap;
                                        ELSIF cur_wrap = best_wrap
                                              AND kt_tenants[idx] = kt_tenants[best_idx]
                                              AND kt_turns[idx] < kt_turns[best_idx] THEN
                                            best_idx := idx;
                                        END IF;
                                    END IF;
                                END LOOP;
                                EXIT WHEN best_idx = 0;

                                picked_tenant := kt_tenants[best_idx];
                                picked_lane := kt_lanes[best_idx];
                                IF is_relaxed AND p_relaxed_stripes > 1 THEN
                                    SELECT h.invocation_id, h.position, h.scope, h.generation
                                    INTO cand_invocation, cand_position, cand_scope, cand_generation
                                    FROM (
                                        (SELECT s.invocation_id, s.position, s.scope, s.generation
                                         FROM (
                                             (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                              FROM strategos_allocation.workflow_pending AS p
                                              WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_a
                                                AND NOT (p.invocation_id = ANY(visits))
                                              ORDER BY p.dispatch_rank, p.position
                                              LIMIT 1)
                                             UNION ALL
                                             (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                              FROM strategos_allocation.workflow_pending AS p
                                              WHERE draw_b <> draw_a
                                                AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                                AND NOT (p.invocation_id = ANY(visits))
                                              ORDER BY p.dispatch_rank, p.position
                                              LIMIT 1)
                                         ) AS s
                                         ORDER BY s.rank, s.position
                                         LIMIT 1)
                                        UNION ALL
                                        (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                         FROM strategos_allocation.workflow_pending AS p
                                         WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                           AND p.dispatch_stripe >= draw_origin AND NOT (p.invocation_id = ANY(visits))
                                         ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                         LIMIT 1)
                                        UNION ALL
                                        (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                         FROM strategos_allocation.workflow_pending AS p
                                         WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                           AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
                                         ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                         LIMIT 1)
                                        LIMIT 1
                                    ) AS h;
                                ELSE
                                    SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                    INTO cand_invocation, cand_position, cand_scope, cand_generation
                                    FROM strategos_allocation.workflow_pending AS p
                                    WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = 0
                                      AND NOT (p.invocation_id = ANY(visits))
                                    ORDER BY p.dispatch_rank, p.position
                                    LIMIT 1;
                                END IF;

                                IF FOUND THEN
                                    EXIT;
                                END IF;

                                kt_empty[best_idx] := true;
                            END LOOP;
                            EXIT WHEN best_idx = 0;

                            new_turn := CASE WHEN rotate_keys
                                THEN nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position'))
                                ELSE 0 END;
                            kt_turns[best_idx] := new_turn;
                            kt_k_busy[best_idx] := kt_k_busy[best_idx] + 1;
                            FOR idx IN REVERSE best_idx..1 LOOP
                                EXIT WHEN kt_tenants[idx] <> picked_tenant;
                                kt_t_busy[idx] := kt_t_busy[idx] + 1;
                            END LOOP;
                            FOR idx IN (best_idx + 1)..kt_count LOOP
                                EXIT WHEN kt_tenants[idx] <> picked_tenant;
                                kt_t_busy[idx] := kt_t_busy[idx] + 1;
                            END LOOP;
                        ELSE
                            unconstrained := (cardinality(busy_tenants) < p_tenant_cap)
                                AND (p_key_cap = 0 OR cardinality(busy_tenants) < p_key_cap);
                            IF rotate_keys THEN
                                SELECT t.tenant, t.key
                                INTO picked_tenant, picked_lane
                                FROM strategos_allocation.workflow_key_turn AS t
                                LEFT JOIN (
                                    SELECT b.tn, count(*) AS t_cnt
                                    FROM unnest(busy_tenants) AS b(tn)
                                    GROUP BY b.tn
                                ) AS bt ON bt.tn = t.tenant
                                LEFT JOIN (
                                    SELECT b.tn, b.ln, count(*) AS k_cnt
                                    FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln)
                                    GROUP BY b.tn, b.ln
                                ) AS bk ON bk.tn = t.tenant AND bk.ln = t.key
                                LEFT JOIN (
                                    SELECT b.tn, b.ln, max(b.tr) AS max_tr
                                    FROM unnest(tenants, lanes, turns) AS b(tn, ln, tr)
                                    GROUP BY b.tn, b.ln
                                ) AS r ON r.tn = t.tenant AND r.ln = t.key
                                CROSS JOIN LATERAL (
                                    SELECT p.position
                                    FROM strategos_allocation.workflow_pending AS p
                                    WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                                      AND (r.max_tr IS NULL OR NOT (p.invocation_id = ANY(visits)))
                                    ORDER BY p.position
                                    LIMIT 1
                                ) AS h
                                WHERE t.pool = p_pool
                                  AND (unconstrained OR (coalesce(bt.t_cnt, 0) < p_tenant_cap AND coalesce(bk.k_cnt, 0) < p_key_cap))
                                ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant > prior_tenant THEN 0 ELSE 1 END,
                                    t.tenant, greatest(h.position, coalesce(r.max_tr, t.last_turn))
                                LIMIT 1;
                            ELSE
                                SELECT t.tenant, t.key
                                INTO picked_tenant, picked_lane
                                FROM strategos_allocation.workflow_key_turn AS t
                                LEFT JOIN (
                                    SELECT b.tn, count(*) AS t_cnt
                                    FROM unnest(busy_tenants) AS b(tn)
                                    GROUP BY b.tn
                                ) AS bt ON bt.tn = t.tenant
                                WHERE t.pool = p_pool
                                  AND (unconstrained OR coalesce(bt.t_cnt, 0) < p_tenant_cap)
                                  AND EXISTS (
                                      SELECT 1 FROM strategos_allocation.workflow_pending AS p
                                      WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = ''
                                        AND NOT (p.invocation_id = ANY(visits)))
                                ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant > prior_tenant THEN 0 ELSE 1 END, t.tenant
                                LIMIT 1;
                            END IF;
                            EXIT WHEN NOT FOUND;

                            IF is_relaxed AND p_relaxed_stripes > 1 THEN
                                SELECT h.invocation_id, h.position, h.scope, h.generation
                                INTO cand_invocation, cand_position, cand_scope, cand_generation
                                FROM (
                                    (SELECT s.invocation_id, s.position, s.scope, s.generation
                                     FROM (
                                         (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                          FROM strategos_allocation.workflow_pending AS p
                                          WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_a
                                            AND NOT (p.invocation_id = ANY(visits))
                                          ORDER BY p.dispatch_rank, p.position
                                          LIMIT 1)
                                         UNION ALL
                                         (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                          FROM strategos_allocation.workflow_pending AS p
                                          WHERE draw_b <> draw_a
                                            AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                            AND NOT (p.invocation_id = ANY(visits))
                                          ORDER BY p.dispatch_rank, p.position
                                          LIMIT 1)
                                     ) AS s
                                     ORDER BY s.rank, s.position
                                     LIMIT 1)
                                    UNION ALL
                                    (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                     FROM strategos_allocation.workflow_pending AS p
                                     WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                       AND p.dispatch_stripe >= draw_origin AND NOT (p.invocation_id = ANY(visits))
                                     ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                     LIMIT 1)
                                    UNION ALL
                                    (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                     FROM strategos_allocation.workflow_pending AS p
                                     WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                       AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
                                     ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                     LIMIT 1)
                                    LIMIT 1
                                ) AS h;
                            ELSE
                                SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                INTO cand_invocation, cand_position, cand_scope, cand_generation
                                FROM strategos_allocation.workflow_pending AS p
                                WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = 0
                                  AND NOT (p.invocation_id = ANY(visits))
                                ORDER BY p.dispatch_rank, p.position
                                LIMIT 1;
                            END IF;
                            EXIT WHEN NOT FOUND;
                            new_turn := CASE WHEN rotate_keys
                                THEN nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position'))
                                ELSE 0 END;
                        END IF;

                        busy_tenants := array_append(busy_tenants, picked_tenant);
                        busy_lanes := array_append(busy_lanes, picked_lane);
                        tenants := array_append(tenants, picked_tenant);
                        lanes := array_append(lanes, picked_lane);
                        visits := array_append(visits, cand_invocation);
                        positions := array_append(positions, cand_position);
                        scopes := array_append(scopes, cand_scope);
                        generations := array_append(generations, cand_generation);
                        turns := array_append(turns, new_turn);
                        prior_tenant := picked_tenant;
                        prior_position := cand_position;
                    END LOOP;

                    IF cardinality(visits) = 0 THEN RETURN; END IF;

                    SELECT bool_and(
                        EXISTS (
                            SELECT 1 FROM strategos_allocation.generation AS g
                            WHERE g.tenant = s.tn AND g.scope = s.sc AND g.generation = s.gn)
                        AND EXISTS (
                            SELECT 1 FROM strategos_allocation.intent AS i
                            WHERE i.tenant = s.tn AND i.invocation_id = s.vid AND i.work_id IS NULL
                              AND i.deadline > batch_now
                              AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                              AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))))
                    INTO all_candidates_valid
                    FROM unnest(tenants, visits, scopes, generations) AS s(tn, vid, sc, gn);

                    IF all_candidates_valid THEN
                        SELECT coalesce(min(s.ord) FILTER (WHERE l.ord IS NULL), cardinality(visits) + 1) - 1
                        INTO prefix_len
                        FROM unnest(tenants, visits, scopes, generations) WITH ORDINALITY AS s(tn, vid, sc, gn, ord)
                        LEFT JOIN (
                            SELECT x.ord
                            FROM unnest(tenants, visits, scopes, generations) WITH ORDINALITY AS x(tn, vid, sc, gn, ord)
                            JOIN strategos_allocation.generation AS g
                              ON g.tenant = x.tn AND g.scope = x.sc AND g.generation = x.gn
                            JOIN strategos_allocation.intent AS i
                              ON i.tenant = g.tenant AND i.invocation_id = x.vid
                            JOIN strategos_allocation.workflow_pending AS p
                              ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                            WHERE p.pool = p_pool
                            ORDER BY x.ord
                            FOR SHARE OF g SKIP LOCKED
                            FOR UPDATE OF i, p SKIP LOCKED
                        ) AS l ON l.ord = s.ord;

                        IF prefix_len = 0 THEN RETURN; END IF;
                        IF prefix_len < cardinality(visits) THEN
                            tenants := tenants[1:prefix_len];
                            lanes := lanes[1:prefix_len];
                            visits := visits[1:prefix_len];
                            positions := positions[1:prefix_len];
                            turns := turns[1:prefix_len];
                            prior_tenant := tenants[prefix_len];
                            prior_position := positions[prefix_len];
                        END IF;
                        room := 0;
                    ELSE
                        prior_tenant := rotation.last_workflow_tenant;
                        prior_position := rotation.last_workflow_position;
                        SELECT coalesce(array_agg(i.tenant), '{}'), coalesce(array_agg(coalesce(i.fairness_key, '')), '{}')
                        INTO busy_tenants, busy_lanes
                        FROM strategos_allocation.intent AS i
                        WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL;
                        tenants := '{}';
                        lanes := '{}';
                        visits := '{}';
                        positions := '{}';
                        turns := '{}';
                    END IF;
                END IF;

                FOR slot IN 1..room LOOP
                    IF is_fifo OR is_pool_wide THEN
                        IF is_fifo THEN
                            SELECT p.tenant, p.dispatch_key, p.invocation_id, p.position, p.dispatch_scope, p.dispatch_generation
                            INTO picked_tenant, picked_lane, cand_invocation, cand_position, cand_scope, cand_generation
                            FROM strategos_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                              AND (SELECT count(*) FROM unnest(busy_tenants) AS b(tn) WHERE b.tn = p.tenant) < p_tenant_cap
                              AND (p_key_cap = 0 OR (SELECT count(*) FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln) WHERE b.tn = p.tenant AND b.ln = p.dispatch_key) < p_key_cap)
                            ORDER BY p.position
                            LIMIT 1;
                        ELSE
                            SELECT p.tenant, p.dispatch_key, p.invocation_id, p.position, p.dispatch_scope, p.dispatch_generation
                            INTO picked_tenant, picked_lane, cand_invocation, cand_position, cand_scope, cand_generation
                            FROM strategos_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                              AND (SELECT count(*) FROM unnest(busy_tenants) AS b(tn) WHERE b.tn = p.tenant) < p_tenant_cap
                              AND (p_key_cap = 0 OR (SELECT count(*) FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln) WHERE b.tn = p.tenant AND b.ln = p.dispatch_key) < p_key_cap)
                            ORDER BY p.dispatch_rank, p.position
                            LIMIT 1;
                        END IF;
                        EXIT WHEN NOT FOUND;
                    ELSE
                        SELECT t.tenant, t.key
                        INTO picked_tenant, picked_lane
                        FROM strategos_allocation.workflow_key_turn AS t
                        CROSS JOIN LATERAL (
                            SELECT p.position
                            FROM strategos_allocation.workflow_pending AS p
                            WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                              AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                            ORDER BY p.position
                            LIMIT 1
                        ) AS h
                        WHERE t.pool = p_pool
                          AND (SELECT count(*) FROM unnest(busy_tenants) AS b(tn) WHERE b.tn = t.tenant) < p_tenant_cap
                          AND (NOT rotate_keys OR (SELECT count(*) FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln) WHERE b.tn = t.tenant AND b.ln = t.key) < p_key_cap)
                        ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant > prior_tenant THEN 0 ELSE 1 END,
                            t.tenant,
                            CASE WHEN rotate_keys THEN greatest(h.position, coalesce(
                                (SELECT max(b.tr) FROM unnest(tenants, lanes, turns) AS b(tn, ln, tr) WHERE b.tn = t.tenant AND b.ln = t.key),
                                t.last_turn)) ELSE 0 END
                        LIMIT 1;
                        EXIT WHEN NOT FOUND;

                        IF is_relaxed AND p_relaxed_stripes > 1 THEN
                            IF prior_position BETWEEN 0 AND 161803398 THEN
                                draw_a := trunc((((1559595546 + prior_position * 1121899819) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_b := trunc((((1755192844 + prior_position * 630111683) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_origin := trunc((((1649316166 + prior_position * 1501065279) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                            ELSE
                                SELECT s.a, s.b, s.origin INTO STRICT draw_a, draw_b, draw_origin
                                FROM strategos_allocation.workflow_relaxed_draw_slow(prior_position, p_relaxed_stripes) AS s;
                            END IF;

                            SELECT h.invocation_id, h.position, h.scope, h.generation
                            INTO STRICT cand_invocation, cand_position, cand_scope, cand_generation
                            FROM (
                                (SELECT s.invocation_id, s.position, s.scope, s.generation
                                 FROM (
                                     (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                      FROM strategos_allocation.workflow_pending AS p
                                      WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_a
                                        AND NOT (p.invocation_id = ANY(visits))
                                        AND p.dispatch_deadline > batch_now
                                        AND EXISTS (
                                            SELECT 1 FROM strategos_allocation.generation AS g
                                            WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                        AND EXISTS (
                                            SELECT 1 FROM strategos_allocation.intent AS i
                                            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT 1)
                                     UNION ALL
                                     (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                      FROM strategos_allocation.workflow_pending AS p
                                      WHERE draw_b <> draw_a
                                        AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                        AND NOT (p.invocation_id = ANY(visits))
                                        AND p.dispatch_deadline > batch_now
                                        AND EXISTS (
                                            SELECT 1 FROM strategos_allocation.generation AS g
                                            WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                        AND EXISTS (
                                            SELECT 1 FROM strategos_allocation.intent AS i
                                            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT 1)
                                 ) AS s
                                 ORDER BY s.rank, s.position
                                 LIMIT 1)
                                UNION ALL
                                (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                 FROM strategos_allocation.workflow_pending AS p
                                 WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                   AND p.dispatch_stripe >= draw_origin AND NOT (p.invocation_id = ANY(visits))
                                   AND p.dispatch_deadline > batch_now
                                   AND EXISTS (
                                       SELECT 1 FROM strategos_allocation.generation AS g
                                       WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                   AND EXISTS (
                                       SELECT 1 FROM strategos_allocation.intent AS i
                                       WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                 LIMIT 1)
                                UNION ALL
                                (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                 FROM strategos_allocation.workflow_pending AS p
                                 WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                   AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
                                   AND p.dispatch_deadline > batch_now
                                   AND EXISTS (
                                       SELECT 1 FROM strategos_allocation.generation AS g
                                       WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                   AND EXISTS (
                                       SELECT 1 FROM strategos_allocation.intent AS i
                                       WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                 LIMIT 1)
                                LIMIT 1
                            ) AS h;
                        ELSE
                            SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                            INTO STRICT cand_invocation, cand_position, cand_scope, cand_generation
                            FROM strategos_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = 0
                              AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM strategos_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL
                                    AND i.deadline > clock_timestamp()
                                    AND (p_max_window IS NULL OR (i.deadline - clock_timestamp()) <= p_max_window)
                                    AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp()) AND i.external_recheck_at IS NULL)))
                            ORDER BY p.dispatch_rank, p.position
                            LIMIT 1;
                        END IF;
                    END IF;

                    PERFORM 1
                    FROM strategos_allocation.generation AS g
                    JOIN strategos_allocation.intent AS i
                      ON i.tenant = g.tenant AND i.scope = g.scope AND i.generation = g.generation
                    JOIN strategos_allocation.workflow_pending AS p
                      ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                    WHERE g.tenant = picked_tenant AND g.scope = cand_scope AND g.generation = cand_generation
                      AND i.invocation_id = cand_invocation AND p.pool = p_pool AND i.work_id IS NULL
                      AND i.deadline > clock_timestamp()
                      AND (p_max_window IS NULL OR (i.deadline - clock_timestamp()) <= p_max_window)
                      AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp()) AND i.external_recheck_at IS NULL))
                    FOR SHARE OF g SKIP LOCKED
                    FOR UPDATE OF i, p SKIP LOCKED;
                    EXIT WHEN NOT FOUND;

                    busy_tenants := array_append(busy_tenants, picked_tenant);
                    busy_lanes := array_append(busy_lanes, picked_lane);
                    tenants := array_append(tenants, picked_tenant);
                    lanes := array_append(lanes, picked_lane);
                    visits := array_append(visits, cand_invocation);
                    positions := array_append(positions, cand_position);
                    turns := array_append(turns, CASE WHEN rotate_keys
                        THEN nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position'))
                        ELSE 0 END);
                    prior_tenant := picked_tenant;
                    prior_position := cand_position;
                END LOOP;

                IF cardinality(visits) = 0 THEN RETURN; END IF;

                RETURN QUERY
                WITH plan AS MATERIALIZED (
                    SELECT s.tenant, s.lane_key, s.vid, s.pos, s.turn, s.ord,
                           gen_random_uuid() AS wid,
                           CASE WHEN p_claim THEN gen_random_uuid() END AS lid,
                           clock_timestamp() AS admitted
                    FROM unnest(tenants, lanes, visits, positions, turns) WITH ORDINALITY AS s(tenant, lane_key, vid, pos, turn, ord)
                ), changed AS (
                    UPDATE strategos_allocation.intent AS i
                    SET work_id = p.wid,
                        admitted_at = p.admitted,
                        supervisor_waiting = false,
                        receipt_replay_until = CASE WHEN p_retention > interval '0' THEN p.admitted + p_retention END,
                        external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i.external_recheck_at END,
                        lease_id = CASE WHEN p_claim THEN p.lid ELSE i.lease_id END,
                        lease_expires_at = CASE WHEN p_claim THEN p.admitted + p_lease_duration ELSE i.lease_expires_at END
                    FROM plan AS p
                    WHERE i.tenant = p.tenant AND i.invocation_id = p.vid AND i.work_id IS NULL AND i.deadline > p.admitted
                    RETURNING i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at
                ), log AS (
                    INSERT INTO strategos_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint)
                    SELECT c.tenant, c.work_id, 1, 1, 1, c.admitted_at, sha256(uuid_send(c.lease_id))
                    FROM changed AS c
                    WHERE p_claim
                ), retire AS (
                    DELETE FROM strategos_allocation.workflow_pending AS q
                    USING changed AS c
                    WHERE q.tenant = c.tenant AND q.invocation_id = c.invocation_id
                ), rotate AS (
                    UPDATE strategos_allocation.workflow_key_turn AS t
                    SET last_turn = r.max_turn
                    FROM (
                        SELECT p.tenant, p.lane_key, max(p.turn) AS max_turn
                        FROM plan AS p
                        WHERE rotate_keys
                        GROUP BY p.tenant, p.lane_key
                    ) AS r
                    WHERE t.pool = p_pool AND t.tenant = r.tenant AND t.key = r.lane_key
                ), advance AS (
                    UPDATE strategos_allocation.pool
                    SET last_workflow_tenant = prior_tenant, last_workflow_position = prior_position
                    WHERE pool = p_pool
                )
                SELECT c.tenant, c.invocation_id, c.work_id, c.admitted_at, c.lease_id, c.payload, c.lease_expires_at
                FROM changed AS c
                JOIN plan AS p ON p.tenant = c.tenant AND p.vid = c.invocation_id
                ORDER BY p.ord;

                GET DIAGNOSTICS rows_written = ROW_COUNT;
                IF rows_written <> cardinality(visits) THEN
                    RAISE EXCEPTION 'Grant eligibility changed' USING ERRCODE = '40001';
                END IF;
            END
            $$;

            CREATE FUNCTION strategos_allocation.complete_workflow_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[])
            RETURNS TABLE(tenant text, work_id uuid, revision bigint, recorded_at timestamptz)
            LANGUAGE sql VOLATILE AS $$
                WITH inputs AS MATERIALIZED (
                    SELECT DISTINCT ON (a.tn, a.wid)
                        a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,
                        NULLIF(a.res, '') AS result_ref, NULLIF(a.rsn, '') AS reason
                    FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                        WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                    JOIN strategos_allocation.intent AS i
                      ON i.tenant = a.tn AND i.work_id = a.wid
                    JOIN strategos_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                      AND a.kd IN (1, 2, 4)
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = a.lid
                      AND i.lease_expires_at > clock_timestamp()
                    ORDER BY a.tn, a.wid, a.ord
                ), scopes AS MATERIALIZED (
                    SELECT DISTINCT i.tenant, i.scope, i.generation
                    FROM inputs AS a
                    JOIN strategos_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                ), fences AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM strategos_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g
                ), timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ), updated AS (
                    UPDATE strategos_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = a.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL
                    FROM inputs AS a, fences AS g, timing
                    WHERE i.tenant = a.tenant AND i.work_id = a.work_id
                      AND g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                      AND i.outcome_kind IS NULL AND i.lease_id = a.lease_id AND i.lease_expires_at > timing.now
                    RETURNING i.tenant, i.work_id, i.revision, a.kind, a.result_ref, a.reason, a.lease_id, timing.now AS ts
                ), written AS (
                    INSERT INTO strategos_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lease_id, u.ts
                    FROM updated AS u
                    RETURNING strategos_allocation.outcome.tenant, strategos_allocation.outcome.work_id,
                              strategos_allocation.outcome.revision, strategos_allocation.outcome.lease_id,
                              strategos_allocation.outcome.recorded_at
                ), journal AS (
                    INSERT INTO strategos_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
                    SELECT w.tenant, w.work_id, e.sequence + 1, e.attempt, 3, w.recorded_at, w.revision
                    FROM written AS w
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM strategos_allocation.attempt_event AS a
                        WHERE a.tenant = w.tenant AND a.work_id = w.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE e.lease_fingerprint = sha256(uuid_send(w.lease_id))
                )
                SELECT w.tenant, w.work_id, w.revision, w.recorded_at
                FROM written AS w
            $$;

            CREATE FUNCTION strategos_allocation.handoff_workflow_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[],
                p_pool text,
                p_wanted integer,
                p_replace_accepted_only boolean,
                p_pool_cap integer,
                p_tenant_cap integer,
                p_key_cap integer,
                p_key_pending integer,
                p_ordering text,
                p_relaxed_version integer,
                p_relaxed_sizing integer,
                p_relaxed_explicit boolean,
                p_relaxed_stripes integer,
                p_retention interval,
                p_max_window interval,
                p_claim boolean,
                p_lease_duration interval)
            RETURNS TABLE(
                finished boolean,
                tenant text,
                invocation_id uuid,
                work_id uuid,
                revision bigint,
                timestamp_utc timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql AS $$
            DECLARE
                accepted_count integer;
                grant_budget integer;
            BEGIN
                IF cardinality(p_work_ids) < 1
                   OR cardinality(p_tenants) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_lease_ids) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_kinds) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_results) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_reasons) IS DISTINCT FROM cardinality(p_work_ids) THEN
                    RAISE EXCEPTION 'Invalid workflow handoff batch inputs.';
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM unnest(p_tenants, p_work_ids) AS a(tn, wid)
                    JOIN strategos_allocation.intent AS i ON i.tenant = a.tn AND i.work_id = a.wid
                    WHERE i.pool <> p_pool) THEN
                    RAISE EXCEPTION 'Wrong pool for workflow handoff.';
                END IF;

                RETURN QUERY
                SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz
                FROM strategos_allocation.complete_workflow_batch(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons) AS c;

                GET DIAGNOSTICS accepted_count = ROW_COUNT;
                IF accepted_count = 0 THEN RETURN; END IF;

                grant_budget := CASE WHEN p_replace_accepted_only THEN least(p_wanted, accepted_count) ELSE p_wanted END;
                IF grant_budget <= 0 THEN RETURN; END IF;

                RETURN QUERY
                SELECT false, g.tenant, g.invocation_id, g.work_id, 0::bigint, g.admitted_at, g.lease_id, g.payload, g.lease_expires_at
                FROM strategos_allocation.grant_workflow_batch(
                    p_pool, grant_budget, p_pool_cap, p_tenant_cap, p_key_cap, p_key_pending,
                    p_ordering, p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit, p_relaxed_stripes,
                    p_retention, p_max_window, p_claim, p_lease_duration, true) AS g;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 20, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");

    {
        migrationBuilder.AddColumn<long>(
            name: "dispatch_rank", schema: "bifrost_allocation", table: "workflow_pending",
            type: "bigint", nullable: true);

        migrationBuilder.Sql("""
            DROP TRIGGER IF EXISTS seed_key_turn ON bifrost_allocation.workflow_pending;
            DROP TRIGGER IF EXISTS retire_key_turn ON bifrost_allocation.workflow_pending;
            DROP FUNCTION IF EXISTS bifrost_allocation.seed_key_turn();
            DROP FUNCTION IF EXISTS bifrost_allocation.retire_key_turn();
            DROP INDEX IF EXISTS bifrost_allocation.dispatch_stripe_rank;

            CREATE FUNCTION bifrost_allocation.workflow_stripe(pos bigint, stripes integer) RETURNS integer
            IMMUTABLE STRICT LANGUAGE plpgsql AS $$
            DECLARE h bit(64);
            BEGIN
                IF stripes <= 1 THEN RETURN 0; END IF;
                h := pos::bit(64);
                h := bifrost_allocation.dispatch_multiply(h # (h >> 30), 13787848793156543929);
                h := bifrost_allocation.dispatch_multiply(h # (h >> 27), 10723151780598845931);
                RETURN ((h # (h >> 31))::bigint & (stripes - 1))::integer;
            END
            $$;

            UPDATE bifrost_allocation.workflow_pending AS p
            SET dispatch_key = coalesce(p.dispatch_key, coalesce(i.fairness_key, '')),
                dispatch_stripe = bifrost_allocation.workflow_stripe(p.position, pool.relaxed_stripes),
                dispatch_rank = coalesce(p.virtual_time, -p.priority::bigint),
                dispatch_scope = coalesce(p.dispatch_scope, i.scope),
                dispatch_generation = coalesce(p.dispatch_generation, i.generation),
                dispatch_deadline = coalesce(p.dispatch_deadline, i.deadline)
            FROM bifrost_allocation.intent AS i
            JOIN bifrost_allocation.pool AS pool ON pool.pool = i.pool
            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id;

            UPDATE bifrost_allocation.workflow_key_turn
            SET last_turn = coalesce(last_turn, 0)
            WHERE last_turn IS NULL;

            INSERT INTO bifrost_allocation.workflow_key_turn (pool, tenant, key, last_turn)
            SELECT p.pool, p.tenant, p.dispatch_key, coalesce(max(p.key_turn), 0)
            FROM bifrost_allocation.workflow_pending AS p
            GROUP BY p.pool, p.tenant, p.dispatch_key
            ON CONFLICT (pool, tenant, key) DO UPDATE
                SET last_turn = greatest(bifrost_allocation.workflow_key_turn.last_turn, EXCLUDED.last_turn);
            """);

        migrationBuilder.AlterColumn<long>(
            name: "last_turn", schema: "bifrost_allocation", table: "workflow_key_turn",
            type: "bigint", nullable: false,
            oldClrType: typeof(long), oldType: "bigint", oldNullable: true);

        migrationBuilder.AddCheckConstraint(
            name: "workflow_key_turn_last_turn_check", schema: "bifrost_allocation", table: "workflow_key_turn",
            sql: "(last_turn >= 0)");

        migrationBuilder.AlterColumn<string>(
            name: "dispatch_key", schema: "bifrost_allocation", table: "workflow_pending",
            type: "text", nullable: false, collation: "C",
            oldClrType: typeof(string), oldType: "text", oldNullable: true, oldCollation: "C");

        migrationBuilder.AlterColumn<int>(
            name: "dispatch_stripe", schema: "bifrost_allocation", table: "workflow_pending",
            type: "integer", nullable: false,
            oldClrType: typeof(int), oldType: "integer", oldNullable: true);

        migrationBuilder.AlterColumn<long>(
            name: "dispatch_rank", schema: "bifrost_allocation", table: "workflow_pending",
            type: "bigint", nullable: false,
            oldClrType: typeof(long), oldType: "bigint", oldNullable: true);

        migrationBuilder.AlterColumn<string>(
            name: "dispatch_scope", schema: "bifrost_allocation", table: "workflow_pending",
            type: "text", nullable: false, collation: "C",
            oldClrType: typeof(string), oldType: "text", oldNullable: true, oldCollation: "C");

        migrationBuilder.AlterColumn<long>(
            name: "dispatch_generation", schema: "bifrost_allocation", table: "workflow_pending",
            type: "bigint", nullable: false,
            oldClrType: typeof(long), oldType: "bigint", oldNullable: true);

        migrationBuilder.AlterColumn<DateTime>(
            name: "dispatch_deadline", schema: "bifrost_allocation", table: "workflow_pending",
            type: "timestamp with time zone", nullable: false,
            oldClrType: typeof(DateTime), oldType: "timestamp with time zone", oldNullable: true);

        migrationBuilder.DropIndex(
            name: "workflow_pending_pool_order", schema: "bifrost_allocation", table: "workflow_pending");

        migrationBuilder.CreateIndex(
            name: "workflow_pending_fifo", schema: "bifrost_allocation", table: "workflow_pending",
            columns: ["pool", "position"]);

        migrationBuilder.CreateIndex(
            name: "workflow_pending_pool_rank", schema: "bifrost_allocation", table: "workflow_pending",
            columns: ["pool", "dispatch_rank", "position"]);

        migrationBuilder.CreateIndex(
            name: "workflow_pending_lane_stripe_rank", schema: "bifrost_allocation", table: "workflow_pending",
            columns: ["pool", "tenant", "dispatch_key", "dispatch_stripe", "dispatch_rank", "position"]);

        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_allocation.prepare_workflow_pending() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE pool_stripes integer;
            BEGIN
                IF NEW.dispatch_scope IS NOT NULL AND NEW.dispatch_key IS NOT NULL AND NEW.dispatch_generation IS NOT NULL AND NEW.dispatch_deadline IS NOT NULL THEN
                    IF NEW.dispatch_rank IS NULL THEN
                        NEW.dispatch_rank := coalesce(NEW.virtual_time, -NEW.priority::bigint);
                    END IF;
                    IF NEW.dispatch_stripe IS NULL THEN
                        NEW.dispatch_stripe := 0;
                    ELSIF NEW.dispatch_stripe < 0 THEN
                        NEW.dispatch_stripe := bifrost_allocation.workflow_stripe(NEW.position, -NEW.dispatch_stripe);
                    END IF;
                    RETURN NEW;
                END IF;
                SELECT coalesce(i.fairness_key, ''), p.relaxed_stripes, i.scope, i.generation, i.deadline
                    INTO STRICT NEW.dispatch_key, pool_stripes, NEW.dispatch_scope, NEW.dispatch_generation, NEW.dispatch_deadline
                FROM bifrost_allocation.intent AS i
                JOIN bifrost_allocation.pool AS p ON p.pool = NEW.pool
                WHERE i.tenant = NEW.tenant AND i.invocation_id = NEW.invocation_id;
                NEW.dispatch_rank := coalesce(NEW.virtual_time, -NEW.priority::bigint);
                NEW.dispatch_stripe := bifrost_allocation.workflow_stripe(NEW.position, pool_stripes);
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER prepare_workflow_pending BEFORE INSERT ON bifrost_allocation.workflow_pending
                FOR EACH ROW EXECUTE FUNCTION bifrost_allocation.prepare_workflow_pending();

            CREATE FUNCTION bifrost_allocation.sync_workflow_pending_rank() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                NEW.dispatch_rank := coalesce(NEW.virtual_time, -NEW.priority::bigint);
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER sync_workflow_pending_rank BEFORE UPDATE OF priority, virtual_time ON bifrost_allocation.workflow_pending
                FOR EACH ROW EXECUTE FUNCTION bifrost_allocation.sync_workflow_pending_rank();

            CREATE FUNCTION bifrost_allocation.seed_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO bifrost_allocation.workflow_key_turn (pool, tenant, key, last_turn)
                SELECT DISTINCT pool, tenant, dispatch_key, 0
                FROM inserted
                ON CONFLICT (pool, tenant, key) DO NOTHING;
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER seed_workflow_turn AFTER INSERT ON bifrost_allocation.workflow_pending
                REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT EXECUTE FUNCTION bifrost_allocation.seed_workflow_turn();

            CREATE FUNCTION bifrost_allocation.retire_workflow_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                DELETE FROM bifrost_allocation.workflow_key_turn AS t
                USING (SELECT DISTINCT pool, tenant, dispatch_key FROM deleted) AS d
                WHERE t.pool = d.pool AND t.tenant = d.tenant AND t.key = d.dispatch_key
                    AND NOT EXISTS (
                        SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                        WHERE p.pool = d.pool AND p.tenant = d.tenant AND p.dispatch_key = d.dispatch_key);
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER retire_workflow_turn AFTER DELETE ON bifrost_allocation.workflow_pending
                REFERENCING OLD TABLE AS deleted FOR EACH STATEMENT EXECUTE FUNCTION bifrost_allocation.retire_workflow_turn();

            DROP TRIGGER log_admitted_work ON bifrost_allocation.intent;
            DROP TRIGGER log_inserted_work ON bifrost_allocation.intent;
            DROP TRIGGER log_work_attempt ON bifrost_allocation.attempt_event;
            DROP TRIGGER log_work_outcome ON bifrost_allocation.outcome;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_admitted_work() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                    jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                    true
                FROM new_rows AS n
                JOIN old_rows AS o USING (tenant, invocation_id)
                WHERE o.work_id IS NULL AND n.work_id IS NOT NULL;
                RETURN NULL;
            END
            $$;

            CREATE FUNCTION bifrost_allocation.log_inserted_work() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                    jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                    true
                FROM new_rows AS n
                WHERE n.work_id IS NOT NULL;
                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_work_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                SELECT n.tenant, n.work_id,
                    coalesce(prev.revision, 0) + row_number() OVER (PARTITION BY n.tenant, n.work_id ORDER BY n.sequence),
                    CASE n.kind WHEN 1 THEN 'lease-granted' ELSE 'lease-expired' END,
                    n.recorded_at,
                    CASE
                        WHEN prev.snapshot->>'terminal' = 'true' THEN
                            (coalesce(prev.snapshot, '{}'::jsonb) || jsonb_build_object('attempts', n.attempt))
                            || jsonb_build_object('state', prev.snapshot->'state', 'eligible', NULL)
                        ELSE
                            coalesce(prev.snapshot, '{}'::jsonb) || jsonb_build_object('attempts', n.attempt)
                    END,
                    coalesce(prev.from_admission, false)
                FROM (SELECT * FROM new_rows WHERE kind IN (1, 2)) AS n
                LEFT JOIN LATERAL (
                    SELECT h.revision, h.snapshot, h.from_admission
                    FROM bifrost_allocation.work_history AS h
                    WHERE h.tenant = n.tenant AND h.work_id = n.work_id
                    ORDER BY h.revision DESC
                    LIMIT 1
                ) AS prev ON true
                ORDER BY n.tenant, n.work_id, n.sequence;
                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_work_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO bifrost_allocation.work_history
                    (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission, decision_id, actor, evidence)
                SELECT n.tenant, n.work_id,
                    coalesce(prev.revision, 0) + row_number() OVER (PARTITION BY n.tenant, n.work_id ORDER BY n.revision),
                    'outcome', n.recorded_at,
                    CASE
                        WHEN (n.lease_id IS NOT NULL AND n.outcome_kind = 2 AND n.reason IS DISTINCT FROM 'DeadlineElapsed')
                             AND base.snap->>'failures' IS NOT NULL AND NOT (base.snap ? 'launch')
                        THEN base.snap || jsonb_build_object('failures', (base.snap->>'failures')::bigint + 1)
                        ELSE base.snap
                    END,
                    coalesce(prev.from_admission, false),
                    n.decision_id, n.actor, n.decision_reason
                FROM new_rows AS n
                LEFT JOIN LATERAL (
                    SELECT h.revision, h.snapshot, h.from_admission
                    FROM bifrost_allocation.work_history AS h
                    WHERE h.tenant = n.tenant AND h.work_id = n.work_id
                    ORDER BY h.revision DESC
                    LIMIT 1
                ) AS prev ON true
                CROSS JOIN LATERAL (
                    SELECT coalesce(prev.snapshot, '{}'::jsonb) || jsonb_build_object(
                        'state', CASE n.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
                            WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
                        'terminal', true, 'eligible', NULL,
                        'failureCode', CASE WHEN n.outcome_kind = 2 THEN
                            CASE WHEN n.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END) AS snap
                ) AS base
                ORDER BY n.tenant, n.work_id, n.revision;
                RETURN NULL;
            END
            $$;

            CREATE TRIGGER log_admitted_work AFTER UPDATE ON bifrost_allocation.intent
                REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION bifrost_allocation.log_admitted_work();

            CREATE TRIGGER log_inserted_work AFTER INSERT ON bifrost_allocation.intent
                REFERENCING NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION bifrost_allocation.log_inserted_work();

            CREATE TRIGGER log_work_attempt AFTER INSERT ON bifrost_allocation.attempt_event
                REFERENCING NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION bifrost_allocation.log_work_attempt();

            CREATE TRIGGER log_work_outcome AFTER INSERT ON bifrost_allocation.outcome
                REFERENCING NEW TABLE AS new_rows
                FOR EACH STATEMENT EXECUTE FUNCTION bifrost_allocation.log_work_outcome();

            CREATE FUNCTION bifrost_allocation.workflow_relaxed_draw_slow(
                seed_pos bigint,
                stripes integer,
                OUT a integer,
                OUT b integer,
                OUT origin integer)
            IMMUTABLE STRICT LANGUAGE plpgsql AS $$
            DECLARE
                low32 bigint := (seed_pos # (seed_pos >> 32)) & 4294967295;
                seed32 bigint := CASE WHEN low32 >= 2147483648 THEN low32 - 4294967296 ELSE low32 END;
                subtraction bigint := CASE WHEN seed32 = -2147483648 THEN 2147483647 ELSE abs(seed32) END;
                arr bigint[] := array_fill(0::bigint, ARRAY[56]);
                mj bigint := 161803398 - subtraction;
                mk bigint := 1;
                ii integer;
                diff bigint;
                r bigint;
            BEGIN
                arr[55] := mj;
                FOR i IN 1..54 LOOP
                    ii := (21 * i) % 55;
                    arr[ii] := mk;
                    mk := ((mj - mk + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                    IF mk < 0 THEN
                        mk := ((mk + 2147483647 + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                    END IF;
                    mj := arr[ii];
                END LOOP;
                FOR k IN 1..4 LOOP
                    FOR i IN 1..55 LOOP
                        diff := ((arr[i] - arr[1 + (i + 30) % 55] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                        IF diff < 0 THEN
                            diff := ((diff + 2147483647 + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                        END IF;
                        arr[i] := diff;
                    END LOOP;
                END LOOP;
                r := ((arr[1] - arr[22] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                IF r = 2147483647 THEN r := r - 1; END IF;
                IF r < 0 THEN r := r + 2147483647; END IF;
                a := trunc((r::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer;
                r := ((arr[2] - arr[23] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                IF r = 2147483647 THEN r := r - 1; END IF;
                IF r < 0 THEN r := r + 2147483647; END IF;
                b := trunc((r::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer;
                r := ((arr[3] - arr[24] + 2147483648) % 4294967296 + 4294967296) % 4294967296 - 2147483648;
                IF r = 2147483647 THEN r := r - 1; END IF;
                IF r < 0 THEN r := r + 2147483647; END IF;
                origin := trunc((r::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer;
            END
            $$;

            CREATE FUNCTION bifrost_allocation.workflow_relaxed_draw(seed_pos bigint, stripes integer)
            RETURNS TABLE(a integer, b integer, origin integer)
            IMMUTABLE STRICT LANGUAGE sql AS $$
                SELECT trunc((((1559595546 + seed_pos * 1121899819) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer,
                       trunc((((1755192844 + seed_pos * 630111683) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer,
                       trunc((((1649316166 + seed_pos * 1501065279) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * stripes::float8)::integer
                WHERE seed_pos BETWEEN 0 AND 161803398
                UNION ALL
                SELECT s.a, s.b, s.origin
                FROM bifrost_allocation.workflow_relaxed_draw_slow(seed_pos, stripes) AS s
                WHERE seed_pos > 161803398
            $$;

            CREATE FUNCTION bifrost_allocation.grant_workflow_batch(
                p_pool text,
                p_wanted integer,
                p_pool_cap integer,
                p_tenant_cap integer,
                p_key_cap integer,
                p_key_pending integer,
                p_ordering text,
                p_relaxed_version integer,
                p_relaxed_sizing integer,
                p_relaxed_explicit boolean,
                p_relaxed_stripes integer,
                p_retention interval,
                p_max_window interval,
                p_claim boolean,
                p_lease_duration interval,
                p_skip_precheck boolean DEFAULT false)
            RETURNS TABLE(
                tenant text,
                invocation_id uuid,
                work_id uuid,
                admitted_at timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql AS $$
            DECLARE
                rotation bifrost_allocation.pool%ROWTYPE;
                prior_tenant text;
                prior_position bigint;
                active_total integer;
                room integer;
                batch_now timestamptz := clock_timestamp();
                is_fifo boolean := (p_ordering = 'fifo:1');
                is_pool_wide boolean := (p_ordering LIKE '%:1' AND p_ordering <> 'fifo:1');
                rotate_keys boolean := (p_key_cap > 0 AND p_ordering <> 'fifo:1' AND p_ordering NOT LIKE '%:1');
                is_relaxed boolean := (p_relaxed_version = 1);
                unconstrained boolean;
                picked_tenant text;
                picked_lane text;
                cand_invocation uuid;
                cand_position bigint;
                cand_scope text;
                cand_generation bigint;
                draw_a integer;
                draw_b integer;
                draw_origin integer;
                kt_tenants text[] := '{}';
                kt_lanes text[] := '{}';
                kt_turns bigint[] := '{}';
                kt_t_busy integer[] := '{}';
                kt_k_busy integer[] := '{}';
                kt_empty boolean[] := '{}';
                kt_count integer := 0;
                best_idx integer;
                best_wrap integer;
                cur_wrap integer;
                new_turn bigint;
                prefix_len integer;
                all_candidates_valid boolean;
                busy_tenants text[] := '{}';
                busy_lanes text[] := '{}';
                tenants text[] := '{}';
                lanes text[] := '{}';
                visits uuid[] := '{}';
                positions bigint[] := '{}';
                scopes text[] := '{}';
                generations bigint[] := '{}';
                turns bigint[] := '{}';
                rows_written integer;
            BEGIN
                IF p_wanted < 1 OR p_pool_cap < 1 OR p_tenant_cap < 1 OR (p_claim AND p_lease_duration <= interval '0') THEN
                    RAISE EXCEPTION 'Invalid workflow grant batch bounds.';
                END IF;

                IF NOT p_skip_precheck THEN
                    SELECT p.* INTO rotation
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = p_pool
                      AND coalesce(p.virtual_policy, '') = p_ordering
                      AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) =
                          (p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit, p_relaxed_stripes)
                      AND coalesce(p.fairness_pending, 0) = p_key_pending
                      AND coalesce(p.fairness_concurrency, 0) = p_key_cap;
                    IF NOT FOUND THEN
                        RAISE EXCEPTION 'The physical pool is configured with a different priority topology.';
                    END IF;

                    IF (SELECT count(*) FROM (
                            SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL
                            LIMIT p_pool_cap) AS open_rows) >= p_pool_cap THEN
                        RETURN;
                    END IF;
                END IF;

                SELECT p.* INTO rotation
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                  AND coalesce(p.virtual_policy, '') = p_ordering
                  AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) =
                      (p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit, p_relaxed_stripes)
                  AND coalesce(p.fairness_pending, 0) = p_key_pending
                  AND coalesce(p.fairness_concurrency, 0) = p_key_cap
                FOR UPDATE;
                IF NOT FOUND THEN
                    RAISE EXCEPTION 'The physical pool is configured with a different priority topology.';
                END IF;

                prior_tenant := rotation.last_workflow_tenant;
                prior_position := rotation.last_workflow_position;

                SELECT coalesce(array_agg(i.tenant), '{}'), coalesce(array_agg(coalesce(i.fairness_key, '')), '{}')
                INTO busy_tenants, busy_lanes
                FROM bifrost_allocation.intent AS i
                WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL;
                active_total := cardinality(busy_tenants);
                room := least(p_wanted, p_pool_cap - active_total);
                IF room <= 0 THEN RETURN; END IF;

                IF (is_fifo OR is_pool_wide)
                   AND active_total + room <= p_tenant_cap
                   AND (p_key_cap = 0 OR active_total + room <= p_key_cap) THEN
                    IF is_fifo THEN
                        WITH front AS MATERIALIZED (
                            SELECT p.tenant, p.dispatch_key AS lane_key, p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_deadline AS deadline,
                                   row_number() OVER (ORDER BY p.position) AS ord
                            FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool
                            ORDER BY p.position
                            LIMIT room
                        ), valid_check AS MATERIALIZED (
                            SELECT coalesce(bool_and(
                                f.deadline > batch_now
                                AND EXISTS (
                                    SELECT 1 FROM bifrost_allocation.generation AS g
                                    WHERE g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation)
                                AND EXISTS (
                                    SELECT 1 FROM bifrost_allocation.intent AS i
                                    WHERE i.tenant = f.tenant AND i.invocation_id = f.invocation_id AND i.work_id IS NULL
                                      AND i.deadline > batch_now
                                      AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                                      AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL)))), true) AS all_ok
                            FROM front AS f
                        ), locked AS MATERIALIZED (
                            SELECT f.tenant, f.lane_key, f.invocation_id, f.position, f.ord
                            FROM front AS f
                            CROSS JOIN valid_check AS vc
                            JOIN bifrost_allocation.generation AS g
                              ON g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation
                            JOIN bifrost_allocation.intent AS i
                              ON i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                            JOIN bifrost_allocation.workflow_pending AS p
                              ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                            WHERE vc.all_ok AND p.pool = p_pool
                            ORDER BY f.ord
                            FOR SHARE OF g SKIP LOCKED
                            FOR UPDATE OF i, p SKIP LOCKED
                        ), cutoff AS (
                            SELECT coalesce(min(f.ord) FILTER (WHERE l.ord IS NULL), (SELECT count(*) + 1 FROM front)) - 1 AS max_ord
                            FROM front AS f
                            LEFT JOIN locked AS l ON l.ord = f.ord
                        )
                        SELECT CASE WHEN vc.all_ok THEN coalesce(array_agg(l.tenant ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}') END,
                               coalesce(array_agg(l.lane_key ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.invocation_id ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.position ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}')
                        INTO tenants, lanes, visits, positions
                        FROM valid_check AS vc
                        CROSS JOIN cutoff AS c
                        LEFT JOIN locked AS l ON true
                        GROUP BY vc.all_ok, c.max_ord;
                    ELSE
                        WITH front AS MATERIALIZED (
                            SELECT p.tenant, p.dispatch_key AS lane_key, p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_deadline AS deadline,
                                   row_number() OVER (ORDER BY p.dispatch_rank, p.position) AS ord
                            FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool
                            ORDER BY p.dispatch_rank, p.position
                            LIMIT room
                        ), valid_check AS MATERIALIZED (
                            SELECT coalesce(bool_and(
                                f.deadline > batch_now
                                AND EXISTS (
                                    SELECT 1 FROM bifrost_allocation.generation AS g
                                    WHERE g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation)
                                AND EXISTS (
                                    SELECT 1 FROM bifrost_allocation.intent AS i
                                    WHERE i.tenant = f.tenant AND i.invocation_id = f.invocation_id AND i.work_id IS NULL
                                      AND i.deadline > batch_now
                                      AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                                      AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL)))), true) AS all_ok
                            FROM front AS f
                        ), locked AS MATERIALIZED (
                            SELECT f.tenant, f.lane_key, f.invocation_id, f.position, f.ord
                            FROM front AS f
                            CROSS JOIN valid_check AS vc
                            JOIN bifrost_allocation.generation AS g
                              ON g.tenant = f.tenant AND g.scope = f.scope AND g.generation = f.generation
                            JOIN bifrost_allocation.intent AS i
                              ON i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                            JOIN bifrost_allocation.workflow_pending AS p
                              ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                            WHERE vc.all_ok AND p.pool = p_pool
                            ORDER BY f.ord
                            FOR SHARE OF g SKIP LOCKED
                            FOR UPDATE OF i, p SKIP LOCKED
                        ), cutoff AS (
                            SELECT coalesce(min(f.ord) FILTER (WHERE l.ord IS NULL), (SELECT count(*) + 1 FROM front)) - 1 AS max_ord
                            FROM front AS f
                            LEFT JOIN locked AS l ON l.ord = f.ord
                        )
                        SELECT CASE WHEN vc.all_ok THEN coalesce(array_agg(l.tenant ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}') END,
                               coalesce(array_agg(l.lane_key ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.invocation_id ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}'),
                               coalesce(array_agg(l.position ORDER BY l.ord) FILTER (WHERE l.ord <= c.max_ord), '{}')
                        INTO tenants, lanes, visits, positions
                        FROM valid_check AS vc
                        CROSS JOIN cutoff AS c
                        LEFT JOIN locked AS l ON true
                        GROUP BY vc.all_ok, c.max_ord;
                    END IF;

                    IF tenants IS NOT NULL THEN
                        IF cardinality(visits) = 0 THEN RETURN; END IF;
                        turns := array_fill(0::bigint, ARRAY[cardinality(visits)]);
                        prior_tenant := tenants[cardinality(tenants)];
                        prior_position := positions[cardinality(positions)];
                        room := 0;
                    ELSE
                        tenants := '{}';
                        lanes := '{}';
                        visits := '{}';
                        positions := '{}';
                    END IF;
                END IF;

                IF room > 0 AND NOT is_fifo AND NOT is_pool_wide THEN
                    IF (SELECT count(*) FROM (
                            SELECT 1 FROM bifrost_allocation.workflow_key_turn AS t
                            WHERE t.pool = p_pool LIMIT 257) AS tc) <= 256 THEN
                        SELECT coalesce(array_agg(q.tenant ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.lane_key ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.init_turn ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.t_cnt ORDER BY q.ord), '{}'),
                               coalesce(array_agg(q.k_cnt ORDER BY q.ord), '{}')
                        INTO kt_tenants, kt_lanes, kt_turns, kt_t_busy, kt_k_busy
                        FROM (
                            SELECT t.tenant,
                                   t.key AS lane_key,
                                   CASE WHEN rotate_keys THEN greatest(h.position, t.last_turn) ELSE 0::bigint END AS init_turn,
                                   coalesce(bt.t_cnt, 0)::integer AS t_cnt,
                                   coalesce(bk.k_cnt, 0)::integer AS k_cnt,
                                   row_number() OVER (ORDER BY t.tenant COLLATE "C", t.key COLLATE "C") AS ord
                            FROM bifrost_allocation.workflow_key_turn AS t
                            CROSS JOIN LATERAL (
                                SELECT p.position
                                FROM bifrost_allocation.workflow_pending AS p
                                WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                                ORDER BY p.position
                                LIMIT 1
                            ) AS h
                            LEFT JOIN (
                                SELECT b.tn, count(*) AS t_cnt
                                FROM unnest(busy_tenants) AS b(tn)
                                GROUP BY b.tn
                            ) AS bt ON bt.tn = t.tenant
                            LEFT JOIN (
                                SELECT b.tn, b.ln, count(*) AS k_cnt
                                FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln)
                                GROUP BY b.tn, b.ln
                            ) AS bk ON bk.tn = t.tenant AND bk.ln = t.key
                            WHERE t.pool = p_pool
                        ) AS q;
                        kt_count := cardinality(kt_tenants);
                        IF kt_count = 0 THEN RETURN; END IF;
                        kt_empty := array_fill(false, ARRAY[kt_count]);
                    END IF;

                    FOR slot IN 1..room LOOP
                        IF is_relaxed AND p_relaxed_stripes > 1 THEN
                            IF prior_position BETWEEN 0 AND 161803398 THEN
                                draw_a := trunc((((1559595546 + prior_position * 1121899819) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_b := trunc((((1755192844 + prior_position * 630111683) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_origin := trunc((((1649316166 + prior_position * 1501065279) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                            ELSE
                                SELECT s.a, s.b, s.origin INTO STRICT draw_a, draw_b, draw_origin
                                FROM bifrost_allocation.workflow_relaxed_draw_slow(prior_position, p_relaxed_stripes) AS s;
                            END IF;
                        END IF;

                        IF kt_count > 0 THEN
                            LOOP
                                best_idx := 0;
                                best_wrap := 2;
                                FOR idx IN 1..kt_count LOOP
                                    IF NOT kt_empty[idx]
                                       AND kt_t_busy[idx] < p_tenant_cap
                                       AND (NOT rotate_keys OR kt_k_busy[idx] < p_key_cap) THEN
                                        cur_wrap := CASE
                                            WHEN prior_tenant IS NULL OR (kt_tenants[idx] COLLATE "C") > (prior_tenant COLLATE "C") THEN 0
                                            ELSE 1
                                        END;
                                        IF best_idx = 0 OR cur_wrap < best_wrap THEN
                                            best_idx := idx;
                                            best_wrap := cur_wrap;
                                        ELSIF cur_wrap = best_wrap
                                              AND kt_tenants[idx] = kt_tenants[best_idx]
                                              AND kt_turns[idx] < kt_turns[best_idx] THEN
                                            best_idx := idx;
                                        END IF;
                                    END IF;
                                END LOOP;
                                EXIT WHEN best_idx = 0;

                                picked_tenant := kt_tenants[best_idx];
                                picked_lane := kt_lanes[best_idx];
                                IF is_relaxed AND p_relaxed_stripes > 1 THEN
                                    SELECT h.invocation_id, h.position, h.scope, h.generation
                                    INTO cand_invocation, cand_position, cand_scope, cand_generation
                                    FROM (
                                        (SELECT s.invocation_id, s.position, s.scope, s.generation
                                         FROM (
                                             (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                              FROM bifrost_allocation.workflow_pending AS p
                                              WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_a
                                                AND NOT (p.invocation_id = ANY(visits))
                                              ORDER BY p.dispatch_rank, p.position
                                              LIMIT 1)
                                             UNION ALL
                                             (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                              FROM bifrost_allocation.workflow_pending AS p
                                              WHERE draw_b <> draw_a
                                                AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                                AND NOT (p.invocation_id = ANY(visits))
                                              ORDER BY p.dispatch_rank, p.position
                                              LIMIT 1)
                                         ) AS s
                                         ORDER BY s.rank, s.position
                                         LIMIT 1)
                                        UNION ALL
                                        (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                         FROM bifrost_allocation.workflow_pending AS p
                                         WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                           AND p.dispatch_stripe >= draw_origin AND NOT (p.invocation_id = ANY(visits))
                                         ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                         LIMIT 1)
                                        UNION ALL
                                        (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                         FROM bifrost_allocation.workflow_pending AS p
                                         WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                           AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
                                         ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                         LIMIT 1)
                                        LIMIT 1
                                    ) AS h;
                                ELSE
                                    SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                    INTO cand_invocation, cand_position, cand_scope, cand_generation
                                    FROM bifrost_allocation.workflow_pending AS p
                                    WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = 0
                                      AND NOT (p.invocation_id = ANY(visits))
                                    ORDER BY p.dispatch_rank, p.position
                                    LIMIT 1;
                                END IF;

                                IF FOUND THEN
                                    EXIT;
                                END IF;

                                kt_empty[best_idx] := true;
                            END LOOP;
                            EXIT WHEN best_idx = 0;

                            new_turn := CASE WHEN rotate_keys
                                THEN nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
                                ELSE 0 END;
                            kt_turns[best_idx] := new_turn;
                            kt_k_busy[best_idx] := kt_k_busy[best_idx] + 1;
                            FOR idx IN REVERSE best_idx..1 LOOP
                                EXIT WHEN kt_tenants[idx] <> picked_tenant;
                                kt_t_busy[idx] := kt_t_busy[idx] + 1;
                            END LOOP;
                            FOR idx IN (best_idx + 1)..kt_count LOOP
                                EXIT WHEN kt_tenants[idx] <> picked_tenant;
                                kt_t_busy[idx] := kt_t_busy[idx] + 1;
                            END LOOP;
                        ELSE
                            unconstrained := (cardinality(busy_tenants) < p_tenant_cap)
                                AND (p_key_cap = 0 OR cardinality(busy_tenants) < p_key_cap);
                            IF rotate_keys THEN
                                SELECT t.tenant, t.key
                                INTO picked_tenant, picked_lane
                                FROM bifrost_allocation.workflow_key_turn AS t
                                LEFT JOIN (
                                    SELECT b.tn, count(*) AS t_cnt
                                    FROM unnest(busy_tenants) AS b(tn)
                                    GROUP BY b.tn
                                ) AS bt ON bt.tn = t.tenant
                                LEFT JOIN (
                                    SELECT b.tn, b.ln, count(*) AS k_cnt
                                    FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln)
                                    GROUP BY b.tn, b.ln
                                ) AS bk ON bk.tn = t.tenant AND bk.ln = t.key
                                LEFT JOIN (
                                    SELECT b.tn, b.ln, max(b.tr) AS max_tr
                                    FROM unnest(tenants, lanes, turns) AS b(tn, ln, tr)
                                    GROUP BY b.tn, b.ln
                                ) AS r ON r.tn = t.tenant AND r.ln = t.key
                                CROSS JOIN LATERAL (
                                    SELECT p.position
                                    FROM bifrost_allocation.workflow_pending AS p
                                    WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                                      AND (r.max_tr IS NULL OR NOT (p.invocation_id = ANY(visits)))
                                    ORDER BY p.position
                                    LIMIT 1
                                ) AS h
                                WHERE t.pool = p_pool
                                  AND (unconstrained OR (coalesce(bt.t_cnt, 0) < p_tenant_cap AND coalesce(bk.k_cnt, 0) < p_key_cap))
                                ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant > prior_tenant THEN 0 ELSE 1 END,
                                    t.tenant, greatest(h.position, coalesce(r.max_tr, t.last_turn))
                                LIMIT 1;
                            ELSE
                                SELECT t.tenant, t.key
                                INTO picked_tenant, picked_lane
                                FROM bifrost_allocation.workflow_key_turn AS t
                                LEFT JOIN (
                                    SELECT b.tn, count(*) AS t_cnt
                                    FROM unnest(busy_tenants) AS b(tn)
                                    GROUP BY b.tn
                                ) AS bt ON bt.tn = t.tenant
                                WHERE t.pool = p_pool
                                  AND (unconstrained OR coalesce(bt.t_cnt, 0) < p_tenant_cap)
                                  AND EXISTS (
                                      SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                                      WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = ''
                                        AND NOT (p.invocation_id = ANY(visits)))
                                ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant > prior_tenant THEN 0 ELSE 1 END, t.tenant
                                LIMIT 1;
                            END IF;
                            EXIT WHEN NOT FOUND;

                            IF is_relaxed AND p_relaxed_stripes > 1 THEN
                                SELECT h.invocation_id, h.position, h.scope, h.generation
                                INTO cand_invocation, cand_position, cand_scope, cand_generation
                                FROM (
                                    (SELECT s.invocation_id, s.position, s.scope, s.generation
                                     FROM (
                                         (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                          FROM bifrost_allocation.workflow_pending AS p
                                          WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_a
                                            AND NOT (p.invocation_id = ANY(visits))
                                          ORDER BY p.dispatch_rank, p.position
                                          LIMIT 1)
                                         UNION ALL
                                         (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                          FROM bifrost_allocation.workflow_pending AS p
                                          WHERE draw_b <> draw_a
                                            AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                            AND NOT (p.invocation_id = ANY(visits))
                                          ORDER BY p.dispatch_rank, p.position
                                          LIMIT 1)
                                     ) AS s
                                     ORDER BY s.rank, s.position
                                     LIMIT 1)
                                    UNION ALL
                                    (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                     FROM bifrost_allocation.workflow_pending AS p
                                     WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                       AND p.dispatch_stripe >= draw_origin AND NOT (p.invocation_id = ANY(visits))
                                     ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                     LIMIT 1)
                                    UNION ALL
                                    (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                     FROM bifrost_allocation.workflow_pending AS p
                                     WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                       AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
                                     ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                     LIMIT 1)
                                    LIMIT 1
                                ) AS h;
                            ELSE
                                SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                INTO cand_invocation, cand_position, cand_scope, cand_generation
                                FROM bifrost_allocation.workflow_pending AS p
                                WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = 0
                                  AND NOT (p.invocation_id = ANY(visits))
                                ORDER BY p.dispatch_rank, p.position
                                LIMIT 1;
                            END IF;
                            EXIT WHEN NOT FOUND;
                            new_turn := CASE WHEN rotate_keys
                                THEN nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
                                ELSE 0 END;
                        END IF;

                        busy_tenants := array_append(busy_tenants, picked_tenant);
                        busy_lanes := array_append(busy_lanes, picked_lane);
                        tenants := array_append(tenants, picked_tenant);
                        lanes := array_append(lanes, picked_lane);
                        visits := array_append(visits, cand_invocation);
                        positions := array_append(positions, cand_position);
                        scopes := array_append(scopes, cand_scope);
                        generations := array_append(generations, cand_generation);
                        turns := array_append(turns, new_turn);
                        prior_tenant := picked_tenant;
                        prior_position := cand_position;
                    END LOOP;

                    IF cardinality(visits) = 0 THEN RETURN; END IF;

                    SELECT bool_and(
                        EXISTS (
                            SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = s.tn AND g.scope = s.sc AND g.generation = s.gn)
                        AND EXISTS (
                            SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.tenant = s.tn AND i.invocation_id = s.vid AND i.work_id IS NULL
                              AND i.deadline > batch_now
                              AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                              AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))))
                    INTO all_candidates_valid
                    FROM unnest(tenants, visits, scopes, generations) AS s(tn, vid, sc, gn);

                    IF all_candidates_valid THEN
                        SELECT coalesce(min(s.ord) FILTER (WHERE l.ord IS NULL), cardinality(visits) + 1) - 1
                        INTO prefix_len
                        FROM unnest(tenants, visits, scopes, generations) WITH ORDINALITY AS s(tn, vid, sc, gn, ord)
                        LEFT JOIN (
                            SELECT x.ord
                            FROM unnest(tenants, visits, scopes, generations) WITH ORDINALITY AS x(tn, vid, sc, gn, ord)
                            JOIN bifrost_allocation.generation AS g
                              ON g.tenant = x.tn AND g.scope = x.sc AND g.generation = x.gn
                            JOIN bifrost_allocation.intent AS i
                              ON i.tenant = g.tenant AND i.invocation_id = x.vid
                            JOIN bifrost_allocation.workflow_pending AS p
                              ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                            WHERE p.pool = p_pool
                            ORDER BY x.ord
                            FOR SHARE OF g SKIP LOCKED
                            FOR UPDATE OF i, p SKIP LOCKED
                        ) AS l ON l.ord = s.ord;

                        IF prefix_len = 0 THEN RETURN; END IF;
                        IF prefix_len < cardinality(visits) THEN
                            tenants := tenants[1:prefix_len];
                            lanes := lanes[1:prefix_len];
                            visits := visits[1:prefix_len];
                            positions := positions[1:prefix_len];
                            turns := turns[1:prefix_len];
                            prior_tenant := tenants[prefix_len];
                            prior_position := positions[prefix_len];
                        END IF;
                        room := 0;
                    ELSE
                        prior_tenant := rotation.last_workflow_tenant;
                        prior_position := rotation.last_workflow_position;
                        SELECT coalesce(array_agg(i.tenant), '{}'), coalesce(array_agg(coalesce(i.fairness_key, '')), '{}')
                        INTO busy_tenants, busy_lanes
                        FROM bifrost_allocation.intent AS i
                        WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL;
                        tenants := '{}';
                        lanes := '{}';
                        visits := '{}';
                        positions := '{}';
                        turns := '{}';
                    END IF;
                END IF;

                FOR slot IN 1..room LOOP
                    IF is_fifo OR is_pool_wide THEN
                        IF is_fifo THEN
                            SELECT p.tenant, p.dispatch_key, p.invocation_id, p.position, p.dispatch_scope, p.dispatch_generation
                            INTO picked_tenant, picked_lane, cand_invocation, cand_position, cand_scope, cand_generation
                            FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                              AND (SELECT count(*) FROM unnest(busy_tenants) AS b(tn) WHERE b.tn = p.tenant) < p_tenant_cap
                              AND (p_key_cap = 0 OR (SELECT count(*) FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln) WHERE b.tn = p.tenant AND b.ln = p.dispatch_key) < p_key_cap)
                            ORDER BY p.position
                            LIMIT 1;
                        ELSE
                            SELECT p.tenant, p.dispatch_key, p.invocation_id, p.position, p.dispatch_scope, p.dispatch_generation
                            INTO picked_tenant, picked_lane, cand_invocation, cand_position, cand_scope, cand_generation
                            FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                              AND (SELECT count(*) FROM unnest(busy_tenants) AS b(tn) WHERE b.tn = p.tenant) < p_tenant_cap
                              AND (p_key_cap = 0 OR (SELECT count(*) FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln) WHERE b.tn = p.tenant AND b.ln = p.dispatch_key) < p_key_cap)
                            ORDER BY p.dispatch_rank, p.position
                            LIMIT 1;
                        END IF;
                        EXIT WHEN NOT FOUND;
                    ELSE
                        SELECT t.tenant, t.key
                        INTO picked_tenant, picked_lane
                        FROM bifrost_allocation.workflow_key_turn AS t
                        CROSS JOIN LATERAL (
                            SELECT p.position
                            FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                              AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                            ORDER BY p.position
                            LIMIT 1
                        ) AS h
                        WHERE t.pool = p_pool
                          AND (SELECT count(*) FROM unnest(busy_tenants) AS b(tn) WHERE b.tn = t.tenant) < p_tenant_cap
                          AND (NOT rotate_keys OR (SELECT count(*) FROM unnest(busy_tenants, busy_lanes) AS b(tn, ln) WHERE b.tn = t.tenant AND b.ln = t.key) < p_key_cap)
                        ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant > prior_tenant THEN 0 ELSE 1 END,
                            t.tenant,
                            CASE WHEN rotate_keys THEN greatest(h.position, coalesce(
                                (SELECT max(b.tr) FROM unnest(tenants, lanes, turns) AS b(tn, ln, tr) WHERE b.tn = t.tenant AND b.ln = t.key),
                                t.last_turn)) ELSE 0 END
                        LIMIT 1;
                        EXIT WHEN NOT FOUND;

                        IF is_relaxed AND p_relaxed_stripes > 1 THEN
                            IF prior_position BETWEEN 0 AND 161803398 THEN
                                draw_a := trunc((((1559595546 + prior_position * 1121899819) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_b := trunc((((1755192844 + prior_position * 630111683) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                                draw_origin := trunc((((1649316166 + prior_position * 1501065279) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * p_relaxed_stripes::float8)::integer;
                            ELSE
                                SELECT s.a, s.b, s.origin INTO STRICT draw_a, draw_b, draw_origin
                                FROM bifrost_allocation.workflow_relaxed_draw_slow(prior_position, p_relaxed_stripes) AS s;
                            END IF;

                            SELECT h.invocation_id, h.position, h.scope, h.generation
                            INTO STRICT cand_invocation, cand_position, cand_scope, cand_generation
                            FROM (
                                (SELECT s.invocation_id, s.position, s.scope, s.generation
                                 FROM (
                                     (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                      FROM bifrost_allocation.workflow_pending AS p
                                      WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_a
                                        AND NOT (p.invocation_id = ANY(visits))
                                        AND p.dispatch_deadline > batch_now
                                        AND EXISTS (
                                            SELECT 1 FROM bifrost_allocation.generation AS g
                                            WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                        AND EXISTS (
                                            SELECT 1 FROM bifrost_allocation.intent AS i
                                            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT 1)
                                     UNION ALL
                                     (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                      FROM bifrost_allocation.workflow_pending AS p
                                      WHERE draw_b <> draw_a
                                        AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                        AND NOT (p.invocation_id = ANY(visits))
                                        AND p.dispatch_deadline > batch_now
                                        AND EXISTS (
                                            SELECT 1 FROM bifrost_allocation.generation AS g
                                            WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                        AND EXISTS (
                                            SELECT 1 FROM bifrost_allocation.intent AS i
                                            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT 1)
                                 ) AS s
                                 ORDER BY s.rank, s.position
                                 LIMIT 1)
                                UNION ALL
                                (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                 FROM bifrost_allocation.workflow_pending AS p
                                 WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                   AND p.dispatch_stripe >= draw_origin AND NOT (p.invocation_id = ANY(visits))
                                   AND p.dispatch_deadline > batch_now
                                   AND EXISTS (
                                       SELECT 1 FROM bifrost_allocation.generation AS g
                                       WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                   AND EXISTS (
                                       SELECT 1 FROM bifrost_allocation.intent AS i
                                       WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                 LIMIT 1)
                                UNION ALL
                                (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                 FROM bifrost_allocation.workflow_pending AS p
                                 WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                   AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
                                   AND p.dispatch_deadline > batch_now
                                   AND EXISTS (
                                       SELECT 1 FROM bifrost_allocation.generation AS g
                                       WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                                   AND EXISTS (
                                       SELECT 1 FROM bifrost_allocation.intent AS i
                                       WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                 LIMIT 1)
                                LIMIT 1
                            ) AS h;
                        ELSE
                            SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                            INTO STRICT cand_invocation, cand_position, cand_scope, cand_generation
                            FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = 0
                              AND NOT (p.invocation_id = ANY(visits))
                              AND p.dispatch_deadline > batch_now
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.generation AS g
                                  WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                              AND EXISTS (
                                  SELECT 1 FROM bifrost_allocation.intent AS i
                                  WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                            ORDER BY p.dispatch_rank, p.position
                            LIMIT 1;
                        END IF;
                    END IF;

                    PERFORM 1
                    FROM bifrost_allocation.generation AS g
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = g.tenant AND i.scope = g.scope AND i.generation = g.generation
                    JOIN bifrost_allocation.workflow_pending AS p
                      ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
                    WHERE g.tenant = picked_tenant AND g.scope = cand_scope AND g.generation = cand_generation
                      AND i.invocation_id = cand_invocation AND p.pool = p_pool AND i.work_id IS NULL
                      AND i.deadline > clock_timestamp()
                      AND (p_max_window IS NULL OR (i.deadline - clock_timestamp()) <= p_max_window)
                      AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp()) AND i.external_recheck_at IS NULL))
                    FOR SHARE OF g SKIP LOCKED
                    FOR UPDATE OF i, p SKIP LOCKED;
                    EXIT WHEN NOT FOUND;

                    busy_tenants := array_append(busy_tenants, picked_tenant);
                    busy_lanes := array_append(busy_lanes, picked_lane);
                    tenants := array_append(tenants, picked_tenant);
                    lanes := array_append(lanes, picked_lane);
                    visits := array_append(visits, cand_invocation);
                    positions := array_append(positions, cand_position);
                    turns := array_append(turns, CASE WHEN rotate_keys
                        THEN nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
                        ELSE 0 END);
                    prior_tenant := picked_tenant;
                    prior_position := cand_position;
                END LOOP;

                IF cardinality(visits) = 0 THEN RETURN; END IF;

                RETURN QUERY
                WITH plan AS MATERIALIZED (
                    SELECT s.tenant, s.lane_key, s.vid, s.pos, s.turn, s.ord,
                           gen_random_uuid() AS wid,
                           CASE WHEN p_claim THEN gen_random_uuid() END AS lid,
                           clock_timestamp() AS admitted
                    FROM unnest(tenants, lanes, visits, positions, turns) WITH ORDINALITY AS s(tenant, lane_key, vid, pos, turn, ord)
                ), changed AS (
                    UPDATE bifrost_allocation.intent AS i
                    SET work_id = p.wid,
                        admitted_at = p.admitted,
                        supervisor_waiting = false,
                        receipt_replay_until = CASE WHEN p_retention > interval '0' THEN p.admitted + p_retention END,
                        external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i.external_recheck_at END,
                        lease_id = CASE WHEN p_claim THEN p.lid ELSE i.lease_id END,
                        lease_expires_at = CASE WHEN p_claim THEN p.admitted + p_lease_duration ELSE i.lease_expires_at END
                    FROM plan AS p
                    WHERE i.tenant = p.tenant AND i.invocation_id = p.vid AND i.work_id IS NULL AND i.deadline > p.admitted
                    RETURNING i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at
                ), log AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint)
                    SELECT c.tenant, c.work_id, 1, 1, 1, c.admitted_at, sha256(uuid_send(c.lease_id))
                    FROM changed AS c
                    WHERE p_claim
                ), retire AS (
                    DELETE FROM bifrost_allocation.workflow_pending AS q
                    USING changed AS c
                    WHERE q.tenant = c.tenant AND q.invocation_id = c.invocation_id
                ), rotate AS (
                    UPDATE bifrost_allocation.workflow_key_turn AS t
                    SET last_turn = r.max_turn
                    FROM (
                        SELECT p.tenant, p.lane_key, max(p.turn) AS max_turn
                        FROM plan AS p
                        WHERE rotate_keys
                        GROUP BY p.tenant, p.lane_key
                    ) AS r
                    WHERE t.pool = p_pool AND t.tenant = r.tenant AND t.key = r.lane_key
                ), advance AS (
                    UPDATE bifrost_allocation.pool
                    SET last_workflow_tenant = prior_tenant, last_workflow_position = prior_position
                    WHERE pool = p_pool
                )
                SELECT c.tenant, c.invocation_id, c.work_id, c.admitted_at, c.lease_id, c.payload, c.lease_expires_at
                FROM changed AS c
                JOIN plan AS p ON p.tenant = c.tenant AND p.vid = c.invocation_id
                ORDER BY p.ord;

                GET DIAGNOSTICS rows_written = ROW_COUNT;
                IF rows_written <> cardinality(visits) THEN
                    RAISE EXCEPTION 'Grant eligibility changed' USING ERRCODE = '40001';
                END IF;
            END
            $$;

            CREATE FUNCTION bifrost_allocation.complete_workflow_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[])
            RETURNS TABLE(tenant text, work_id uuid, revision bigint, recorded_at timestamptz)
            LANGUAGE sql VOLATILE AS $$
                WITH inputs AS MATERIALIZED (
                    SELECT DISTINCT ON (a.tn, a.wid)
                        a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,
                        NULLIF(a.res, '') AS result_ref, NULLIF(a.rsn, '') AS reason
                    FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                        WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                    WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                      AND a.kd IN (1, 2, 4)
                    ORDER BY a.tn, a.wid, a.ord
                ), scopes AS MATERIALIZED (
                    SELECT DISTINCT i.tenant, i.scope, i.generation
                    FROM inputs AS a
                    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                ), fences AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM bifrost_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g
                ), timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ), updated AS (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = a.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL
                    FROM inputs AS a, fences AS g, timing
                    WHERE i.tenant = a.tenant AND i.work_id = a.work_id
                      AND g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                      AND i.outcome_kind IS NULL AND i.lease_id = a.lease_id AND i.lease_expires_at > timing.now
                    RETURNING i.tenant, i.work_id, i.revision, a.kind, a.result_ref, a.reason, a.lease_id, timing.now AS ts
                ), written AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lease_id, u.ts
                    FROM updated AS u
                    RETURNING bifrost_allocation.outcome.tenant, bifrost_allocation.outcome.work_id,
                              bifrost_allocation.outcome.revision, bifrost_allocation.outcome.lease_id,
                              bifrost_allocation.outcome.recorded_at
                ), journal AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
                    SELECT w.tenant, w.work_id, e.sequence + 1, e.attempt, 3, w.recorded_at, w.revision
                    FROM written AS w
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS a
                        WHERE a.tenant = w.tenant AND a.work_id = w.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE e.lease_fingerprint = sha256(uuid_send(w.lease_id))
                )
                SELECT w.tenant, w.work_id, w.revision, w.recorded_at
                FROM written AS w
            $$;

            CREATE FUNCTION bifrost_allocation.handoff_workflow_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[],
                p_pool text,
                p_wanted integer,
                p_replace_accepted_only boolean,
                p_pool_cap integer,
                p_tenant_cap integer,
                p_key_cap integer,
                p_key_pending integer,
                p_ordering text,
                p_relaxed_version integer,
                p_relaxed_sizing integer,
                p_relaxed_explicit boolean,
                p_relaxed_stripes integer,
                p_retention interval,
                p_max_window interval,
                p_claim boolean,
                p_lease_duration interval)
            RETURNS TABLE(
                finished boolean,
                tenant text,
                invocation_id uuid,
                work_id uuid,
                revision bigint,
                timestamp_utc timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql AS $$
            DECLARE
                accepted_count integer;
                grant_budget integer;
            BEGIN
                IF cardinality(p_work_ids) < 1
                   OR cardinality(p_tenants) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_lease_ids) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_kinds) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_results) IS DISTINCT FROM cardinality(p_work_ids)
                   OR cardinality(p_reasons) IS DISTINCT FROM cardinality(p_work_ids) THEN
                    RAISE EXCEPTION 'Invalid workflow handoff batch inputs.';
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM unnest(p_tenants, p_work_ids) AS a(tn, wid)
                    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tn AND i.work_id = a.wid
                    WHERE i.pool <> p_pool) THEN
                    RAISE EXCEPTION 'Wrong pool for workflow handoff.';
                END IF;

                RETURN QUERY
                SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz
                FROM bifrost_allocation.complete_workflow_batch(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons) AS c;

                GET DIAGNOSTICS accepted_count = ROW_COUNT;
                IF accepted_count = 0 THEN RETURN; END IF;

                grant_budget := CASE WHEN p_replace_accepted_only THEN least(p_wanted, accepted_count) ELSE p_wanted END;
                IF grant_budget <= 0 THEN RETURN; END IF;

                RETURN QUERY
                SELECT false, g.tenant, g.invocation_id, g.work_id, 0::bigint, g.admitted_at, g.lease_id, g.payload, g.lease_expires_at
                FROM bifrost_allocation.grant_workflow_batch(
                    p_pool, grant_budget, p_pool_cap, p_tenant_cap, p_key_cap, p_key_pending,
                    p_ordering, p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit, p_relaxed_stripes,
                    p_retention, p_max_window, p_claim, p_lease_duration, true) AS g;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 20, schema: "bifrost_allocation");
    }
}
