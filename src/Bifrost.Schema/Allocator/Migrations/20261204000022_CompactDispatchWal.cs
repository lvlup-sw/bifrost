using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000022_CompactDispatchWal")]
internal sealed class CompactDispatchWal : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropUniqueConstraint(
            name: "attempt_event_outcome_once",
            schema: "strategos_allocation",
            table: "attempt_event");

        migrationBuilder.DropUniqueConstraint(
            name: "outcome_tenant_work_id_decision_id_key",
            schema: "strategos_allocation",
            table: "outcome");

        migrationBuilder.DropUniqueConstraint(
            name: "outcome_tenant_work_id_lease_id_key",
            schema: "strategos_allocation",
            table: "outcome");

        migrationBuilder.CreateIndex(
            name: "attempt_event_outcome_once",
            schema: "strategos_allocation",
            table: "attempt_event",
            columns: ["tenant", "work_id", "outcome_revision"],
            unique: true,
            filter: "(outcome_revision IS NOT NULL)");

        migrationBuilder.CreateIndex(
            name: "outcome_tenant_work_id_decision_id_key",
            schema: "strategos_allocation",
            table: "outcome",
            columns: ["tenant", "work_id", "decision_id"],
            unique: true,
            filter: "(decision_id IS NOT NULL)");

        migrationBuilder.CreateIndex(
            name: "outcome_tenant_work_id_lease_id_key",
            schema: "strategos_allocation",
            table: "outcome",
            columns: ["tenant", "work_id", "lease_id"],
            unique: true,
            filter: "(lease_id IS NOT NULL)");

        migrationBuilder.Sql("""
            ALTER TABLE strategos_allocation.intent SET (fillfactor = 70);

            UPDATE strategos_allocation.intent AS i
            SET fast_claim = false
            WHERE i.fast_claim
              AND EXISTS (
                  SELECT 1
                  FROM strategos_allocation.work_history AS h
                  WHERE h.tenant = i.tenant AND h.work_id = i.work_id);

            CREATE FUNCTION strategos_allocation.work_uuid_v7(
                p_at timestamptz,
                p_seq bigint DEFAULT 0)
            RETURNS uuid
            LANGUAGE sql VOLATILE PARALLEL SAFE AS $$
                SELECT encode(
                    substring(int8send((floor(extract(epoch FROM p_at) * 1000))::bigint) FROM 3 FOR 6)
                    || int2send((28672 | ((p_seq & 4095)::integer))::smallint)
                    || substring(uuid_send(gen_random_uuid()) FROM 9 FOR 8),
                    'hex')::uuid
            $$;

            CREATE FUNCTION strategos_allocation.materialize_fast_claim_history(
                p_tenant text,
                p_work uuid)
            RETURNS void
            LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (
                    SELECT 1
                    FROM strategos_allocation.work_history AS h
                    WHERE h.tenant = p_tenant AND h.work_id = p_work) THEN
                    RETURN;
                END IF;

                INSERT INTO strategos_allocation.work_history
                    (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission, decision_id, actor, evidence)
                SELECT i.tenant, i.work_id, v.rev, v.kind, v.recorded_at, v.snap, true, v.decision_id, v.actor, v.evidence
                FROM strategos_allocation.intent AS i
                LEFT JOIN strategos_allocation.outcome AS o
                    ON o.tenant = i.tenant AND o.work_id = i.work_id AND o.revision = 1 AND o.lease_id IS NOT NULL
                CROSS JOIN LATERAL (
                    SELECT 1::bigint AS rev, 'admitted'::text AS kind, i.admitted_at AS recorded_at,
                           jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after) AS snap,
                           NULL::uuid AS decision_id, NULL::text AS actor, NULL::text AS evidence
                    UNION ALL
                    SELECT 2::bigint, 'lease-granted'::text, i.admitted_at,
                           jsonb_build_object('state', 'pending', 'attempts', 1, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after),
                           NULL::uuid, NULL::text, NULL::text
                    UNION ALL
                    SELECT 3::bigint, 'outcome'::text, o.recorded_at,
                           jsonb_build_object(
                               'state', CASE o.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
                                   WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
                               'attempts', 1,
                               'failures', CASE WHEN o.outcome_kind = 2 AND o.reason IS DISTINCT FROM 'DeadlineElapsed' THEN 1 ELSE 0 END,
                               'waits', 0,
                               'permit', false,
                               'eligible', NULL,
                               'terminal', true,
                               'failureCode', CASE WHEN o.outcome_kind = 2 THEN
                                   CASE WHEN o.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END),
                           o.decision_id, o.actor, o.decision_reason
                    WHERE o.revision IS NOT NULL
                ) AS v
                WHERE i.tenant = p_tenant AND i.work_id = p_work
                ON CONFLICT (tenant, work_id, revision) DO NOTHING;
            END
            $$;

            CREATE FUNCTION strategos_allocation.read_work_history(
                p_tenant text,
                p_work uuid)
            RETURNS SETOF strategos_allocation.work_history
            LANGUAGE sql STABLE PARALLEL SAFE AS $$
                SELECT i.tenant, i.work_id, v.rev, v.kind, v.recorded_at, v.snap, true, v.decision_id, v.actor, v.evidence
                FROM strategos_allocation.intent AS i
                LEFT JOIN strategos_allocation.outcome AS o
                    ON o.tenant = i.tenant AND o.work_id = i.work_id AND o.revision = 1 AND o.lease_id IS NOT NULL
                CROSS JOIN LATERAL (
                    SELECT 1::bigint AS rev, 'admitted'::text AS kind, i.admitted_at AS recorded_at,
                           jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after) AS snap,
                           NULL::uuid AS decision_id, NULL::text AS actor, NULL::text AS evidence
                    UNION ALL
                    SELECT 2::bigint, 'lease-granted'::text, i.admitted_at,
                           jsonb_build_object('state', 'pending', 'attempts', 1, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', i.first_grant_after),
                           NULL::uuid, NULL::text, NULL::text
                    UNION ALL
                    SELECT 3::bigint, 'outcome'::text, o.recorded_at,
                           jsonb_build_object(
                               'state', CASE o.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
                                   WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
                               'attempts', 1,
                               'failures', CASE WHEN o.outcome_kind = 2 AND o.reason IS DISTINCT FROM 'DeadlineElapsed' THEN 1 ELSE 0 END,
                               'waits', 0,
                               'permit', false,
                               'eligible', NULL,
                               'terminal', true,
                               'failureCode', CASE WHEN o.outcome_kind = 2 THEN
                                   CASE WHEN o.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END),
                           o.decision_id, o.actor, o.decision_reason
                    WHERE o.revision IS NOT NULL
                ) AS v
                WHERE i.tenant = p_tenant AND i.work_id = p_work AND i.fast_claim
                UNION ALL
                SELECT h.*
                FROM strategos_allocation.work_history AS h
                JOIN strategos_allocation.intent AS i
                    ON i.tenant = h.tenant AND i.work_id = h.work_id
                WHERE h.tenant = p_tenant AND h.work_id = p_work AND NOT i.fast_claim
                ORDER BY 3
            $$;

            CREATE OR REPLACE FUNCTION strategos_allocation.record_work_history(
                p_tenant text,
                p_work uuid,
                p_kind text,
                p_at timestamptz,
                p_change jsonb,
                p_failure boolean DEFAULT false,
                p_decision uuid DEFAULT NULL,
                p_actor text DEFAULT NULL,
                p_evidence text DEFAULT NULL)
            RETURNS void LANGUAGE plpgsql AS $$
            DECLARE
                was_fast boolean;
                previous strategos_allocation.work_history%ROWTYPE;
                next_snapshot jsonb;
            BEGIN
                SELECT i.fast_claim INTO was_fast
                FROM strategos_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.work_id = p_work
                FOR NO KEY UPDATE;
                IF NOT FOUND THEN
                    RAISE EXCEPTION 'Work history requires an issued work receipt';
                END IF;
                IF was_fast THEN
                    PERFORM strategos_allocation.materialize_fast_claim_history(p_tenant, p_work);
                    UPDATE strategos_allocation.intent
                    SET fast_claim = false
                    WHERE tenant = p_tenant AND work_id = p_work;
                END IF;
                SELECT * INTO previous
                FROM strategos_allocation.work_history
                WHERE tenant = p_tenant AND work_id = p_work
                ORDER BY revision DESC
                LIMIT 1;
                next_snapshot := coalesce(previous.snapshot, '{}'::jsonb) || p_change;
                IF previous.snapshot->>'terminal' = 'true' AND p_kind <> 'outcome' THEN
                    next_snapshot := next_snapshot || jsonb_build_object('state', previous.snapshot->'state', 'eligible', NULL);
                END IF;
                IF p_failure AND next_snapshot->>'failures' IS NOT NULL
                    AND (p_kind <> 'outcome' OR NOT (next_snapshot ? 'launch')) THEN
                    next_snapshot := next_snapshot || jsonb_build_object('failures', (next_snapshot->>'failures')::bigint + 1);
                END IF;
                INSERT INTO strategos_allocation.work_history
                VALUES (p_tenant, p_work, coalesce(previous.revision, 0) + 1,
                    p_kind, p_at, next_snapshot, coalesce(previous.from_admission, p_kind = 'admitted'), p_decision, p_actor, p_evidence);
            END
            $$;

            CREATE OR REPLACE FUNCTION strategos_allocation.log_admitted_work() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE
                rec record;
            BEGIN
                IF EXISTS (
                    SELECT 1
                    FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL) AS o
                    JOIN (SELECT tenant, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) AS n
                        USING (tenant, invocation_id)) THEN
                    INSERT INTO strategos_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                    SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                        jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                        true
                    FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL) AS o
                    JOIN (SELECT * FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) AS n
                        USING (tenant, invocation_id);
                END IF;

                FOR rec IN
                    SELECT DISTINCT n.tenant, n.work_id
                    FROM (SELECT tenant, invocation_id FROM old_rows WHERE fast_claim) AS o
                    JOIN (SELECT tenant, invocation_id, work_id FROM new_rows WHERE NOT fast_claim AND work_id IS NOT NULL) AS n
                        USING (tenant, invocation_id)
                LOOP
                    PERFORM strategos_allocation.materialize_fast_claim_history(rec.tenant, rec.work_id);
                END LOOP;

                IF EXISTS (
                    SELECT 1
                    FROM (SELECT tenant, invocation_id, pool, dispatch_shard FROM old_rows WHERE outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS o
                    JOIN (SELECT tenant, invocation_id FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) AS n
                        USING (tenant, invocation_id)) THEN
                    UPDATE strategos_allocation.pool_shard AS ps
                    SET active_count = greatest(0, ps.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, o.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                        FROM new_rows AS n
                        JOIN old_rows AS o USING (tenant, invocation_id)
                        WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NOT NULL
                          AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard IS NOT NULL
                        GROUP BY o.pool, o.dispatch_shard
                    ) AS d
                    WHERE ps.pool = d.pool AND ps.shard = d.shard;

                    UPDATE strategos_allocation.pool_shard_key AS psk
                    SET active_count = greatest(0, psk.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, o.dispatch_shard::integer AS shard, o.tenant, coalesce(o.fairness_key, '') AS key, count(*)::integer AS cnt
                        FROM new_rows AS n
                        JOIN old_rows AS o USING (tenant, invocation_id)
                        WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NOT NULL
                          AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard IS NOT NULL
                        GROUP BY o.pool, o.dispatch_shard, o.tenant, coalesce(o.fairness_key, '')
                    ) AS d
                    WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key;
                END IF;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION strategos_allocation.log_work_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE
                rec record;
            BEGIN
                IF NOT EXISTS (
                    SELECT 1
                    FROM new_rows AS nr
                    WHERE nr.kind = 2
                       OR (nr.kind = 1 AND (nr.sequence > 1 OR nr.attempt > 1 OR NOT EXISTS (
                           SELECT 1 FROM strategos_allocation.intent AS i
                           WHERE i.tenant = nr.tenant AND i.work_id = nr.work_id AND i.fast_claim)))) THEN
                    RETURN NULL;
                END IF;

                FOR rec IN
                    SELECT DISTINCT nr.tenant, nr.work_id
                    FROM new_rows AS nr
                    WHERE nr.kind IN (1, 2)
                      AND (nr.sequence > 1 OR nr.attempt > 1)
                      AND NOT EXISTS (
                          SELECT 1 FROM strategos_allocation.work_history AS h
                          WHERE h.tenant = nr.tenant AND h.work_id = nr.work_id)
                      AND EXISTS (
                          SELECT 1 FROM strategos_allocation.attempt_event AS a
                          WHERE a.tenant = nr.tenant AND a.work_id = nr.work_id AND a.sequence = 1 AND a.kind = 1)
                LOOP
                    PERFORM strategos_allocation.materialize_fast_claim_history(rec.tenant, rec.work_id);
                    UPDATE strategos_allocation.intent
                    SET fast_claim = false
                    WHERE tenant = rec.tenant AND work_id = rec.work_id AND fast_claim;
                END LOOP;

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
                FROM (
                    SELECT nr.*
                    FROM new_rows AS nr
                    JOIN strategos_allocation.intent AS i ON i.tenant = nr.tenant AND i.work_id = nr.work_id
                    WHERE nr.kind IN (1, 2)
                      AND NOT (nr.kind = 1 AND nr.sequence = 1 AND nr.attempt = 1 AND i.fast_claim)
                ) AS n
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
            DECLARE
                rec record;
            BEGIN
                IF NOT EXISTS (
                    SELECT 1
                    FROM new_rows AS nr
                    LEFT JOIN strategos_allocation.intent AS i ON i.tenant = nr.tenant AND i.work_id = nr.work_id
                    WHERE NOT (coalesce(i.fast_claim, false) AND nr.lease_id IS NOT NULL AND nr.revision = 1)) THEN
                    RETURN NULL;
                END IF;

                FOR rec IN
                    SELECT DISTINCT nr.tenant, nr.work_id
                    FROM new_rows AS nr
                    JOIN strategos_allocation.intent AS i ON i.tenant = nr.tenant AND i.work_id = nr.work_id
                    WHERE i.fast_claim
                      AND NOT (nr.lease_id IS NOT NULL AND nr.revision = 1)
                LOOP
                    PERFORM strategos_allocation.materialize_fast_claim_history(rec.tenant, rec.work_id);
                    UPDATE strategos_allocation.intent
                    SET fast_claim = false
                    WHERE tenant = rec.tenant AND work_id = rec.work_id AND fast_claim;
                END LOOP;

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
                FROM (
                    SELECT nr.*
                    FROM new_rows AS nr
                    JOIN strategos_allocation.intent AS i ON i.tenant = nr.tenant AND i.work_id = nr.work_id
                    WHERE NOT (i.fast_claim AND nr.lease_id IS NOT NULL AND nr.revision = 1)
                ) AS n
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

            CREATE OR REPLACE FUNCTION strategos_allocation.grant_workflow_batch(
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
                    WHERE p.pool = p_pool;
                    IF NOT FOUND THEN
                        RETURN;
                    END IF;
                    IF (coalesce(rotation.virtual_policy, ''), rotation.relaxed_version, rotation.relaxed_sizing_input,
                        rotation.relaxed_explicit, rotation.relaxed_stripes, coalesce(rotation.fairness_pending, 0),
                        coalesce(rotation.fairness_concurrency, 0))
                        IS DISTINCT FROM (p_ordering, p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit,
                            p_relaxed_stripes, p_key_pending, p_key_cap) THEN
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
                FOR UPDATE;
                IF NOT FOUND THEN
                    RETURN;
                END IF;
                IF (coalesce(rotation.virtual_policy, ''), rotation.relaxed_version, rotation.relaxed_sizing_input,
                    rotation.relaxed_explicit, rotation.relaxed_stripes, coalesce(rotation.fairness_pending, 0),
                    coalesce(rotation.fairness_concurrency, 0))
                    IS DISTINCT FROM (p_ordering, p_relaxed_version, p_relaxed_sizing, p_relaxed_explicit,
                        p_relaxed_stripes, p_key_pending, p_key_cap) THEN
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
                            WHERE p.pool = p_pool AND p.dispatch_stripe = -2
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
                            WHERE p.pool = p_pool AND p.dispatch_stripe = -1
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
                                  AND p.dispatch_stripe >= 0
                                  AND (NOT rotate_keys OR p.dispatch_key <> '')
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
                                                AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
                                              ORDER BY p.dispatch_rank, p.position
                                              LIMIT 1)
                                             UNION ALL
                                             (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                              FROM strategos_allocation.workflow_pending AS p
                                              WHERE draw_b <> draw_a
                                                AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                                AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
                                              ORDER BY p.dispatch_rank, p.position
                                              LIMIT 1)
                                         ) AS s
                                         ORDER BY s.rank, s.position
                                         LIMIT 1)
                                        UNION ALL
                                        (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                         FROM strategos_allocation.workflow_pending AS p
                                         WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                           AND p.dispatch_stripe >= draw_origin AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
                                         ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                         LIMIT 1)
                                        UNION ALL
                                        (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                         FROM strategos_allocation.workflow_pending AS p
                                         WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                           AND p.dispatch_stripe >= 0 AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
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
                                      AND p.dispatch_stripe >= 0 AND p.dispatch_key <> ''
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
                                        AND p.dispatch_stripe >= 0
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
                                            AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
                                          ORDER BY p.dispatch_rank, p.position
                                          LIMIT 1)
                                         UNION ALL
                                         (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.dispatch_rank AS rank
                                          FROM strategos_allocation.workflow_pending AS p
                                          WHERE draw_b <> draw_a
                                            AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane AND p.dispatch_stripe = draw_b
                                            AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
                                          ORDER BY p.dispatch_rank, p.position
                                          LIMIT 1)
                                     ) AS s
                                     ORDER BY s.rank, s.position
                                     LIMIT 1)
                                    UNION ALL
                                    (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                     FROM strategos_allocation.workflow_pending AS p
                                     WHERE p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                       AND p.dispatch_stripe >= draw_origin AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
                                     ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                     LIMIT 1)
                                    UNION ALL
                                    (SELECT p.invocation_id, p.position, p.dispatch_scope AS scope, p.dispatch_generation AS generation
                                     FROM strategos_allocation.workflow_pending AS p
                                     WHERE draw_origin > 0 AND p.pool = p_pool AND p.tenant = picked_tenant AND p.dispatch_key = picked_lane
                                       AND p.dispatch_stripe >= 0 AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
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
                            WHERE p.pool = p_pool AND p.dispatch_stripe = -2 AND NOT (p.invocation_id = ANY(visits))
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
                            WHERE p.pool = p_pool AND p.dispatch_stripe = -1 AND NOT (p.invocation_id = ANY(visits))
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
                              AND p.dispatch_stripe >= 0
                              AND (NOT rotate_keys OR p.dispatch_key <> '')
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
                                        AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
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
                                        AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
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
                                   AND p.dispatch_stripe >= draw_origin AND p.dispatch_stripe >= 0 AND NOT (p.invocation_id = ANY(visits))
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
                                   AND p.dispatch_stripe >= 0 AND p.dispatch_stripe < draw_origin AND NOT (p.invocation_id = ANY(visits))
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
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS admitted
                ), plan AS MATERIALIZED (
                    SELECT s.tenant, s.lane_key, s.vid, s.pos, s.turn, s.ord,
                           strategos_allocation.work_uuid_v7(t.admitted, s.ord) AS wid,
                           CASE WHEN p_claim THEN gen_random_uuid() END AS lid,
                           t.admitted
                    FROM unnest(tenants, lanes, visits, positions, turns) WITH ORDINALITY AS s(tenant, lane_key, vid, pos, turn, ord)
                    CROSS JOIN timing AS t
                ), changed AS (
                    UPDATE strategos_allocation.intent AS i
                    SET work_id = p.wid,
                        admitted_at = p.admitted,
                        supervisor_waiting = false,
                        fast_claim = p_claim,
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

            CREATE OR REPLACE FUNCTION strategos_allocation.grant_relaxed_shard_core(
                p_pool text,
                p_owner_shard integer,
                p_stripe_start integer,
                p_stripe_end integer,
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
            LANGUAGE plpgsql AS $$
            DECLARE
                sr strategos_allocation.pool_shard%ROWTYPE;
                room integer;
                pool_cap integer;
                pool_open integer;
                span integer;
                next_rng bigint;
                h1 bit(64);
                h2 bit(64);
                draw_a integer;
                draw_b integer;
                batch_now timestamptz := clock_timestamp();
                sole_tenant text;
                tenant_count integer;
                rotate_keys boolean := (p_key_cap > 0);
            BEGIN
                SELECT * INTO sr
                FROM strategos_allocation.pool_shard AS ps
                WHERE ps.pool = p_pool AND ps.shard = p_owner_shard
                FOR UPDATE;
                IF NOT FOUND THEN RETURN; END IF;

                SELECT workflow_capacity INTO pool_cap
                FROM strategos_allocation.pool
                WHERE pool = p_pool;

                SELECT count(*)::integer INTO pool_open
                FROM strategos_allocation.intent AS i
                WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL;

                room := least(p_wanted, sr.capacity - sr.active_count, greatest(0, pool_cap - pool_open));
                IF room <= 0 THEN RETURN; END IF;

                span := p_stripe_end - p_stripe_start + 1;
                next_rng := sr.rng_state + 1;
                IF span <= 1 THEN
                    draw_a := p_stripe_start;
                    draw_b := p_stripe_start;
                ELSE
                    h1 := strategos_allocation.dispatch_multiply((next_rng::bit(64)) # ((next_rng::bit(64)) >> 30), 13787848793156543929);
                    draw_a := p_stripe_start + (((h1 # (h1 >> 31))::bigint) & (span - 1))::integer;
                    h2 := strategos_allocation.dispatch_multiply(h1 # (h1 >> 27), 10723151780598845931);
                    draw_b := p_stripe_start + (((h2 # (h2 >> 31))::bigint) & (span - 1))::integer;
                END IF;

                IF NOT rotate_keys AND sr.capacity <= sr.tenant_capacity THEN
                    SELECT count(*)::integer, min(t.tenant)
                    INTO tenant_count, sole_tenant
                    FROM (
                        SELECT wt.tenant
                        FROM strategos_allocation.workflow_key_turn AS wt
                        WHERE wt.pool = p_pool AND wt.key = ''
                        LIMIT 2
                    ) AS t;

                    IF tenant_count = 0 THEN RETURN; END IF;

                    IF tenant_count = 1 THEN
                        RETURN QUERY
                        WITH front AS MATERIALIZED (
                            SELECT c.invocation_id, c.position, c.dispatch_rank, c.dispatch_scope, c.dispatch_generation, c.dispatch_deadline,
                                   row_number() OVER () AS ord
                            FROM (
                                (SELECT ts.invocation_id, ts.position, ts.dispatch_rank, ts.dispatch_scope, ts.dispatch_generation, ts.dispatch_deadline
                                 FROM (
                                     (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                                      FROM strategos_allocation.workflow_pending AS p
                                      WHERE p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                                        AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                        AND p.dispatch_deadline > batch_now
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT room)
                                     UNION ALL
                                     (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                                      FROM strategos_allocation.workflow_pending AS p
                                      WHERE draw_b <> draw_a AND p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                                        AND p.dispatch_stripe = draw_b AND p.dispatch_stripe >= 0
                                        AND p.dispatch_deadline > batch_now
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT room)
                                 ) AS ts
                                 ORDER BY ts.dispatch_rank, ts.position
                                 LIMIT room)
                                UNION ALL
                                (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                                 FROM strategos_allocation.workflow_pending AS p
                                 WHERE p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                                   AND p.dispatch_stripe >= p_stripe_start AND p.dispatch_stripe <= p_stripe_end
                                   AND p.dispatch_stripe >= 0
                                   AND p.dispatch_stripe <> draw_a AND p.dispatch_stripe <> draw_b
                                   AND p.dispatch_deadline > batch_now
                                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                 LIMIT room)
                            ) AS c
                            LIMIT room
                        ), scopes AS MATERIALIZED (
                            SELECT DISTINCT f.dispatch_scope AS scope, f.dispatch_generation AS generation
                            FROM front AS f
                        ), fences AS MATERIALIZED (
                            SELECT g.scope, g.generation
                            FROM strategos_allocation.generation AS g
                            JOIN scopes AS s ON g.tenant = sole_tenant AND g.scope = s.scope AND g.generation = s.generation
                            ORDER BY g.scope
                            FOR SHARE OF g SKIP LOCKED
                        ), locked AS MATERIALIZED (
                            SELECT f.invocation_id, f.position, f.dispatch_rank, f.ord,
                                   strategos_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                                   CASE WHEN p_claim THEN gen_random_uuid() END AS lid,
                                   batch_now AS admitted
                            FROM front AS f
                            JOIN fences AS g
                              ON g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                            JOIN strategos_allocation.intent AS i
                              ON i.tenant = sole_tenant AND i.invocation_id = f.invocation_id
                            JOIN strategos_allocation.workflow_pending AS p
                              ON p.tenant = sole_tenant AND p.invocation_id = f.invocation_id
                            WHERE p.pool = p_pool AND i.work_id IS NULL AND i.deadline > batch_now
                              AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                              AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                            ORDER BY f.ord
                            FOR UPDATE OF i, p SKIP LOCKED
                        ), changed AS MATERIALIZED (
                            UPDATE strategos_allocation.intent AS i
                            SET work_id = l.wid,
                                admitted_at = l.admitted,
                                supervisor_waiting = false,
                                fast_claim = p_claim,
                                dispatch_shard = p_owner_shard::smallint,
                                receipt_replay_until = CASE WHEN p_retention > interval '0' THEN l.admitted + p_retention END,
                                external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i.external_recheck_at END,
                                lease_id = CASE WHEN p_claim THEN l.lid ELSE i.lease_id END,
                                lease_expires_at = CASE WHEN p_claim THEN l.admitted + p_lease_duration ELSE i.lease_expires_at END
                            FROM locked AS l
                            WHERE i.tenant = sole_tenant AND i.invocation_id = l.invocation_id AND i.work_id IS NULL
                            RETURNING i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at, l.dispatch_rank, l.ord
                        ), log AS (
                            INSERT INTO strategos_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint)
                            SELECT c.tenant, c.work_id, 1, 1, 1, c.admitted_at, sha256(uuid_send(c.lease_id))
                            FROM changed AS c
                            WHERE p_claim
                        ), retire AS (
                            DELETE FROM strategos_allocation.workflow_pending AS q
                            USING changed AS c
                            WHERE q.tenant = c.tenant AND q.invocation_id = c.invocation_id
                        ), upd_shard AS (
                            UPDATE strategos_allocation.pool_shard AS ps
                            SET active_count = ps.active_count + (SELECT count(*)::integer FROM changed),
                                rng_state = next_rng
                            WHERE ps.pool = p_pool AND ps.shard = p_owner_shard
                        )
                        SELECT c.tenant, c.invocation_id, c.work_id, c.admitted_at, c.lease_id, c.payload, c.lease_expires_at, c.dispatch_rank, p_owner_shard
                        FROM changed AS c
                        ORDER BY c.ord;
                        RETURN;
                    END IF;
                END IF;

                RETURN QUERY
                WITH tenant_totals AS MATERIALIZED (
                    SELECT psk.tenant, sum(psk.active_count)::integer AS tenant_active
                    FROM strategos_allocation.pool_shard_key AS psk
                    WHERE psk.pool = p_pool AND psk.shard = p_owner_shard
                    GROUP BY psk.tenant
                ), pool_key_totals AS MATERIALIZED (
                    SELECT psk.tenant, psk.key, sum(psk.active_count)::integer AS pool_active
                    FROM strategos_allocation.pool_shard_key AS psk
                    WHERE psk.pool = p_pool
                    GROUP BY psk.tenant, psk.key
                ), eligible_keys AS MATERIALIZED (
                    SELECT psk.tenant,
                           psk.key,
                           psk.active_count,
                           psk.last_turn,
                           h.position AS head_pos,
                           tt.tenant_active,
                           coalesce(pkt.pool_active, psk.active_count)::integer AS pool_key_active
                    FROM strategos_allocation.pool_shard_key AS psk
                    JOIN tenant_totals AS tt ON tt.tenant = psk.tenant
                    LEFT JOIN pool_key_totals AS pkt ON pkt.tenant = psk.tenant AND pkt.key = psk.key
                    CROSS JOIN LATERAL (
                        SELECT p.position
                        FROM strategos_allocation.workflow_pending AS p
                        WHERE p.pool = p_pool AND p.tenant = psk.tenant AND p.dispatch_key = psk.key
                          AND p.dispatch_stripe >= p_stripe_start AND p.dispatch_stripe <= p_stripe_end
                          AND p.dispatch_stripe >= 0
                          AND (NOT rotate_keys OR p.dispatch_key <> '')
                          AND p.dispatch_deadline > batch_now
                        ORDER BY p.position
                        LIMIT 1
                    ) AS h
                    WHERE psk.pool = p_pool AND psk.shard = p_owner_shard
                      AND (NOT rotate_keys OR (psk.active_count < sr.key_capacity AND coalesce(pkt.pool_active, psk.active_count) < p_key_cap))
                ), ready_keys AS MATERIALIZED (
                    SELECT ek.tenant,
                           ek.key,
                           greatest(0, sr.tenant_capacity - ek.tenant_active)::integer AS tenant_room,
                           CASE
                               WHEN rotate_keys THEN least(greatest(0, sr.key_capacity - ek.active_count), greatest(0, p_key_cap - ek.pool_key_active))
                               ELSE greatest(0, sr.tenant_capacity - ek.tenant_active)
                           END::integer AS key_room,
                           row_number() OVER (
                               ORDER BY ek.tenant COLLATE "C",
                                        CASE WHEN rotate_keys THEN greatest(ek.head_pos, ek.last_turn) ELSE 0 END,
                                        ek.key COLLATE "C"
                           )::integer AS key_ord,
                           count(*) OVER ()::integer AS key_total
                    FROM eligible_keys AS ek
                    WHERE ek.tenant_active < sr.tenant_capacity
                ), key_picks AS MATERIALIZED (
                    SELECT rk.tenant,
                           rk.key,
                           rk.key_ord,
                           rk.tenant_room,
                           kp.invocation_id,
                           kp.position,
                           kp.dispatch_rank,
                           kp.dispatch_scope,
                           kp.dispatch_generation,
                           kp.dispatch_deadline,
                           row_number() OVER (PARTITION BY rk.tenant, rk.key ORDER BY kp.pick_ord)::integer AS round_ord
                    FROM ready_keys AS rk
                    CROSS JOIN LATERAL (
                        SELECT least(rk.key_room, greatest(1, (room + rk.key_total - 1) / rk.key_total)) AS quota
                    ) AS q
                    CROSS JOIN LATERAL (
                        SELECT c.*, row_number() OVER () AS pick_ord
                        FROM (
                            (SELECT ts.invocation_id, ts.position, ts.dispatch_rank, ts.dispatch_scope, ts.dispatch_generation, ts.dispatch_deadline
                             FROM (
                                 (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                                  FROM strategos_allocation.workflow_pending AS p
                                  WHERE p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                                    AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                    AND p.dispatch_deadline > batch_now
                                  ORDER BY p.dispatch_rank, p.position
                                  LIMIT q.quota)
                                 UNION ALL
                                 (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                                  FROM strategos_allocation.workflow_pending AS p
                                  WHERE draw_b <> draw_a AND p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                                    AND p.dispatch_stripe = draw_b AND p.dispatch_stripe >= 0
                                    AND p.dispatch_deadline > batch_now
                                  ORDER BY p.dispatch_rank, p.position
                                  LIMIT q.quota)
                             ) AS ts
                             ORDER BY ts.dispatch_rank, ts.position
                             LIMIT q.quota)
                            UNION ALL
                            (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                             FROM strategos_allocation.workflow_pending AS p
                             WHERE p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                               AND p.dispatch_stripe >= p_stripe_start AND p.dispatch_stripe <= p_stripe_end
                               AND p.dispatch_stripe >= 0
                               AND p.dispatch_stripe <> draw_a AND p.dispatch_stripe <> draw_b
                               AND p.dispatch_deadline > batch_now
                             ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                             LIMIT q.quota)
                        ) AS c
                        LIMIT q.quota
                    ) AS kp
                ), tenant_capped AS MATERIALIZED (
                    SELECT kp.*,
                           row_number() OVER (PARTITION BY kp.tenant ORDER BY kp.round_ord, kp.key_ord) AS t_seq
                    FROM key_picks AS kp
                ), front AS MATERIALIZED (
                    SELECT tc.tenant, tc.key, tc.invocation_id, tc.position, tc.dispatch_rank,
                           tc.dispatch_scope, tc.dispatch_generation, tc.dispatch_deadline,
                           row_number() OVER (ORDER BY tc.round_ord, tc.key_ord)::integer AS ord
                    FROM tenant_capped AS tc
                    WHERE tc.t_seq <= tc.tenant_room
                    ORDER BY tc.round_ord, tc.key_ord
                    LIMIT room
                ), scopes AS MATERIALIZED (
                    SELECT DISTINCT f.tenant, f.dispatch_scope AS scope, f.dispatch_generation AS generation
                    FROM front AS f
                ), fences AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM strategos_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g SKIP LOCKED
                ), locked AS MATERIALIZED (
                    SELECT f.tenant, f.key, f.invocation_id, f.position, f.dispatch_rank, f.ord,
                           strategos_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                           CASE WHEN p_claim THEN gen_random_uuid() END AS lid,
                           batch_now AS admitted
                    FROM front AS f
                    JOIN fences AS g
                      ON g.tenant = f.tenant AND g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                    JOIN strategos_allocation.intent AS i
                      ON i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                    JOIN strategos_allocation.workflow_pending AS p
                      ON p.tenant = f.tenant AND p.invocation_id = f.invocation_id
                    WHERE p.pool = p_pool AND i.work_id IS NULL AND i.deadline > batch_now
                      AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                      AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                    ORDER BY f.ord
                    FOR UPDATE OF i, p SKIP LOCKED
                ), changed AS MATERIALIZED (
                    UPDATE strategos_allocation.intent AS i
                    SET work_id = l.wid,
                        admitted_at = l.admitted,
                        supervisor_waiting = false,
                        fast_claim = p_claim,
                        dispatch_shard = p_owner_shard::smallint,
                        receipt_replay_until = CASE WHEN p_retention > interval '0' THEN l.admitted + p_retention END,
                        external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i.external_recheck_at END,
                        lease_id = CASE WHEN p_claim THEN l.lid ELSE i.lease_id END,
                        lease_expires_at = CASE WHEN p_claim THEN l.admitted + p_lease_duration ELSE i.lease_expires_at END
                    FROM locked AS l
                    WHERE i.tenant = l.tenant AND i.invocation_id = l.invocation_id AND i.work_id IS NULL
                    RETURNING i.tenant, l.key, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at, l.dispatch_rank, l.ord
                ), log AS (
                    INSERT INTO strategos_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint)
                    SELECT c.tenant, c.work_id, 1, 1, 1, c.admitted_at, sha256(uuid_send(c.lease_id))
                    FROM changed AS c
                    WHERE p_claim
                ), retire AS (
                    DELETE FROM strategos_allocation.workflow_pending AS q
                    USING changed AS c
                    WHERE q.tenant = c.tenant AND q.invocation_id = c.invocation_id
                ), upd_key AS (
                    UPDATE strategos_allocation.pool_shard_key AS psk
                    SET active_count = psk.active_count + g.cnt,
                        last_turn = CASE WHEN rotate_keys
                            THEN nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position'))
                            ELSE psk.last_turn END
                    FROM (
                        SELECT c.tenant, c.key, count(*)::integer AS cnt, max(c.ord) AS last_ord
                        FROM changed AS c
                        GROUP BY c.tenant, c.key
                        ORDER BY max(c.ord)
                    ) AS g
                    WHERE psk.pool = p_pool AND psk.shard = p_owner_shard AND psk.tenant = g.tenant AND psk.key = g.key
                ), upd_shard AS (
                    UPDATE strategos_allocation.pool_shard AS ps
                    SET active_count = ps.active_count + (SELECT count(*)::integer FROM changed),
                        rng_state = next_rng
                    WHERE ps.pool = p_pool AND ps.shard = p_owner_shard
                )
                SELECT c.tenant, c.invocation_id, c.work_id, c.admitted_at, c.lease_id, c.payload, c.lease_expires_at, c.dispatch_rank, p_owner_shard
                FROM changed AS c
                ORDER BY c.ord;
            END
            $$;

            CREATE OR REPLACE FUNCTION strategos_allocation.handoff_relaxed_shard_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[],
                p_pool text,
                p_shard integer,
                p_wanted integer,
                p_replace_accepted_only boolean,
                p_key_cap integer,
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
                lease_expires_at timestamptz,
                dispatch_rank bigint,
                assigned_shard integer)
            LANGUAGE plpgsql AS $$
            DECLARE
                sr strategos_allocation.pool_shard%ROWTYPE;
                span integer;
                next_rng bigint;
                h1 bit(64);
                h2 bit(64);
                draw_a integer;
                draw_b integer;
                batch_now timestamptz := clock_timestamp();
                rotate_keys boolean := (p_key_cap > 0);
                sole_tenant text;
                tenant_count integer := 2;
                total_rows integer := 0;
                comp_count integer := 0;
                granted_count integer := 0;
                remaining_wanted integer;
                steal_budget integer;
                rec record;
            BEGIN
                SELECT * INTO sr
                FROM strategos_allocation.pool_shard AS ps
                WHERE ps.pool = p_pool AND ps.shard = p_shard
                FOR UPDATE;
                IF NOT FOUND THEN
                    RETURN QUERY
                    SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz, 0::bigint, 0
                    FROM strategos_allocation.complete_relaxed_shard_batch(
                        p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons, p_pool) AS c;
                    RETURN;
                END IF;

                IF p_wanted <= 0 THEN
                    RETURN QUERY
                    SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz, 0::bigint, 0
                    FROM strategos_allocation.complete_relaxed_shard_batch(
                        p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons, p_pool) AS c;
                    RETURN;
                END IF;

                span := sr.stripe_end - sr.stripe_start + 1;
                next_rng := sr.rng_state + 1;
                IF span <= 1 THEN
                    draw_a := sr.stripe_start;
                    draw_b := sr.stripe_start;
                ELSE
                    h1 := strategos_allocation.dispatch_multiply((next_rng::bit(64)) # ((next_rng::bit(64)) >> 30), 13787848793156543929);
                    draw_a := sr.stripe_start + (((h1 # (h1 >> 31))::bigint) & (span - 1))::integer;
                    h2 := strategos_allocation.dispatch_multiply(h1 # (h1 >> 27), 10723151780598845931);
                    draw_b := sr.stripe_start + (((h2 # (h2 >> 31))::bigint) & (span - 1))::integer;
                END IF;

                IF NOT rotate_keys AND sr.capacity <= sr.tenant_capacity THEN
                    SELECT count(*)::integer, min(t.tenant)
                    INTO tenant_count, sole_tenant
                    FROM (
                        SELECT wt.tenant
                        FROM strategos_allocation.workflow_key_turn AS wt
                        WHERE wt.pool = p_pool AND wt.key = ''
                        LIMIT 2
                    ) AS t;
                END IF;

                IF tenant_count = 0 THEN
                    RETURN QUERY
                    SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz, 0::bigint, 0
                    FROM strategos_allocation.complete_relaxed_shard_batch(
                        p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons, p_pool) AS c;
                    RETURN;
                END IF;

                IF tenant_count = 1 THEN
                    FOR rec IN (
                    WITH comp_inputs AS MATERIALIZED (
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
                          AND i.pool = p_pool
                          AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lid
                          AND i.lease_expires_at > clock_timestamp()
                        ORDER BY a.tn, a.wid, a.ord
                    ), comp_scopes AS MATERIALIZED (
                        SELECT DISTINCT i.tenant, i.scope, i.generation
                        FROM comp_inputs AS a
                        JOIN strategos_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                    ), comp_fences AS MATERIALIZED (
                        SELECT g.tenant, g.scope, g.generation
                        FROM strategos_allocation.generation AS g
                        JOIN comp_scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.tenant, g.scope
                        FOR SHARE OF g
                    ), comp_prior_locked AS MATERIALIZED (
                        SELECT i.ctid AS intent_tid, i.tenant, i.work_id, i.dispatch_shard, i.fast_claim,
                               i.lease_expires_at,
                               a.kind, a.result_ref, a.reason, a.lease_id
                        FROM comp_inputs AS a
                        JOIN strategos_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                        JOIN comp_fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                        WHERE i.pool = p_pool AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lease_id
                        ORDER BY i.tenant, i.work_id
                        FOR NO KEY UPDATE OF i
                    ), comp_prior AS MATERIALIZED (
                        SELECT c.intent_tid, c.tenant, c.work_id, c.dispatch_shard, c.fast_claim, c.kind, c.result_ref, c.reason, c.lease_id
                        FROM comp_prior_locked AS c
                        WHERE c.lease_expires_at > clock_timestamp()
                    ), grant_room AS MATERIALIZED (
                        SELECT CASE
                            WHEN (SELECT count(*) FROM comp_prior) = 0 THEN 0
                            ELSE least(
                                CASE WHEN p_replace_accepted_only
                                    THEN least(p_wanted, (SELECT count(*)::integer FROM comp_prior))
                                    ELSE p_wanted END,
                                greatest(0, sr.capacity - greatest(0, sr.active_count - (SELECT count(*)::integer FROM comp_prior WHERE dispatch_shard = p_shard))))
                        END::integer AS room
                    ), front AS MATERIALIZED (
                        SELECT c.invocation_id, c.position, c.dispatch_rank, c.dispatch_scope, c.dispatch_generation,
                               row_number() OVER ()::integer AS ord
                        FROM grant_room AS gr
                        CROSS JOIN LATERAL (
                            (SELECT ts.invocation_id, ts.position, ts.dispatch_rank, ts.dispatch_scope, ts.dispatch_generation
                             FROM (
                                 (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                                  FROM strategos_allocation.workflow_pending AS p
                                  WHERE gr.room > 0 AND p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                                    AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                    AND p.dispatch_deadline > batch_now
                                  ORDER BY p.dispatch_rank, p.position
                                  LIMIT gr.room)
                                 UNION ALL
                                 (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                                  FROM strategos_allocation.workflow_pending AS p
                                  WHERE gr.room > 0 AND draw_b <> draw_a AND p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                                    AND p.dispatch_stripe = draw_b AND p.dispatch_stripe >= 0
                                    AND p.dispatch_deadline > batch_now
                                  ORDER BY p.dispatch_rank, p.position
                                  LIMIT gr.room)
                             ) AS ts
                             ORDER BY ts.dispatch_rank, ts.position
                             LIMIT gr.room)
                            UNION ALL
                            (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                             FROM strategos_allocation.workflow_pending AS p
                             WHERE gr.room > 0 AND p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                               AND p.dispatch_stripe >= sr.stripe_start AND p.dispatch_stripe <= sr.stripe_end
                               AND p.dispatch_stripe >= 0
                               AND p.dispatch_stripe <> draw_a AND p.dispatch_stripe <> draw_b
                               AND p.dispatch_deadline > batch_now
                             ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                             LIMIT gr.room)
                        ) AS c
                        WHERE gr.room > 0
                        LIMIT (SELECT room FROM grant_room)
                    ), grant_scopes AS MATERIALIZED (
                        SELECT DISTINCT f.dispatch_scope AS scope, f.dispatch_generation AS generation
                        FROM front AS f
                    ), grant_fences AS MATERIALIZED (
                        SELECT g.scope, g.generation
                        FROM strategos_allocation.generation AS g
                        JOIN grant_scopes AS s ON g.tenant = sole_tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.scope
                        FOR SHARE OF g SKIP LOCKED
                    ), grant_locked AS MATERIALIZED (
                        SELECT i.ctid AS intent_tid, p.ctid AS pending_tid, f.invocation_id, f.dispatch_rank, f.ord,
                               strategos_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                               CASE WHEN p_claim THEN gen_random_uuid() END AS lid
                        FROM front AS f
                        JOIN grant_fences AS g ON g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                        JOIN strategos_allocation.intent AS i ON i.tenant = sole_tenant AND i.invocation_id = f.invocation_id
                        JOIN strategos_allocation.workflow_pending AS p ON p.tenant = sole_tenant AND p.invocation_id = f.invocation_id
                        WHERE p.pool = p_pool AND i.work_id IS NULL AND i.deadline > batch_now
                          AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                          AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                        ORDER BY f.ord
                        FOR UPDATE OF i, p SKIP LOCKED
                    ), delta AS MATERIALIZED (
                        SELECT true AS op_complete, pr.intent_tid, NULL::tid AS pending_tid,
                               pr.tenant, NULL::uuid AS invocation_id, pr.work_id AS wid, pr.lease_id AS lid,
                               pr.kind, pr.result_ref, pr.reason, pr.dispatch_shard, pr.fast_claim,
                               0::bigint AS dispatch_rank, 0 AS ord
                        FROM comp_prior AS pr
                        UNION ALL
                        SELECT false AS op_complete, gl.intent_tid, gl.pending_tid,
                               sole_tenant AS tenant, gl.invocation_id, gl.wid, gl.lid,
                               0::smallint AS kind, NULL::text AS result_ref, NULL::text AS reason, NULL::smallint AS dispatch_shard, p_claim AS fast_claim,
                               gl.dispatch_rank, gl.ord
                        FROM grant_locked AS gl
                    ), all_updated AS MATERIALIZED (
                        UPDATE strategos_allocation.intent AS i
                        SET work_id = CASE WHEN d.op_complete THEN i.work_id ELSE d.wid END,
                            admitted_at = CASE WHEN d.op_complete THEN i.admitted_at ELSE batch_now END,
                            supervisor_waiting = CASE WHEN d.op_complete THEN i.supervisor_waiting ELSE false END,
                            fast_claim = CASE WHEN d.op_complete THEN i.fast_claim ELSE p_claim END,
                            dispatch_shard = CASE WHEN d.op_complete THEN NULL ELSE p_shard::smallint END,
                            receipt_replay_until = CASE
                                WHEN d.op_complete THEN i.receipt_replay_until
                                WHEN p_retention > interval '0' THEN batch_now + p_retention
                            END,
                            external_recheck_at = CASE
                                WHEN d.op_complete THEN NULL
                                WHEN p_claim THEN NULL
                                ELSE i.external_recheck_at
                            END,
                            outcome_kind = CASE WHEN d.op_complete THEN d.kind ELSE i.outcome_kind END,
                            revision = CASE WHEN d.op_complete THEN i.revision + 1 ELSE i.revision END,
                            lease_id = CASE
                                WHEN d.op_complete THEN NULL
                                WHEN p_claim THEN d.lid
                                ELSE i.lease_id
                            END,
                            lease_expires_at = CASE
                                WHEN d.op_complete THEN NULL
                                WHEN p_claim THEN batch_now + p_lease_duration
                                ELSE i.lease_expires_at
                            END
                        FROM delta AS d
                        WHERE i.ctid = d.intent_tid
                          AND ((d.op_complete AND i.outcome_kind IS NULL) OR (NOT d.op_complete AND i.work_id IS NULL))
                        RETURNING d.op_complete, d.pending_tid, i.tenant, i.invocation_id, i.work_id, i.revision,
                                  d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                                  d.dispatch_shard, d.fast_claim, d.dispatch_rank, d.ord
                    ), written_outcomes AS MATERIALIZED (
                        INSERT INTO strategos_allocation.outcome
                            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                        SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, batch_now
                        FROM all_updated AS u
                        WHERE u.op_complete
                        RETURNING strategos_allocation.outcome.tenant, strategos_allocation.outcome.work_id,
                                  strategos_allocation.outcome.revision, strategos_allocation.outcome.recorded_at
                    ), all_journal AS (
                        INSERT INTO strategos_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
                        SELECT u.tenant, u.work_id, 2, 1, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        WHERE u.op_complete AND u.fast_claim
                        UNION ALL
                        SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        CROSS JOIN LATERAL (
                            SELECT a.sequence, a.attempt, a.lease_fingerprint
                            FROM strategos_allocation.attempt_event AS a
                            WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                            ORDER BY a.sequence DESC
                            LIMIT 1
                        ) AS e
                        WHERE u.op_complete AND NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lid))
                        UNION ALL
                        SELECT u.tenant, u.work_id, 1, 1, 1, batch_now, sha256(uuid_send(u.lid)), NULL::bigint
                        FROM all_updated AS u
                        WHERE NOT u.op_complete AND p_claim
                    ), retire_pending AS (
                        DELETE FROM strategos_allocation.workflow_pending AS q
                        USING all_updated AS u
                        WHERE NOT u.op_complete AND q.ctid = u.pending_tid
                    ), upd_own_shard AS (
                        UPDATE strategos_allocation.pool_shard AS ps
                        SET active_count = greatest(
                                0,
                                ps.active_count
                                - (SELECT count(*)::integer FROM all_updated WHERE op_complete AND dispatch_shard = p_shard)
                                + (SELECT count(*)::integer FROM all_updated WHERE NOT op_complete)),
                            rng_state = next_rng
                        WHERE ps.pool = p_pool AND ps.shard = p_shard
                    ), upd_other_shards AS (
                        UPDATE strategos_allocation.pool_shard AS ps
                        SET active_count = greatest(0, ps.active_count - d.cnt)
                        FROM (
                            SELECT u.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                            FROM all_updated AS u
                            WHERE u.op_complete AND u.dispatch_shard IS NOT NULL AND u.dispatch_shard <> p_shard
                            GROUP BY u.dispatch_shard
                        ) AS d
                        WHERE ps.pool = p_pool AND ps.shard = d.shard
                    )
                    SELECT true AS finished, w.tenant, NULL::uuid AS invocation_id, w.work_id, w.revision, w.recorded_at AS timestamp_utc,
                           NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at, 0::bigint AS dispatch_rank, 0 AS assigned_shard
                    FROM written_outcomes AS w
                    UNION ALL
                    SELECT false AS finished, g.tenant, g.invocation_id, g.work_id, 0::bigint AS revision, batch_now AS timestamp_utc,
                           g.lid AS lease_id, g.payload, g.lease_expires_at, g.dispatch_rank, p_shard AS assigned_shard
                    FROM (
                        SELECT u.tenant, u.invocation_id, u.work_id, u.lid, u.payload, u.lease_expires_at, u.dispatch_rank, u.ord
                        FROM all_updated AS u
                        WHERE NOT u.op_complete
                        ORDER BY u.ord
                    ) AS g)
                    LOOP
                        total_rows := total_rows + 1;
                        IF rec.finished THEN comp_count := comp_count + 1; ELSE granted_count := granted_count + 1; END IF;
                        finished := rec.finished;
                        tenant := rec.tenant;
                        invocation_id := rec.invocation_id;
                        work_id := rec.work_id;
                        revision := rec.revision;
                        timestamp_utc := rec.timestamp_utc;
                        lease_id := rec.lease_id;
                        payload := rec.payload;
                        lease_expires_at := rec.lease_expires_at;
                        dispatch_rank := rec.dispatch_rank;
                        assigned_shard := rec.assigned_shard;
                        RETURN NEXT;
                    END LOOP;
                ELSE
                    FOR rec IN (
                    WITH comp_inputs AS MATERIALIZED (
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
                          AND i.pool = p_pool
                          AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lid
                          AND i.lease_expires_at > clock_timestamp()
                        ORDER BY a.tn, a.wid, a.ord
                    ), comp_scopes AS MATERIALIZED (
                        SELECT DISTINCT i.tenant, i.scope, i.generation
                        FROM comp_inputs AS a
                        JOIN strategos_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                    ), comp_fences AS MATERIALIZED (
                        SELECT g.tenant, g.scope, g.generation
                        FROM strategos_allocation.generation AS g
                        JOIN comp_scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.tenant, g.scope
                        FOR SHARE OF g
                    ), comp_prior_locked AS MATERIALIZED (
                        SELECT i.ctid AS intent_tid, i.tenant, i.work_id, i.dispatch_shard, coalesce(i.fairness_key, '') AS key, i.fast_claim,
                               i.lease_expires_at,
                               a.kind, a.result_ref, a.reason, a.lease_id
                        FROM comp_inputs AS a
                        JOIN strategos_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                        JOIN comp_fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                        WHERE i.pool = p_pool AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lease_id
                        ORDER BY i.tenant, i.work_id
                        FOR NO KEY UPDATE OF i
                    ), comp_prior AS MATERIALIZED (
                        SELECT c.intent_tid, c.tenant, c.work_id, c.dispatch_shard, c.key, c.fast_claim, c.kind, c.result_ref, c.reason, c.lease_id
                        FROM comp_prior_locked AS c
                        WHERE c.lease_expires_at > clock_timestamp()
                    ), comp_key_dec AS MATERIALIZED (
                        SELECT pr.tenant, pr.key, count(*)::integer AS cnt
                        FROM comp_prior AS pr
                        WHERE pr.dispatch_shard = p_shard
                        GROUP BY pr.tenant, pr.key
                    ), grant_room AS MATERIALIZED (
                        SELECT CASE
                            WHEN (SELECT count(*) FROM comp_prior) = 0 THEN 0
                            ELSE least(
                                CASE WHEN p_replace_accepted_only
                                    THEN least(p_wanted, (SELECT count(*)::integer FROM comp_prior))
                                    ELSE p_wanted END,
                                greatest(0, sr.capacity - greatest(0, sr.active_count - (SELECT coalesce(sum(cnt), 0)::integer FROM comp_key_dec))))
                        END::integer AS room
                    ), tenant_totals AS MATERIALIZED (
                        SELECT psk.tenant,
                               sum(greatest(0, psk.active_count - coalesce(ck.cnt, 0)))::integer AS tenant_active
                        FROM strategos_allocation.pool_shard_key AS psk
                        LEFT JOIN comp_key_dec AS ck ON ck.tenant = psk.tenant AND ck.key = psk.key
                        WHERE psk.pool = p_pool AND psk.shard = p_shard
                        GROUP BY psk.tenant
                    ), pool_key_dec AS MATERIALIZED (
                        SELECT pr.tenant, pr.key, count(*)::integer AS cnt
                        FROM comp_prior AS pr
                        GROUP BY pr.tenant, pr.key
                    ), pool_key_totals AS MATERIALIZED (
                        SELECT psk.tenant, psk.key,
                               greatest(0, sum(psk.active_count) - coalesce(pkd.cnt, 0))::integer AS pool_active
                        FROM strategos_allocation.pool_shard_key AS psk
                        LEFT JOIN pool_key_dec AS pkd ON pkd.tenant = psk.tenant AND pkd.key = psk.key
                        WHERE psk.pool = p_pool
                        GROUP BY psk.tenant, psk.key, pkd.cnt
                    ), eligible_keys AS MATERIALIZED (
                        SELECT psk.tenant,
                               psk.key,
                               greatest(0, psk.active_count - coalesce(ck.cnt, 0))::integer AS eff_active,
                               psk.last_turn,
                               h.position AS head_pos,
                               tt.tenant_active,
                               coalesce(pkt.pool_active, greatest(0, psk.active_count - coalesce(ck.cnt, 0)))::integer AS pool_key_active
                        FROM grant_room AS gr
                        JOIN strategos_allocation.pool_shard_key AS psk ON gr.room > 0
                        JOIN tenant_totals AS tt ON tt.tenant = psk.tenant
                        LEFT JOIN comp_key_dec AS ck ON ck.tenant = psk.tenant AND ck.key = psk.key
                        LEFT JOIN pool_key_totals AS pkt ON pkt.tenant = psk.tenant AND pkt.key = psk.key
                        CROSS JOIN LATERAL (
                            SELECT p.position
                            FROM strategos_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND p.tenant = psk.tenant AND p.dispatch_key = psk.key
                              AND p.dispatch_stripe >= sr.stripe_start AND p.dispatch_stripe <= sr.stripe_end
                              AND p.dispatch_stripe >= 0
                              AND (NOT rotate_keys OR p.dispatch_key <> '')
                              AND p.dispatch_deadline > batch_now
                            ORDER BY p.position
                            LIMIT 1
                        ) AS h
                        WHERE psk.pool = p_pool AND psk.shard = p_shard
                          AND (NOT rotate_keys OR (greatest(0, psk.active_count - coalesce(ck.cnt, 0)) < sr.key_capacity
                               AND coalesce(pkt.pool_active, greatest(0, psk.active_count - coalesce(ck.cnt, 0))) < p_key_cap))
                    ), ready_keys AS MATERIALIZED (
                        SELECT ek.tenant,
                               ek.key,
                               greatest(0, sr.tenant_capacity - ek.tenant_active)::integer AS tenant_room,
                               CASE
                                   WHEN rotate_keys THEN least(greatest(0, sr.key_capacity - ek.eff_active), greatest(0, p_key_cap - ek.pool_key_active))
                                   ELSE greatest(0, sr.tenant_capacity - ek.tenant_active)
                               END::integer AS key_room,
                               row_number() OVER (
                                   ORDER BY ek.tenant COLLATE "C",
                                            CASE WHEN rotate_keys THEN greatest(ek.head_pos, ek.last_turn) ELSE 0 END,
                                            ek.key COLLATE "C"
                               )::integer AS key_ord,
                               count(*) OVER ()::integer AS key_total
                        FROM eligible_keys AS ek
                        WHERE ek.tenant_active < sr.tenant_capacity
                    ), key_picks AS MATERIALIZED (
                        SELECT rk.tenant,
                               rk.key,
                               rk.key_ord,
                               rk.tenant_room,
                               kp.invocation_id,
                               kp.dispatch_rank,
                               kp.dispatch_scope,
                               kp.dispatch_generation,
                               row_number() OVER (PARTITION BY rk.tenant, rk.key ORDER BY kp.pick_ord)::integer AS round_ord
                        FROM ready_keys AS rk
                        CROSS JOIN grant_room AS gr
                        CROSS JOIN LATERAL (
                            SELECT least(rk.key_room, greatest(1, (gr.room + rk.key_total - 1) / rk.key_total)) AS quota
                        ) AS q
                        CROSS JOIN LATERAL (
                            SELECT c.*, row_number() OVER () AS pick_ord
                            FROM (
                                (SELECT ts.invocation_id, ts.position, ts.dispatch_rank, ts.dispatch_scope, ts.dispatch_generation
                                 FROM (
                                     (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                                      FROM strategos_allocation.workflow_pending AS p
                                      WHERE p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                                        AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                        AND p.dispatch_deadline > batch_now
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT q.quota)
                                     UNION ALL
                                     (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                                      FROM strategos_allocation.workflow_pending AS p
                                      WHERE draw_b <> draw_a AND p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                                        AND p.dispatch_stripe = draw_b AND p.dispatch_stripe >= 0
                                        AND p.dispatch_deadline > batch_now
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT q.quota)
                                 ) AS ts
                                 ORDER BY ts.dispatch_rank, ts.position
                                 LIMIT q.quota)
                                UNION ALL
                                (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                                 FROM strategos_allocation.workflow_pending AS p
                                 WHERE p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                                   AND p.dispatch_stripe >= sr.stripe_start AND p.dispatch_stripe <= sr.stripe_end
                                   AND p.dispatch_stripe >= 0
                                   AND p.dispatch_stripe <> draw_a AND p.dispatch_stripe <> draw_b
                                   AND p.dispatch_deadline > batch_now
                                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                 LIMIT q.quota)
                            ) AS c
                            LIMIT q.quota
                        ) AS kp
                    ), tenant_capped AS MATERIALIZED (
                        SELECT kp.*,
                               row_number() OVER (PARTITION BY kp.tenant ORDER BY kp.round_ord, kp.key_ord) AS t_seq
                        FROM key_picks AS kp
                    ), front AS MATERIALIZED (
                        SELECT tc.tenant, tc.key, tc.invocation_id, tc.dispatch_rank,
                               tc.dispatch_scope, tc.dispatch_generation,
                               row_number() OVER (ORDER BY tc.round_ord, tc.key_ord)::integer AS ord
                        FROM tenant_capped AS tc
                        WHERE tc.t_seq <= tc.tenant_room
                        ORDER BY tc.round_ord, tc.key_ord
                        LIMIT (SELECT room FROM grant_room)
                    ), grant_scopes AS MATERIALIZED (
                        SELECT DISTINCT f.tenant, f.dispatch_scope AS scope, f.dispatch_generation AS generation
                        FROM front AS f
                    ), grant_fences AS MATERIALIZED (
                        SELECT g.tenant, g.scope, g.generation
                        FROM strategos_allocation.generation AS g
                        JOIN grant_scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.tenant, g.scope
                        FOR SHARE OF g SKIP LOCKED
                    ), grant_locked AS MATERIALIZED (
                        SELECT i.ctid AS intent_tid, p.ctid AS pending_tid, f.tenant, f.key, f.invocation_id, f.dispatch_rank, f.ord,
                               strategos_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                               CASE WHEN p_claim THEN gen_random_uuid() END AS lid
                        FROM front AS f
                        JOIN grant_fences AS g ON g.tenant = f.tenant AND g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                        JOIN strategos_allocation.intent AS i ON i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                        JOIN strategos_allocation.workflow_pending AS p ON p.tenant = f.tenant AND p.invocation_id = f.invocation_id
                        WHERE p.pool = p_pool AND i.work_id IS NULL AND i.deadline > batch_now
                          AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                          AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                        ORDER BY f.ord
                        FOR UPDATE OF i, p SKIP LOCKED
                    ), delta AS MATERIALIZED (
                        SELECT true AS op_complete, pr.intent_tid, NULL::tid AS pending_tid,
                               pr.tenant, pr.key, NULL::uuid AS invocation_id, pr.work_id AS wid, pr.lease_id AS lid,
                               pr.kind, pr.result_ref, pr.reason, pr.dispatch_shard, pr.fast_claim,
                               0::bigint AS dispatch_rank, 0 AS ord
                        FROM comp_prior AS pr
                        UNION ALL
                        SELECT false AS op_complete, gl.intent_tid, gl.pending_tid,
                               gl.tenant, gl.key, gl.invocation_id, gl.wid, gl.lid,
                               0::smallint AS kind, NULL::text AS result_ref, NULL::text AS reason, NULL::smallint AS dispatch_shard, p_claim AS fast_claim,
                               gl.dispatch_rank, gl.ord
                        FROM grant_locked AS gl
                    ), all_updated AS MATERIALIZED (
                        UPDATE strategos_allocation.intent AS i
                        SET work_id = CASE WHEN d.op_complete THEN i.work_id ELSE d.wid END,
                            admitted_at = CASE WHEN d.op_complete THEN i.admitted_at ELSE batch_now END,
                            supervisor_waiting = CASE WHEN d.op_complete THEN i.supervisor_waiting ELSE false END,
                            fast_claim = CASE WHEN d.op_complete THEN i.fast_claim ELSE p_claim END,
                            dispatch_shard = CASE WHEN d.op_complete THEN NULL ELSE p_shard::smallint END,
                            receipt_replay_until = CASE
                                WHEN d.op_complete THEN i.receipt_replay_until
                                WHEN p_retention > interval '0' THEN batch_now + p_retention
                            END,
                            external_recheck_at = CASE
                                WHEN d.op_complete THEN NULL
                                WHEN p_claim THEN NULL
                                ELSE i.external_recheck_at
                            END,
                            outcome_kind = CASE WHEN d.op_complete THEN d.kind ELSE i.outcome_kind END,
                            revision = CASE WHEN d.op_complete THEN i.revision + 1 ELSE i.revision END,
                            lease_id = CASE
                                WHEN d.op_complete THEN NULL
                                WHEN p_claim THEN d.lid
                                ELSE i.lease_id
                            END,
                            lease_expires_at = CASE
                                WHEN d.op_complete THEN NULL
                                WHEN p_claim THEN batch_now + p_lease_duration
                                ELSE i.lease_expires_at
                            END
                        FROM delta AS d
                        WHERE i.ctid = d.intent_tid
                          AND ((d.op_complete AND i.outcome_kind IS NULL) OR (NOT d.op_complete AND i.work_id IS NULL))
                        RETURNING d.op_complete, d.pending_tid, i.tenant, d.key, i.invocation_id, i.work_id, i.revision,
                                  d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                                  d.dispatch_shard, d.fast_claim, d.dispatch_rank, d.ord
                    ), written_outcomes AS MATERIALIZED (
                        INSERT INTO strategos_allocation.outcome
                            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                        SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, batch_now
                        FROM all_updated AS u
                        WHERE u.op_complete
                        RETURNING strategos_allocation.outcome.tenant, strategos_allocation.outcome.work_id,
                                  strategos_allocation.outcome.revision, strategos_allocation.outcome.recorded_at
                    ), all_journal AS (
                        INSERT INTO strategos_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
                        SELECT u.tenant, u.work_id, 2, 1, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        WHERE u.op_complete AND u.fast_claim
                        UNION ALL
                        SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        CROSS JOIN LATERAL (
                            SELECT a.sequence, a.attempt, a.lease_fingerprint
                            FROM strategos_allocation.attempt_event AS a
                            WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                            ORDER BY a.sequence DESC
                            LIMIT 1
                        ) AS e
                        WHERE u.op_complete AND NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lid))
                        UNION ALL
                        SELECT u.tenant, u.work_id, 1, 1, 1, batch_now, sha256(uuid_send(u.lid)), NULL::bigint
                        FROM all_updated AS u
                        WHERE NOT u.op_complete AND p_claim
                    ), retire_pending AS (
                        DELETE FROM strategos_allocation.workflow_pending AS q
                        USING all_updated AS u
                        WHERE NOT u.op_complete AND q.ctid = u.pending_tid
                    ), upd_own_keys AS (
                        UPDATE strategos_allocation.pool_shard_key AS psk
                        SET active_count = greatest(0, psk.active_count - kd.dec_cnt + kd.inc_cnt),
                            last_turn = CASE
                                WHEN rotate_keys AND kd.inc_cnt > 0
                                THEN nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending', 'position'))
                                ELSE psk.last_turn
                            END
                        FROM (
                            SELECT u.tenant,
                                   u.key,
                                   count(*) FILTER (WHERE u.op_complete AND u.dispatch_shard = p_shard)::integer AS dec_cnt,
                                   count(*) FILTER (WHERE NOT u.op_complete)::integer AS inc_cnt,
                                   coalesce(max(u.ord) FILTER (WHERE NOT u.op_complete), 0) AS last_ord
                            FROM all_updated AS u
                            WHERE (u.op_complete AND u.dispatch_shard = p_shard) OR NOT u.op_complete
                            GROUP BY u.tenant, u.key
                            ORDER BY coalesce(max(u.ord) FILTER (WHERE NOT u.op_complete), 0)
                        ) AS kd
                        WHERE psk.pool = p_pool AND psk.shard = p_shard AND psk.tenant = kd.tenant AND psk.key = kd.key
                    ), upd_other_keys AS (
                        UPDATE strategos_allocation.pool_shard_key AS psk
                        SET active_count = greatest(0, psk.active_count - d.cnt)
                        FROM (
                            SELECT u.dispatch_shard::integer AS shard, u.tenant, u.key, count(*)::integer AS cnt
                            FROM all_updated AS u
                            WHERE u.op_complete AND u.dispatch_shard IS NOT NULL AND u.dispatch_shard <> p_shard
                            GROUP BY u.dispatch_shard, u.tenant, u.key
                        ) AS d
                        WHERE psk.pool = p_pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key
                    ), upd_own_shard AS (
                        UPDATE strategos_allocation.pool_shard AS ps
                        SET active_count = greatest(
                                0,
                                ps.active_count
                                - (SELECT count(*)::integer FROM all_updated WHERE op_complete AND dispatch_shard = p_shard)
                                + (SELECT count(*)::integer FROM all_updated WHERE NOT op_complete)),
                            rng_state = next_rng
                        WHERE ps.pool = p_pool AND ps.shard = p_shard
                    ), upd_other_shards AS (
                        UPDATE strategos_allocation.pool_shard AS ps
                        SET active_count = greatest(0, ps.active_count - d.cnt)
                        FROM (
                            SELECT u.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                            FROM all_updated AS u
                            WHERE u.op_complete AND u.dispatch_shard IS NOT NULL AND u.dispatch_shard <> p_shard
                            GROUP BY u.dispatch_shard
                        ) AS d
                        WHERE ps.pool = p_pool AND ps.shard = d.shard
                    )
                    SELECT true AS finished, w.tenant, NULL::uuid AS invocation_id, w.work_id, w.revision, w.recorded_at AS timestamp_utc,
                           NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at, 0::bigint AS dispatch_rank, 0 AS assigned_shard
                    FROM written_outcomes AS w
                    UNION ALL
                    SELECT false AS finished, g.tenant, g.invocation_id, g.work_id, 0::bigint AS revision, batch_now AS timestamp_utc,
                           g.lid AS lease_id, g.payload, g.lease_expires_at, g.dispatch_rank, p_shard AS assigned_shard
                    FROM (
                        SELECT u.tenant, u.invocation_id, u.work_id, u.lid, u.payload, u.lease_expires_at, u.dispatch_rank, u.ord
                        FROM all_updated AS u
                        WHERE NOT u.op_complete
                        ORDER BY u.ord
                    ) AS g)
                    LOOP
                        total_rows := total_rows + 1;
                        IF rec.finished THEN comp_count := comp_count + 1; ELSE granted_count := granted_count + 1; END IF;
                        finished := rec.finished;
                        tenant := rec.tenant;
                        invocation_id := rec.invocation_id;
                        work_id := rec.work_id;
                        revision := rec.revision;
                        timestamp_utc := rec.timestamp_utc;
                        lease_id := rec.lease_id;
                        payload := rec.payload;
                        lease_expires_at := rec.lease_expires_at;
                        dispatch_rank := rec.dispatch_rank;
                        assigned_shard := rec.assigned_shard;
                        RETURN NEXT;
                    END LOOP;
                END IF;

                IF total_rows = 0 THEN
                    RETURN;
                END IF;

                SELECT * INTO sr
                FROM strategos_allocation.pool_shard AS ps
                WHERE ps.pool = p_pool AND ps.shard = p_shard;

                remaining_wanted := p_wanted - granted_count;
                IF sr.active_count < sr.capacity AND remaining_wanted > 0 THEN
                    IF p_replace_accepted_only THEN
                        steal_budget := least(remaining_wanted, comp_count - granted_count, sr.capacity - sr.active_count);
                    ELSE
                        steal_budget := least(remaining_wanted, sr.capacity - sr.active_count);
                    END IF;

                    IF steal_budget > 0 THEN
                        RETURN QUERY
                        SELECT false, g.tenant, g.invocation_id, g.work_id, 0::bigint, g.admitted_at, g.lease_id, g.payload, g.lease_expires_at, g.dispatch_rank, g.assigned_shard
                        FROM strategos_allocation.grant_relaxed_shard_batch(
                            p_pool, p_shard, steal_budget, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration) AS g;
                    END IF;
                END IF;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 22, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
