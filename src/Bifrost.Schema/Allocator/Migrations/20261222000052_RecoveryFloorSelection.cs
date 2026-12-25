// =============================================================================
// <copyright file="20261222000052_RecoveryFloorSelection.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Adds <c>bifrost_allocation.pool_ordinary_cursor</c> and <c>bifrost_allocation.claim_mixed_floor_batch</c>
/// enforcing Revision 14 recovery selection floor <c>0 &lt; F &lt; B</c>, FIFO ordering per class, mutual slot
/// lending, and ordinary cursor preservation across recovery-only drains (Issue #652 Item 4).
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261222000052_RecoveryFloorSelection")]
internal sealed class RecoveryFloorSelection : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_allocation.pool_ordinary_cursor (
                pool text COLLATE "C" PRIMARY KEY,
                last_tenant text COLLATE "C",
                updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );

            CREATE FUNCTION bifrost_allocation.claim_mixed_floor_batch(
                p_pool text,
                p_batch_cap integer,
                p_recovery_floor integer,
                p_lease_duration interval,
                p_pool_limit integer DEFAULT NULL,
                p_per_tenant_limit integer DEFAULT NULL,
                p_excluded_recovery_scope_prefix text DEFAULT NULL)
            RETURNS TABLE(
                o_class smallint,
                o_tenant text,
                o_invocation_id uuid,
                o_work_id uuid,
                o_lease_id uuid,
                o_lease_expires_at timestamptz,
                o_ordinary_cursor text,
                o_admitted_at timestamptz,
                o_payload text)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            SET plan_cache_mode = force_custom_plan
            AS $fn$
            DECLARE
                v_now timestamptz;
                v_app_name text := nullif(current_setting('application_name', true), '');
                v_replica_id bigint := bifrost_allocation.intern_claim_replica(v_app_name);
                v_ord_pool_cap integer := 0;
                v_rec_tids tid[];
                v_ord_intent_tids tid[];
                v_ord_pending_tids tid[];
                v_rec_avail integer := 0;
                v_ord_avail integer := 0;
                v_ord_take integer := 0;
                v_rec_take integer := 0;
                v_cursor text;
            BEGIN
                IF p_recovery_floor <= 0 OR p_recovery_floor >= p_batch_cap THEN
                    RAISE EXCEPTION 'Recovery selection floor F (%) must satisfy 0 < F < B (%)', p_recovery_floor, p_batch_cap
                        USING ERRCODE = '22023';
                END IF;

                IF NOT bifrost_allocation.allow_grant(p_pool) THEN
                    RETURN;
                END IF;

                INSERT INTO bifrost_allocation.pool (pool, active_count)
                VALUES (p_pool, 0)
                ON CONFLICT (pool) DO NOTHING;

                PERFORM 1
                FROM bifrost_allocation.pool
                WHERE pool = p_pool
                FOR UPDATE;
                v_now := clock_timestamp();

                v_ord_pool_cap := CASE
                    WHEN p_pool_limit IS NULL THEN p_batch_cap
                    ELSE greatest(0, least(p_batch_cap, p_pool_limit - bifrost_allocation.locked_open_work_count(p_pool, p_pool_limit)))
                END;

                INSERT INTO bifrost_allocation.pool_ordinary_cursor (pool, last_tenant, updated_at)
                VALUES (p_pool, NULL, v_now)
                ON CONFLICT (pool) DO NOTHING;

                SELECT last_tenant INTO v_cursor
                FROM bifrost_allocation.pool_ordinary_cursor
                WHERE pool = p_pool
                FOR UPDATE;

                SELECT array_agg(rc.tid ORDER BY rc.ord)
                INTO v_rec_tids
                FROM (
                    SELECT i.ctid AS tid,
                           row_number() OVER (ORDER BY i.lease_expires_at ASC, i.admitted_at ASC, i.work_id ASC) AS ord
                    FROM (
                        SELECT i0.ctid, i0.lease_expires_at, i0.admitted_at, i0.work_id
                        FROM bifrost_allocation.intent AS i0
                        WHERE i0.pool = p_pool
                          AND i0.work_id IS NOT NULL
                          AND i0.outcome_kind IS NULL
                          AND (p_excluded_recovery_scope_prefix IS NULL OR NOT starts_with(i0.scope, p_excluded_recovery_scope_prefix))
                          AND i0.lease_expires_at IS NOT NULL
                          AND i0.lease_expires_at <= v_now
                        ORDER BY i0.lease_expires_at ASC, i0.admitted_at ASC, i0.work_id ASC
                        LIMIT p_batch_cap
                        FOR UPDATE OF i0 SKIP LOCKED
                    ) AS i
                ) AS rc;
                v_rec_avail := COALESCE(cardinality(v_rec_tids), 0);

                IF v_ord_pool_cap > 0 THEN
                    IF p_per_tenant_limit IS NULL THEN
                        SELECT array_agg(oc.intent_tid ORDER BY oc.ord),
                               array_agg(oc.pending_tid ORDER BY oc.ord)
                        INTO v_ord_intent_tids, v_ord_pending_tids
                        FROM (
                            SELECT o.intent_tid,
                                   o.pending_tid,
                                   row_number() OVER (ORDER BY o.pending_pos ASC) AS ord
                            FROM (
                                SELECT i0.ctid AS intent_tid,
                                       wp0.ctid AS pending_tid,
                                       wp0.position AS pending_pos
                                FROM bifrost_allocation.workflow_pending AS wp0
                                JOIN bifrost_allocation.intent AS i0
                                  ON i0.tenant = wp0.tenant AND i0.invocation_id = wp0.invocation_id
                                JOIN bifrost_allocation.generation AS g0
                                  ON g0.tenant = i0.tenant AND g0.scope = i0.scope AND g0.generation = i0.generation
                                WHERE wp0.pool = p_pool
                                  AND wp0.dispatch_deadline > v_now
                                  AND i0.work_id IS NULL
                                  AND i0.outcome_kind IS NULL
                                  AND i0.deadline > v_now
                                  AND (i0.first_grant_after IS NULL OR i0.first_grant_after <= v_now)
                                  AND i0.external_recheck_at IS NULL
                                ORDER BY wp0.position ASC
                                LIMIT v_ord_pool_cap
                                FOR SHARE OF g0 SKIP LOCKED
                                FOR UPDATE OF i0, wp0 SKIP LOCKED
                            ) AS o
                        ) AS oc;
                    ELSIF p_per_tenant_limit > 0 THEN
                        SELECT array_agg(oc.intent_tid ORDER BY oc.ord),
                               array_agg(oc.pending_tid ORDER BY oc.ord)
                        INTO v_ord_intent_tids, v_ord_pending_tids
                        FROM (
                            SELECT o.intent_tid,
                                   o.pending_tid,
                                   row_number() OVER (ORDER BY o.pending_pos ASC) AS ord
                            FROM (
                                SELECT i1.ctid AS intent_tid,
                                       wp1.ctid AS pending_tid,
                                       pre.pending_pos
                                FROM (
                                    SELECT wp0.tenant,
                                           wp0.invocation_id,
                                           wp0.position AS pending_pos,
                                           row_number() OVER (PARTITION BY wp0.tenant ORDER BY wp0.position ASC) AS tenant_rn,
                                           COALESCE(pta.active_count, 0) + COALESCE(tow.open_count, 0) AS tenant_active
                                    FROM bifrost_allocation.workflow_pending AS wp0
                                    JOIN bifrost_allocation.intent AS i0
                                      ON i0.tenant = wp0.tenant AND i0.invocation_id = wp0.invocation_id
                                    JOIN bifrost_allocation.generation AS g0
                                      ON g0.tenant = i0.tenant AND g0.scope = i0.scope AND g0.generation = i0.generation
                                    LEFT JOIN bifrost_allocation.pool_tenant_active AS pta
                                      ON pta.pool = p_pool AND pta.tenant = wp0.tenant
                                    LEFT JOIN (
                                        SELECT ow.tenant, count(*)::integer AS open_count
                                        FROM bifrost_allocation.open_work AS ow
                                        WHERE ow.pool = p_pool
                                          AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                                        GROUP BY ow.tenant
                                    ) AS tow
                                      ON tow.tenant = wp0.tenant
                                    WHERE wp0.pool = p_pool
                                      AND wp0.dispatch_deadline > v_now
                                      AND i0.work_id IS NULL
                                      AND i0.outcome_kind IS NULL
                                      AND i0.deadline > v_now
                                      AND (i0.first_grant_after IS NULL OR i0.first_grant_after <= v_now)
                                      AND i0.external_recheck_at IS NULL
                                ) AS pre
                                JOIN bifrost_allocation.workflow_pending AS wp1
                                  ON wp1.tenant = pre.tenant AND wp1.invocation_id = pre.invocation_id
                                JOIN bifrost_allocation.intent AS i1
                                  ON i1.tenant = pre.tenant AND i1.invocation_id = pre.invocation_id
                                JOIN bifrost_allocation.generation AS g1
                                  ON g1.tenant = i1.tenant AND g1.scope = i1.scope AND g1.generation = i1.generation
                                WHERE pre.tenant_active + pre.tenant_rn <= p_per_tenant_limit
                                  AND wp1.dispatch_deadline > v_now
                                  AND i1.work_id IS NULL
                                  AND i1.outcome_kind IS NULL
                                  AND i1.deadline > v_now
                                  AND (i1.first_grant_after IS NULL OR i1.first_grant_after <= v_now)
                                  AND i1.external_recheck_at IS NULL
                                ORDER BY pre.pending_pos ASC
                                LIMIT v_ord_pool_cap
                                FOR SHARE OF g1 SKIP LOCKED
                                FOR UPDATE OF i1, wp1 SKIP LOCKED
                            ) AS o
                        ) AS oc;
                    END IF;
                END IF;
                v_ord_avail := COALESCE(cardinality(v_ord_intent_tids), 0);

                v_ord_take := least(v_ord_avail, p_batch_cap - least(p_recovery_floor, v_rec_avail));
                v_rec_take := least(v_rec_avail, p_batch_cap - v_ord_take);

                IF v_ord_take = 0 AND v_rec_take = 0 THEN
                    RETURN;
                END IF;

                IF v_rec_take > 0 THEN
                    RETURN QUERY
                    WITH rec_pick AS MATERIALIZED (
                        SELECT u.tid,
                               u.ord,
                               i0.tenant,
                               i0.work_id,
                               i0.lease_id AS prior_lease,
                               i0.fast_lease_id,
                               i0.admitted_at AS granted_at,
                               gen_random_uuid() AS new_lid
                        FROM unnest(v_rec_tids[1:v_rec_take]) WITH ORDINALITY AS u(tid, ord)
                        JOIN bifrost_allocation.intent AS i0 ON i0.ctid = u.tid
                    ),
                    tracked AS MATERIALIZED (
                        SELECT rp.tid,
                               rp.ord,
                               rp.tenant,
                               rp.work_id,
                               rp.prior_lease,
                               rp.fast_lease_id,
                               rp.granted_at,
                               rp.new_lid,
                               (rp.prior_lease IS NOT NULL AND a.lease_fingerprint IS NOT NULL AND a.lease_fingerprint = sha256(uuid_send(rp.prior_lease))) AS observed_expiration,
                               COALESCE(a.sequence, 0) AS seq,
                               COALESCE(a.attempt, 0) AS att,
                               (rp.fast_lease_id IS NOT NULL AND NOT EXISTS (
                                   SELECT 1 FROM bifrost_allocation.attempt_event AS ae WHERE ae.tenant = rp.tenant AND ae.work_id = rp.work_id)) AS virtual_head
                        FROM rec_pick AS rp
                        LEFT JOIN LATERAL (
                            SELECT rj.sequence, rj.attempt, rj.lease_fingerprint
                            FROM bifrost_allocation.read_attempt_journal(rp.tenant, rp.work_id) AS rj
                            ORDER BY rj.sequence DESC
                            LIMIT 1
                        ) AS a ON true
                    ),
                    rec_upd AS MATERIALIZED (
                        UPDATE bifrost_allocation.intent AS i
                        SET fast_claim = false,
                            lease_id = t.new_lid,
                            lease_expires_at = v_now + p_lease_duration,
                            ever_leased = true,
                            last_claim_at = v_now,
                            last_claim_replica_id = v_replica_id
                        FROM tracked AS t
                        WHERE i.ctid = t.tid
                        RETURNING i.tenant, i.invocation_id, i.work_id, i.lease_id, i.lease_expires_at, i.admitted_at, i.payload, t.ord
                    ),
                    rec_journal AS (
                        INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, replica)
                        SELECT t.tenant, t.work_id, 1, 1, 1::smallint, t.granted_at, sha256(uuid_send(t.fast_lease_id)), NULL::text
                        FROM tracked AS t
                        WHERE t.virtual_head
                        UNION ALL
                        SELECT t.tenant, t.work_id, t.seq + 1, t.att, 2::smallint, v_now, NULL::bytea, NULL::text
                        FROM tracked AS t
                        WHERE t.observed_expiration
                        UNION ALL
                        SELECT t.tenant, t.work_id, t.seq + CASE WHEN t.observed_expiration THEN 2 ELSE 1 END, t.att + 1, 1::smallint, v_now, sha256(uuid_send(t.new_lid)), v_app_name
                        FROM tracked AS t
                    )
                    SELECT 1::smallint, ru.tenant, ru.invocation_id, ru.work_id, ru.lease_id, ru.lease_expires_at, v_cursor, ru.admitted_at, ru.payload
                    FROM rec_upd AS ru
                    ORDER BY ru.ord;
                END IF;

                IF v_ord_take > 0 THEN
                    RETURN QUERY
                    WITH ord_pick AS MATERIALIZED (
                        SELECT u.intent_tid,
                               u.pending_tid,
                               bifrost_allocation.work_uuid_v7(v_now, u.ord::integer) AS wid,
                               gen_random_uuid() AS lid,
                               u.ord
                        FROM unnest(v_ord_intent_tids[1:v_ord_take], v_ord_pending_tids[1:v_ord_take])
                             WITH ORDINALITY AS u(intent_tid, pending_tid, ord)
                    ),
                    ord_upd AS MATERIALIZED (
                        UPDATE bifrost_allocation.intent AS i
                        SET work_id = op.wid,
                            admitted_at = v_now,
                            ever_leased = true,
                            fast_claim = true,
                            fast_lease_id = op.lid,
                            lease_id = op.lid,
                            lease_expires_at = v_now + p_lease_duration,
                            last_claim_at = v_now,
                            last_claim_replica_id = v_replica_id
                        FROM ord_pick AS op
                        WHERE i.ctid = op.intent_tid
                        RETURNING i.tenant, i.invocation_id, i.work_id, i.lease_id, i.lease_expires_at, i.admitted_at, i.payload, op.pending_tid, op.ord
                    ),
                    retire AS (
                        DELETE FROM bifrost_allocation.workflow_pending AS wp
                        USING ord_upd AS ou
                        WHERE wp.ctid = ou.pending_tid
                    ),
                    next_cur AS (
                        UPDATE bifrost_allocation.pool_ordinary_cursor
                        SET last_tenant = (SELECT ou.tenant FROM ord_upd AS ou ORDER BY ou.ord DESC LIMIT 1),
                            updated_at = v_now
                        WHERE pool = p_pool
                          AND EXISTS (SELECT 1 FROM ord_upd)
                        RETURNING last_tenant
                    )
                    SELECT 0::smallint,
                           ou.tenant,
                           ou.invocation_id,
                           ou.work_id,
                           ou.lease_id,
                           ou.lease_expires_at,
                           COALESCE((SELECT nc.last_tenant FROM next_cur AS nc LIMIT 1), v_cursor),
                           ou.admitted_at,
                           ou.payload
                    FROM ord_upd AS ou
                    ORDER BY ou.ord;
                END IF;
            END
            $fn$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 52,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
