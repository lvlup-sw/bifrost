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
                p_lease_duration interval)
            RETURNS TABLE(
                o_class smallint,
                o_tenant text,
                o_invocation_id uuid,
                o_work_id uuid,
                o_lease_id uuid,
                o_lease_expires_at timestamptz,
                o_ordinary_cursor text)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $fn$
            DECLARE
                v_now timestamptz := clock_timestamp();
                v_replica_id smallint := bifrost_allocation.intern_claim_replica(nullif(current_setting('application_name', true), ''));
                v_rec_avail integer := 0;
                v_ord_avail integer := 0;
                v_ord_take integer := 0;
                v_rec_take integer := 0;
                v_cursor text;
                v_last_ord_tenant text;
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

                PERFORM 1 FROM bifrost_allocation.pool WHERE pool = p_pool FOR NO KEY UPDATE;

                INSERT INTO bifrost_allocation.pool_ordinary_cursor (pool, last_tenant, updated_at)
                VALUES (p_pool, NULL, v_now)
                ON CONFLICT (pool) DO NOTHING;

                SELECT last_tenant INTO v_cursor
                FROM bifrost_allocation.pool_ordinary_cursor
                WHERE pool = p_pool
                FOR UPDATE;

                -- Count eligible expired leases (recovery class) and eligible queued work (ordinary class) up to B.
                SELECT count(*)::integer INTO v_rec_avail
                FROM (
                    SELECT 1
                    FROM bifrost_allocation.intent AS i
                    WHERE i.pool = p_pool
                      AND i.work_id IS NOT NULL
                      AND i.outcome_kind IS NULL
                      AND i.lease_expires_at IS NOT NULL
                      AND i.lease_expires_at <= v_now
                    LIMIT p_batch_cap
                ) AS rec_cap;

                SELECT count(*)::integer INTO v_ord_avail
                FROM (
                    SELECT 1
                    FROM bifrost_allocation.workflow_pending AS wp
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                    WHERE wp.pool = p_pool
                      AND i.work_id IS NULL
                      AND i.outcome_kind IS NULL
                      AND i.deadline > v_now
                    LIMIT p_batch_cap
                ) AS ord_cap;

                -- Exact R14 split: ordinary = min(n, B - min(F, r)), recovery = min(r, B - ordinary).
                v_ord_take := least(v_ord_avail, p_batch_cap - least(p_recovery_floor, v_rec_avail));
                v_rec_take := least(v_rec_avail, p_batch_cap - v_ord_take);

                IF v_ord_take = 0 AND v_rec_take = 0 THEN
                    RETURN;
                END IF;

                -- Claim recovery items first in strict FIFO order (oldest lease_expires_at, then admitted_at, work_id).
                IF v_rec_take > 0 THEN
                    RETURN QUERY
                    WITH rec_lock AS MATERIALIZED (
                        SELECT i.ctid AS tid,
                               i.lease_expires_at,
                               i.admitted_at,
                               i.work_id
                        FROM bifrost_allocation.intent AS i
                        WHERE i.pool = p_pool
                          AND i.work_id IS NOT NULL
                          AND i.outcome_kind IS NULL
                          AND i.lease_expires_at IS NOT NULL
                          AND i.lease_expires_at <= v_now
                        ORDER BY i.lease_expires_at ASC, i.admitted_at ASC, i.work_id ASC
                        LIMIT v_rec_take
                        FOR UPDATE OF i SKIP LOCKED
                    ),
                    rec_pick AS MATERIALIZED (
                        SELECT rl.tid,
                               gen_random_uuid() AS new_lid,
                               row_number() OVER (ORDER BY rl.lease_expires_at ASC, rl.admitted_at ASC, rl.work_id ASC) AS ord
                        FROM rec_lock AS rl
                    ),
                    rec_upd AS (
                        UPDATE bifrost_allocation.intent AS i
                        SET lease_id = rp.new_lid,
                            lease_expires_at = v_now + p_lease_duration,
                            ever_leased = true,
                            last_claim_at = v_now,
                            last_claim_replica_id = v_replica_id
                        FROM rec_pick AS rp
                        WHERE i.ctid = rp.tid
                        RETURNING i.tenant, i.invocation_id, i.work_id, i.lease_id, i.lease_expires_at, rp.ord
                    )
                    SELECT 1::smallint, ru.tenant, ru.invocation_id, ru.work_id, ru.lease_id, ru.lease_expires_at, v_cursor
                    FROM rec_upd AS ru
                    ORDER BY ru.ord;
                END IF;

                -- Claim ordinary items in strict FIFO order (workflow_pending.position ASC).
                IF v_ord_take > 0 THEN
                    RETURN QUERY
                    WITH ord_lock AS MATERIALIZED (
                        SELECT i.ctid AS intent_tid,
                               wp.ctid AS pending_tid,
                               wp.position AS pending_pos
                        FROM bifrost_allocation.workflow_pending AS wp
                        JOIN bifrost_allocation.intent AS i
                          ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                        WHERE wp.pool = p_pool
                          AND i.work_id IS NULL
                          AND i.outcome_kind IS NULL
                          AND i.deadline > v_now
                        ORDER BY wp.position ASC
                        LIMIT v_ord_take
                        FOR UPDATE OF i, wp SKIP LOCKED
                    ),
                    ord_pick AS MATERIALIZED (
                        SELECT ol.intent_tid,
                               ol.pending_tid,
                               bifrost_allocation.work_uuid_v7(v_now, (row_number() OVER (ORDER BY ol.pending_pos ASC))::integer) AS wid,
                               gen_random_uuid() AS lid,
                               row_number() OVER (ORDER BY ol.pending_pos ASC) AS ord
                        FROM ord_lock AS ol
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
                        RETURNING i.tenant, i.invocation_id, i.work_id, i.lease_id, i.lease_expires_at, op.pending_tid, op.ord
                    ),
                    retire AS (
                        DELETE FROM bifrost_allocation.workflow_pending AS wp
                        USING ord_upd AS ou
                        WHERE wp.ctid = ou.pending_tid
                    ),
                    bump_pool AS (
                        UPDATE bifrost_allocation.pool
                        SET active_count = active_count + (SELECT count(*)::integer FROM ord_upd)
                        WHERE pool = p_pool
                          AND EXISTS (SELECT 1 FROM ord_upd)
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
                           COALESCE((SELECT nc.last_tenant FROM next_cur AS nc LIMIT 1), v_cursor)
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
