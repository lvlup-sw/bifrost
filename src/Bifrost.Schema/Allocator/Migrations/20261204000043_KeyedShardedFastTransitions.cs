// =============================================================================
// <copyright file="20261204000043_KeyedShardedFastTransitions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Adds a sharded <c>fast_claim</c> fast exit in <c>bifrost_allocation.log_admitted_work()</c> for keyed and unkeyed
/// shard transitions without <c>supervisor_retry_at</c> changes, and bounds per-key shard grants and handoffs by
/// <c>least(p_key_cap, pool.fairness_concurrency - pool_wide_key_active)</c> across <c>pool_shard_key</c> with a
/// collapse-to-expand concurrency fence.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000043_KeyedShardedFastTransitions")]
internal sealed class KeyedShardedFastTransitions : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.log_admitted_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $$
            DECLARE
                rec record;
                kernel_counts boolean;
            BEGIN
                kernel_counts := coalesce(current_setting('bifrost.kernel_counts', true), '') = 'on';
                IF kernel_counts AND NOT EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE NOT (work_id IS NOT NULL AND dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL AND supervisor_retry_at IS NULL)) THEN
                    RETURN NULL;
                END IF;

                IF NOT EXISTS (SELECT FROM old_rows WHERE work_id IS NOT NULL)
                   AND NOT EXISTS (SELECT FROM new_rows WHERE NOT fast_claim OR work_id IS NULL
                                   OR outcome_kind IS NULL OR dispatch_shard IS NOT NULL) THEN
                    RETURN NULL;
                END IF;

                IF (EXISTS (SELECT FROM new_rows WHERE dispatch_shard IS NOT NULL)
                    OR EXISTS (SELECT FROM old_rows WHERE dispatch_shard IS NOT NULL))
                   AND NOT EXISTS (
                       SELECT FROM old_rows AS o
                       FULL JOIN new_rows AS n USING (tenant, invocation_id)
                       WHERE (n.fast_claim
                          AND n.work_id IS NOT NULL
                          AND n.pool = o.pool
                          AND n.fairness_key IS NOT DISTINCT FROM o.fairness_key
                          AND o.outcome_kind IS NULL
                          AND o.supervisor_retry_at IS NULL
                          AND n.supervisor_retry_at IS NULL
                          AND ((o.work_id IS NULL AND o.dispatch_shard IS NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NOT NULL)
                            OR (o.fast_claim AND o.work_id = n.work_id AND o.dispatch_shard IS NOT NULL AND n.outcome_kind IS NOT NULL
                                AND (n.dispatch_shard IS NULL OR n.dispatch_shard = o.dispatch_shard)))) IS NOT TRUE
                   ) THEN
                    IF EXISTS (SELECT FROM new_rows WHERE dispatch_shard IS NOT NULL AND outcome_kind IS NULL) THEN
                        INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                        SELECT pool, tenant, work_id, invocation_id
                        FROM new_rows
                        WHERE dispatch_shard IS NOT NULL AND outcome_kind IS NULL;
                    END IF;

                    IF EXISTS (SELECT FROM old_rows WHERE dispatch_shard IS NOT NULL) THEN
                        DELETE FROM bifrost_allocation.shard_held_work AS h
                        USING old_rows AS o
                        WHERE o.dispatch_shard IS NOT NULL
                          AND h.pool = o.pool
                          AND h.tenant = o.tenant
                          AND h.work_id = o.work_id;
                    END IF;

                    IF EXISTS (SELECT FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) THEN
                        UPDATE bifrost_allocation.pool_shard AS ps
                        SET active_count = greatest(0, ps.active_count - d.cnt)
                        FROM (
                            SELECT n.pool, n.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                            FROM new_rows AS n
                            WHERE n.outcome_kind IS NOT NULL AND n.dispatch_shard IS NOT NULL
                            GROUP BY n.pool, n.dispatch_shard
                            ORDER BY n.pool COLLATE "C", n.dispatch_shard
                        ) AS d
                        WHERE ps.pool = d.pool AND ps.shard = d.shard;

                        UPDATE bifrost_allocation.pool_shard_key AS psk
                        SET active_count = greatest(0, psk.active_count - d.cnt)
                        FROM (
                            SELECT n.pool, n.dispatch_shard::integer AS shard, n.tenant, coalesce(n.fairness_key, '') AS key, count(*)::integer AS cnt
                            FROM new_rows AS n
                            WHERE n.outcome_kind IS NOT NULL AND n.dispatch_shard IS NOT NULL
                            GROUP BY n.pool, n.dispatch_shard, n.tenant, coalesce(n.fairness_key, '')
                            ORDER BY n.pool COLLATE "C", n.dispatch_shard, n.tenant COLLATE "C", coalesce(n.fairness_key, '') COLLATE "C"
                        ) AS d
                        WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key;
                    END IF;

                    RETURN NULL;
                END IF;

                IF NOT kernel_counts AND EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL)
                       <> (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL)) THEN
                    INSERT INTO bifrost_allocation.pool (pool, active_count)
                    SELECT pd.pool, greatest(0, pd.delta)
                    FROM (
                        SELECT n.pool,
                               sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        GROUP BY n.pool
                        HAVING sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)) <> 0
                        ORDER BY n.pool COLLATE "C"
                    ) AS pd
                    ON CONFLICT (pool) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool.active_count + (
                        SELECT sum((CASE WHEN n2.work_id IS NOT NULL AND n2.outcome_kind IS NULL AND n2.dispatch_shard IS NULL AND n2.fast_claim AND n2.fairness_key IS NULL AND n2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o2.work_id IS NOT NULL AND o2.outcome_kind IS NULL AND o2.dispatch_shard IS NULL AND o2.fast_claim AND o2.fairness_key IS NULL AND o2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer
                        FROM old_rows AS o2
                        JOIN new_rows AS n2 USING (tenant, invocation_id)
                        WHERE n2.pool = EXCLUDED.pool));

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    SELECT td.pool, td.tenant, greatest(0, td.delta)
                    FROM (
                        SELECT n.pool, n.tenant,
                               sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        GROUP BY n.pool, n.tenant
                        HAVING sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)) <> 0
                        ORDER BY n.pool COLLATE "C", n.tenant COLLATE "C"
                    ) AS td
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool_tenant_active.active_count + (
                        SELECT sum((CASE WHEN n2.work_id IS NOT NULL AND n2.outcome_kind IS NULL AND n2.dispatch_shard IS NULL AND n2.fast_claim AND n2.fairness_key IS NULL AND n2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o2.work_id IS NOT NULL AND o2.outcome_kind IS NULL AND o2.dispatch_shard IS NULL AND o2.fast_claim AND o2.fairness_key IS NULL AND o2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer
                        FROM old_rows AS o2
                        JOIN new_rows AS n2 USING (tenant, invocation_id)
                        WHERE n2.pool = EXCLUDED.pool AND n2.tenant = EXCLUDED.tenant));
                END IF;

                IF NOT EXISTS (
                    SELECT FROM old_rows o FULL JOIN new_rows n USING (tenant, invocation_id)
                    WHERE (n.fast_claim AND n.work_id IS NOT NULL AND n.pool = o.pool
                       AND o.outcome_kind IS NULL AND o.fairness_key IS NULL AND n.fairness_key IS NULL
                       AND o.supervisor_retry_at IS NULL AND n.supervisor_retry_at IS NULL
                       AND ((o.work_id IS NULL AND n.outcome_kind IS NULL)
                         OR (o.fast_claim AND o.work_id = n.work_id AND n.outcome_kind IS NOT NULL
                             AND n.dispatch_shard IS NULL))) IS NOT TRUE
                ) THEN
                    IF EXISTS (SELECT FROM new_rows WHERE dispatch_shard IS NOT NULL)
                       OR EXISTS (SELECT FROM old_rows WHERE dispatch_shard IS NOT NULL) THEN
                        INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                        SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE dispatch_shard IS NOT NULL;

                        DELETE FROM bifrost_allocation.shard_held_work h USING old_rows o
                        WHERE o.dispatch_shard IS NOT NULL AND h.pool = o.pool
                          AND h.tenant = o.tenant AND h.work_id = o.work_id;
                    END IF;

                    RETURN NULL;
                END IF;

                IF EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id FROM old_rows
                              WHERE NOT (work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL))) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows
                              WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) AS n
                            USING (tenant, invocation_id)) THEN
                        INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                        SELECT n.pool, n.tenant, n.work_id, n.invocation_id, n.fairness_key, n.supervisor_retry_at
                        FROM (SELECT tenant, invocation_id FROM old_rows
                              WHERE NOT (work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL))) AS o
                        JOIN (SELECT pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at FROM new_rows
                              WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) AS n
                            USING (tenant, invocation_id)
                        ON CONFLICT (pool, tenant, work_id) DO UPDATE
                        SET supervisor_retry_at = EXCLUDED.supervisor_retry_at;
                    END IF;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                      AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL)
                      AND n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL)
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at) THEN
                    UPDATE bifrost_allocation.open_work AS ow
                    SET supervisor_retry_at = n.supervisor_retry_at
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                      AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL)
                      AND n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL)
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at
                      AND ow.pool = n.pool AND ow.tenant = n.tenant AND ow.work_id = n.work_id;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL))
                      AND NOT (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL))) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL))
                          AND NOT (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL))
                    )
                    DELETE FROM bifrost_allocation.open_work AS ow
                    USING closed
                    WHERE ow.pool = closed.pool AND ow.tenant = closed.tenant AND ow.work_id = closed.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id
                    FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL OR dispatch_shard IS NULL) AS o
                    JOIN (SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS n
                        USING (tenant, invocation_id)
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    WITH released AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM (SELECT pool, tenant, invocation_id, work_id FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE outcome_kind IS NOT NULL OR dispatch_shard IS NULL) AS n
                            USING (tenant, invocation_id)
                    )
                    DELETE FROM bifrost_allocation.shard_held_work AS sw
                    USING released
                    WHERE sw.pool = released.pool AND sw.tenant = released.tenant AND sw.work_id = released.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) AS n
                            USING (tenant, invocation_id)) THEN
                        INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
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
                        PERFORM bifrost_allocation.materialize_fast_claim_history(rec.tenant, rec.work_id);
                    END LOOP;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id, pool, dispatch_shard FROM old_rows WHERE outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) AS n
                            USING (tenant, invocation_id)) THEN
                        UPDATE bifrost_allocation.pool_shard AS ps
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

                        UPDATE bifrost_allocation.pool_shard_key AS psk
                        SET active_count = greatest(0, psk.active_count - d.cnt)
                        FROM (
                            SELECT o.pool, o.dispatch_shard::integer AS shard, o.tenant, coalesce(o.fairness_key, '') AS key, count(*)::integer AS cnt
                            FROM new_rows AS n
                            JOIN old_rows AS o USING (tenant, invocation_id)
                            WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NOT NULL
                              AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard IS NOT NULL
                              AND o.supervisor_retry_at IS NULL
                            GROUP BY o.pool, o.dispatch_shard, o.tenant, coalesce(o.fairness_key, '')
                        ) AS d
                        WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key;
                    END IF;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NULL AND o.work_id IS NOT NULL
                      AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard = o.dispatch_shard
                      AND (o.supervisor_retry_at IS NULL) <> (n.supervisor_retry_at IS NULL)) THEN
                    UPDATE bifrost_allocation.pool_shard_key AS psk
                    SET active_count = greatest(0, psk.active_count + d.delta)
                    FROM (
                        SELECT o.pool, o.dispatch_shard::integer AS shard, o.tenant, coalesce(o.fairness_key, '') AS key,
                               sum(CASE WHEN n.supervisor_retry_at IS NULL THEN 1 ELSE -1 END)::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NULL AND o.work_id IS NOT NULL
                          AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard = o.dispatch_shard
                          AND (o.supervisor_retry_at IS NULL) <> (n.supervisor_retry_at IS NULL)
                        GROUP BY o.pool, o.dispatch_shard, o.tenant, coalesce(o.fairness_key, '')
                    ) AS d
                    WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key
                      AND d.delta <> 0;
                END IF;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.lock_relaxed_shard(
                p_pool text,
                p_shard integer,
                p_key_cap integer,
                p_collapsed boolean)
            RETURNS SETOF bifrost_allocation.pool_shard
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $$
            DECLARE
                sr bifrost_allocation.pool_shard%ROWTYPE;
                s_idx integer;
                wide_key_cap boolean := false;
            BEGIN
                IF p_key_cap > 0 THEN
                    SELECT (p_collapsed OR p_key_cap > ps.key_capacity)
                    INTO wide_key_cap
                    FROM bifrost_allocation.pool_shard AS ps
                    WHERE ps.pool = p_pool AND ps.shard = p_shard;
                    IF NOT FOUND THEN
                        RETURN;
                    END IF;
                END IF;

                IF wide_key_cap THEN
                    PERFORM pg_advisory_xact_lock(hashtextextended(p_pool, 2026120441));
                    FOR s_idx IN
                        SELECT ps.shard
                        FROM bifrost_allocation.pool_shard AS ps
                        WHERE ps.pool = p_pool
                        ORDER BY ps.shard
                    LOOP
                        IF s_idx = p_shard THEN
                            SELECT * INTO sr
                            FROM bifrost_allocation.pool_shard AS ps
                            WHERE ps.pool = p_pool AND ps.shard = s_idx
                            FOR UPDATE;
                        ELSE
                            PERFORM 1
                            FROM bifrost_allocation.pool_shard AS ps
                            WHERE ps.pool = p_pool AND ps.shard = s_idx
                            FOR SHARE;
                        END IF;
                    END LOOP;
                    IF sr.pool IS NULL THEN
                        RETURN;
                    END IF;
                ELSE
                    SELECT * INTO sr
                    FROM bifrost_allocation.pool_shard AS ps
                    WHERE ps.pool = p_pool AND ps.shard = p_shard
                    FOR UPDATE;
                    IF NOT FOUND THEN
                        RETURN;
                    END IF;
                END IF;

                IF p_key_cap > 0 AND (wide_key_cap OR EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.pool_shard_key AS psk
                    JOIN bifrost_allocation.pool_shard AS ps
                      ON ps.pool = psk.pool AND ps.shard = psk.shard
                    WHERE psk.pool = p_pool AND psk.active_count > ps.key_capacity)) THEN
                    PERFORM pg_advisory_xact_lock(hashtextextended(p_pool, 2026120442));
                END IF;

                RETURN NEXT sr;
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
            SET jit = off
            AS $$
            DECLARE
                owner_sr bifrost_allocation.pool_shard%ROWTYPE;
                rows_out integer;
                steal_lo integer;
                steal_hi integer;
                collapsed_lo integer := bifrost_allocation.collapsed_stripe_bound(p_pool, 1);
                collapsed_hi integer := bifrost_allocation.collapsed_stripe_bound(p_pool, 2);
            BEGIN
                SELECT * INTO owner_sr
                FROM bifrost_allocation.lock_relaxed_shard(
                    p_pool, p_shard, p_key_cap, collapsed_lo IS NOT NULL AND collapsed_hi IS NOT NULL);
                IF NOT FOUND OR owner_sr.active_count >= owner_sr.capacity THEN
                    RETURN;
                END IF;

                IF collapsed_lo IS NOT NULL AND collapsed_hi IS NOT NULL THEN
                    RETURN QUERY
                    SELECT * FROM bifrost_allocation.grant_relaxed_shard_core(
                        p_pool, p_shard, collapsed_lo, collapsed_hi,
                        p_wanted, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration);
                    GET DIAGNOSTICS rows_out = ROW_COUNT;
                    IF rows_out = 0 THEN
                        PERFORM bifrost_allocation.sweep_idle_key_turns(p_pool, 64);
                    END IF;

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

            CREATE OR REPLACE FUNCTION bifrost_allocation.grant_relaxed_shard_core(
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
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $function$
            DECLARE
                sr bifrost_allocation.pool_shard%ROWTYPE;
                room integer;
                pool_cap integer;
                pool_key_cap integer := 0;
                shard_key_cap integer := 0;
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
                FROM bifrost_allocation.lock_relaxed_shard(
                    p_pool, p_owner_shard, p_key_cap, bifrost_allocation.collapsed_stripe_bound(p_pool, 1) IS NOT NULL);
                IF NOT FOUND THEN RETURN; END IF;

                SELECT workflow_capacity,
                       CASE WHEN coalesce(fairness_concurrency, 0) > 0 THEN fairness_concurrency ELSE p_key_cap END
                INTO pool_cap, pool_key_cap
                FROM bifrost_allocation.pool
                WHERE pool = p_pool;

                pool_key_cap := coalesce(pool_key_cap, p_key_cap);
                shard_key_cap := CASE WHEN rotate_keys THEN least(p_key_cap, pool_key_cap) ELSE 0 END;

                SELECT (SELECT count(*)::integer FROM bifrost_allocation.open_work AS i WHERE i.pool = p_pool)
                       + coalesce((SELECT p.active_count FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool), 0)
                       + coalesce((SELECT sum(ps.active_count)::integer FROM bifrost_allocation.pool_shard AS ps WHERE ps.pool = p_pool), 0)
                INTO pool_open;

                room := least(p_wanted, sr.capacity - sr.active_count, greatest(0, pool_cap - pool_open));
                IF room <= 0 THEN RETURN; END IF;

                span := p_stripe_end - p_stripe_start + 1;
                next_rng := sr.rng_state + 1;
                IF span <= 1 THEN
                    draw_a := p_stripe_start;
                    draw_b := p_stripe_start;
                ELSE
                    h1 := bifrost_allocation.dispatch_multiply((next_rng::bit(64)) # ((next_rng::bit(64)) >> 30), 13787848793156543929);
                    draw_a := p_stripe_start + (((h1 # (h1 >> 31))::bigint) & (span - 1))::integer;
                    h2 := bifrost_allocation.dispatch_multiply(h1 # (h1 >> 27), 10723151780598845931);
                    draw_b := p_stripe_start + (((h2 # (h2 >> 31))::bigint) & (span - 1))::integer;
                END IF;

                IF NOT rotate_keys AND sr.capacity <= sr.tenant_capacity THEN
                    SELECT count(*)::integer, min(t.tenant)
                    INTO tenant_count, sole_tenant
                    FROM (
                        SELECT wt.tenant
                        FROM bifrost_allocation.workflow_key_turn AS wt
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
                                      FROM bifrost_allocation.workflow_pending AS p
                                      WHERE p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                                        AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                        AND p.dispatch_deadline > batch_now
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT room)
                                     UNION ALL
                                     (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                                      FROM bifrost_allocation.workflow_pending AS p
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
                                 FROM bifrost_allocation.workflow_pending AS p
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
                            FROM bifrost_allocation.generation AS g
                            JOIN scopes AS s ON g.tenant = sole_tenant AND g.scope = s.scope AND g.generation = s.generation
                            ORDER BY g.scope
                            FOR SHARE OF g SKIP LOCKED
                        ), locked AS MATERIALIZED (
                            SELECT locked_pair.intent_tid, locked_pair.pending_tid, f.dispatch_rank, f.ord,
                                   bifrost_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                                   CASE WHEN p_claim THEN gen_random_uuid() END AS lid,
                                   batch_now AS admitted
                            FROM front AS f
                            JOIN fences AS g
                              ON g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                            CROSS JOIN LATERAL (
                                SELECT i.ctid AS intent_tid, p.ctid AS pending_tid
                                FROM bifrost_allocation.intent AS i
                                JOIN bifrost_allocation.workflow_pending AS p
                                  ON p.tenant = sole_tenant AND p.invocation_id = f.invocation_id
                                WHERE i.tenant = sole_tenant AND i.invocation_id = f.invocation_id
                                  AND p.pool = p_pool AND i.deadline > batch_now
                                  AND num_nonnulls(i.work_id) = 0
                                  AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                                  AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                                FOR UPDATE OF i, p SKIP LOCKED
                            ) AS locked_pair
                            ORDER BY f.ord
                        ), changed AS MATERIALIZED (
                            UPDATE bifrost_allocation.intent AS i
                            SET work_id = l.wid,
                                admitted_at = l.admitted,
                                supervisor_waiting = false,
                                fast_claim = p_claim,
                                dispatch_shard = p_owner_shard::smallint,
                                receipt_replay_until = CASE WHEN p_retention > interval '0' THEN l.admitted + p_retention END,
                                external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i.external_recheck_at END,
                                lease_id = CASE WHEN p_claim THEN l.lid ELSE i.lease_id END,
                                fast_lease_id = CASE WHEN p_claim THEN l.lid END,
                                lease_expires_at = CASE WHEN p_claim THEN l.admitted + p_lease_duration ELSE i.lease_expires_at END
                            FROM locked AS l
                            WHERE i.ctid = l.intent_tid AND num_nonnulls(i.work_id) = 0
                            RETURNING i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at, l.dispatch_rank, l.ord, l.pending_tid
                        ), retire AS (
                            DELETE FROM bifrost_allocation.workflow_pending AS q
                            USING changed AS c
                            WHERE q.ctid = c.pending_tid
                        ), upd_shard AS (
                            UPDATE bifrost_allocation.pool_shard AS ps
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
                    FROM bifrost_allocation.pool_shard_key AS psk
                    WHERE psk.pool = p_pool AND psk.shard = p_owner_shard
                    GROUP BY psk.tenant
                ), pool_key_totals AS MATERIALIZED (
                    SELECT psk.tenant, psk.key, sum(psk.active_count)::integer AS pool_active
                    FROM bifrost_allocation.pool_shard_key AS psk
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
                    FROM bifrost_allocation.pool_shard_key AS psk
                    JOIN tenant_totals AS tt ON tt.tenant = psk.tenant
                    LEFT JOIN pool_key_totals AS pkt ON pkt.tenant = psk.tenant AND pkt.key = psk.key
                    CROSS JOIN LATERAL (
                        SELECT CASE WHEN NOT rotate_keys OR probe.position <= psk.last_turn THEN psk.last_turn ELSE coalesce((SELECT p2.position FROM bifrost_allocation.workflow_pending AS p2 WHERE p2.pool = p_pool AND p2.tenant = psk.tenant AND p2.dispatch_key = psk.key AND p2.dispatch_stripe >= p_stripe_start AND p2.dispatch_stripe <= p_stripe_end AND p2.dispatch_stripe >= 0 AND p2.dispatch_key <> '' AND p2.dispatch_deadline > batch_now ORDER BY p2.position LIMIT 1), probe.position) END AS position
                        FROM (
                            SELECT p.position
                            FROM bifrost_allocation.workflow_pending AS p
                            WHERE p.pool = p_pool AND p.tenant = psk.tenant AND p.dispatch_key = psk.key
                              AND p.dispatch_stripe >= p_stripe_start AND p.dispatch_stripe <= p_stripe_end
                              AND p.dispatch_stripe >= 0
                              AND (NOT rotate_keys OR p.dispatch_key <> '')
                              AND p.dispatch_deadline > batch_now
                            ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                            LIMIT 1
                        ) AS probe
                    ) AS h
                    WHERE psk.pool = p_pool AND psk.shard = p_owner_shard
                      AND (NOT rotate_keys OR (psk.active_count < shard_key_cap AND coalesce(pkt.pool_active, psk.active_count) < pool_key_cap))
                ), ready_keys AS MATERIALIZED (
                    SELECT ek.tenant,
                           ek.key,
                           greatest(0, sr.tenant_capacity - ek.tenant_active)::integer AS tenant_room,
                           CASE
                               WHEN rotate_keys THEN least(greatest(0, shard_key_cap - ek.active_count), greatest(0, pool_key_cap - ek.pool_key_active))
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
                                  FROM bifrost_allocation.workflow_pending AS p
                                  WHERE p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                                    AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                    AND p.dispatch_deadline > batch_now
                                  ORDER BY p.dispatch_rank, p.position
                                  LIMIT q.quota)
                                 UNION ALL
                                 (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation, p.dispatch_deadline
                                  FROM bifrost_allocation.workflow_pending AS p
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
                             FROM bifrost_allocation.workflow_pending AS p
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
                    FROM bifrost_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g SKIP LOCKED
                ), locked AS MATERIALIZED (
                    SELECT locked_pair.intent_tid, locked_pair.pending_tid, f.tenant, f.key, f.dispatch_rank, f.ord,
                           bifrost_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                           CASE WHEN p_claim THEN gen_random_uuid() END AS lid,
                           batch_now AS admitted
                    FROM front AS f
                    JOIN fences AS g
                      ON g.tenant = f.tenant AND g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                    CROSS JOIN LATERAL (
                        SELECT i.ctid AS intent_tid, p.ctid AS pending_tid
                        FROM bifrost_allocation.intent AS i
                        JOIN bifrost_allocation.workflow_pending AS p
                          ON p.tenant = f.tenant AND p.invocation_id = f.invocation_id
                        WHERE i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                          AND p.pool = p_pool AND i.deadline > batch_now
                          AND num_nonnulls(i.work_id) = 0
                          AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                          AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                        FOR UPDATE OF i, p SKIP LOCKED
                    ) AS locked_pair
                    ORDER BY f.ord
                ), changed AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET work_id = l.wid,
                        admitted_at = l.admitted,
                        supervisor_waiting = false,
                        fast_claim = p_claim,
                        dispatch_shard = p_owner_shard::smallint,
                        receipt_replay_until = CASE WHEN p_retention > interval '0' THEN l.admitted + p_retention END,
                        external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i.external_recheck_at END,
                        lease_id = CASE WHEN p_claim THEN l.lid ELSE i.lease_id END,
                        fast_lease_id = CASE WHEN p_claim THEN l.lid END,
                        lease_expires_at = CASE WHEN p_claim THEN l.admitted + p_lease_duration ELSE i.lease_expires_at END
                    FROM locked AS l
                    WHERE i.ctid = l.intent_tid AND num_nonnulls(i.work_id) = 0
                    RETURNING i.tenant, l.key, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at, l.dispatch_rank, l.ord, l.pending_tid
                ), retire AS (
                    DELETE FROM bifrost_allocation.workflow_pending AS q
                    USING changed AS c
                    WHERE q.ctid = c.pending_tid
                ), upd_key AS (
                    UPDATE bifrost_allocation.pool_shard_key AS psk
                    SET active_count = psk.active_count + g.cnt,
                        last_turn = CASE WHEN rotate_keys
                            THEN nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
                            ELSE psk.last_turn END
                    FROM (
                        SELECT c.tenant, c.key, count(*)::integer AS cnt, max(c.ord) AS last_ord
                        FROM changed AS c
                        GROUP BY c.tenant, c.key
                        ORDER BY max(c.ord)
                    ) AS g
                    WHERE psk.pool = p_pool AND psk.shard = p_owner_shard AND psk.tenant = g.tenant AND psk.key = g.key
                ), upd_shard AS (
                    UPDATE bifrost_allocation.pool_shard AS ps
                    SET active_count = ps.active_count + (SELECT count(*)::integer FROM changed),
                        rng_state = next_rng
                    WHERE ps.pool = p_pool AND ps.shard = p_owner_shard
                )
                SELECT c.tenant, c.invocation_id, c.work_id, c.admitted_at, c.lease_id, c.payload, c.lease_expires_at, c.dispatch_rank, p_owner_shard
                FROM changed AS c
                ORDER BY c.ord;
            END
            $function$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.handoff_relaxed_shard_batch(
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
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $function$
            DECLARE
                sr bifrost_allocation.pool_shard%ROWTYPE;
                pool_key_cap integer := 0;
                shard_key_cap integer := 0;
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
                stolen bifrost_allocation.relaxed_shard_grant[];
                prior_lock_timeout text;
            BEGIN
                SELECT * INTO sr
                FROM bifrost_allocation.lock_relaxed_shard(
                    p_pool,
                    p_shard,
                    CASE WHEN p_wanted > 0 THEN p_key_cap ELSE 0 END,
                    p_wanted > 0 AND bifrost_allocation.collapsed_stripe_bound(p_pool, 1) IS NOT NULL);
                IF NOT FOUND THEN
                    RETURN QUERY
                    SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz, 0::bigint, 0
                    FROM bifrost_allocation.complete_relaxed_shard_batch(
                        p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons, p_pool) AS c;
                    RETURN;
                END IF;

                sr.stripe_start := coalesce(bifrost_allocation.collapsed_stripe_bound(p_pool, 1), sr.stripe_start);
                sr.stripe_end := coalesce(bifrost_allocation.collapsed_stripe_bound(p_pool, 2), sr.stripe_end);

                IF p_wanted <= 0 THEN
                    RETURN QUERY
                    SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz, 0::bigint, 0
                    FROM bifrost_allocation.complete_relaxed_shard_batch(
                        p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons, p_pool) AS c;
                    RETURN;
                END IF;

                IF rotate_keys THEN
                    SELECT CASE WHEN coalesce(p.fairness_concurrency, 0) > 0 THEN p.fairness_concurrency ELSE p_key_cap END
                    INTO pool_key_cap
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = p_pool;
                    pool_key_cap := coalesce(pool_key_cap, p_key_cap);
                    shard_key_cap := least(p_key_cap, pool_key_cap);
                END IF;

                span := sr.stripe_end - sr.stripe_start + 1;
                next_rng := sr.rng_state + 1;
                IF span <= 1 THEN
                    draw_a := sr.stripe_start;
                    draw_b := sr.stripe_start;
                ELSE
                    h1 := bifrost_allocation.dispatch_multiply((next_rng::bit(64)) # ((next_rng::bit(64)) >> 30), 13787848793156543929);
                    draw_a := sr.stripe_start + (((h1 # (h1 >> 31))::bigint) & (span - 1))::integer;
                    h2 := bifrost_allocation.dispatch_multiply(h1 # (h1 >> 27), 10723151780598845931);
                    draw_b := sr.stripe_start + (((h2 # (h2 >> 31))::bigint) & (span - 1))::integer;
                END IF;

                IF NOT rotate_keys AND sr.capacity <= sr.tenant_capacity THEN
                    SELECT count(*)::integer, min(t.tenant)
                    INTO tenant_count, sole_tenant
                    FROM (
                        SELECT wt.tenant
                        FROM bifrost_allocation.workflow_key_turn AS wt
                        WHERE wt.pool = p_pool AND wt.key = ''
                        LIMIT 2
                    ) AS t;
                END IF;

                IF tenant_count = 0 THEN
                    RETURN QUERY
                    SELECT true, c.tenant, NULL::uuid, c.work_id, c.revision, c.recorded_at, NULL::uuid, NULL::text, NULL::timestamptz, 0::bigint, 0
                    FROM bifrost_allocation.complete_relaxed_shard_batch(
                        p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons, p_pool) AS c;
                    RETURN;
                END IF;

                IF tenant_count = 1 THEN
                    FOR rec IN (
                    WITH comp_inputs AS MATERIALIZED (
                        SELECT DISTINCT ON (a.tn, a.wid)
                            a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind, i.scope, i.generation,
                            NULLIF(a.res, '') AS result_ref, NULLIF(a.rsn, '') AS reason
                        FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                            WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                        JOIN bifrost_allocation.intent AS i
                          ON i.tenant = a.tn AND i.work_id = a.wid
                        WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                          AND a.kd IN (1, 2, 4)
                          AND i.pool = p_pool
                          AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lid
                          AND i.lease_expires_at > clock_timestamp()
                        ORDER BY a.tn, a.wid, a.ord
                    ), comp_scopes AS MATERIALIZED (
                        SELECT DISTINCT a.tenant, a.scope, a.generation FROM comp_inputs AS a
                    ), comp_fences AS MATERIALIZED (
                        SELECT g.tenant, g.scope, g.generation
                        FROM bifrost_allocation.generation AS g
                        JOIN comp_scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.tenant, g.scope
                        FOR SHARE OF g
                    ), comp_prior_locked AS MATERIALIZED (
                        SELECT i.ctid AS intent_tid, i.tenant, i.work_id, i.dispatch_shard, i.fast_claim,
                               i.lease_expires_at,
                               a.kind, a.result_ref, a.reason, a.lease_id
                        FROM comp_inputs AS a
                        JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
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
                                   FROM bifrost_allocation.workflow_pending AS p
                                   WHERE gr.room > 0 AND p.pool = p_pool AND p.tenant = sole_tenant AND p.dispatch_key = ''
                                     AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                     AND p.dispatch_deadline > batch_now
                                   ORDER BY p.dispatch_rank, p.position
                                   LIMIT gr.room)
                                  UNION ALL
                                  (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                                   FROM bifrost_allocation.workflow_pending AS p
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
                             FROM bifrost_allocation.workflow_pending AS p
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
                        FROM bifrost_allocation.generation AS g
                        JOIN grant_scopes AS s ON g.tenant = sole_tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.scope
                        FOR SHARE OF g SKIP LOCKED
                    ), grant_locked AS MATERIALIZED (
                        SELECT locked_pair.intent_tid, locked_pair.pending_tid, f.invocation_id, f.dispatch_rank, f.ord,
                               bifrost_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                               CASE WHEN p_claim THEN gen_random_uuid() END AS lid
                        FROM front AS f
                        JOIN grant_fences AS g ON g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                        CROSS JOIN LATERAL (
                            SELECT i.ctid AS intent_tid, p.ctid AS pending_tid
                            FROM bifrost_allocation.intent AS i
                            JOIN bifrost_allocation.workflow_pending AS p
                              ON p.tenant = sole_tenant AND p.invocation_id = f.invocation_id
                            WHERE i.tenant = sole_tenant AND i.invocation_id = f.invocation_id
                              AND p.pool = p_pool AND i.deadline > batch_now
                              AND num_nonnulls(i.work_id) = 0
                              AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                              AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                            FOR UPDATE OF i, p SKIP LOCKED
                        ) AS locked_pair
                        ORDER BY f.ord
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
                        UPDATE bifrost_allocation.intent AS i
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
                            fast_lease_id = CASE WHEN d.op_complete THEN i.fast_lease_id WHEN p_claim THEN d.lid ELSE i.fast_lease_id END,
                            lease_expires_at = CASE WHEN d.op_complete THEN NULL WHEN p_claim THEN batch_now + p_lease_duration ELSE i.lease_expires_at END,
                            completed_at = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN batch_now ELSE i.completed_at END,
                            result_reference = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.result_ref ELSE i.result_reference END,
                            outcome_reason = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.reason ELSE i.outcome_reason END
                        FROM delta AS d
                        WHERE i.ctid = d.intent_tid
                          AND ((d.op_complete AND i.outcome_kind IS NULL) OR (NOT d.op_complete AND i.work_id IS NULL))
                        RETURNING d.op_complete, d.pending_tid, i.tenant, i.invocation_id, i.work_id, i.revision,
                                  d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                                  d.dispatch_shard, d.fast_claim, d.dispatch_rank, d.ord, i.fast_lease_id
                    ), written_outcomes AS MATERIALIZED (
                        INSERT INTO bifrost_allocation.outcome
                            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                        SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, batch_now
                        FROM all_updated AS u
                        WHERE u.op_complete AND NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
                        RETURNING bifrost_allocation.outcome.tenant, bifrost_allocation.outcome.work_id,
                                  bifrost_allocation.outcome.revision, bifrost_allocation.outcome.recorded_at
                    ), all_journal AS (
                        INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
                        SELECT u.tenant, u.work_id, 2, 1, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        WHERE u.op_complete AND u.fast_claim AND u.fast_lease_id IS NULL
                        UNION ALL
                        SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        CROSS JOIN LATERAL (
                            SELECT a.sequence, a.attempt, a.lease_fingerprint
                            FROM bifrost_allocation.attempt_event AS a
                            WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                            ORDER BY a.sequence DESC
                            LIMIT 1
                        ) AS e
                        WHERE u.op_complete AND NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lid))
                    ), retire_pending AS (
                        DELETE FROM bifrost_allocation.workflow_pending AS q
                        USING all_updated AS u
                        WHERE NOT u.op_complete AND q.ctid = u.pending_tid
                    ), upd_own_shard AS (
                        UPDATE bifrost_allocation.pool_shard AS ps
                        SET active_count = greatest(
                                0,
                                ps.active_count
                                - (SELECT count(*)::integer FROM all_updated WHERE op_complete AND dispatch_shard = p_shard)
                                + (SELECT count(*)::integer FROM all_updated WHERE NOT op_complete)),
                            rng_state = next_rng
                        WHERE ps.pool = p_pool AND ps.shard = p_shard
                    ), upd_other_shards AS (
                        UPDATE bifrost_allocation.pool_shard AS ps
                        SET active_count = greatest(0, ps.active_count - d.cnt)
                        FROM (
                            SELECT u.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                            FROM all_updated AS u
                            WHERE u.op_complete AND u.dispatch_shard IS NOT NULL AND u.dispatch_shard <> p_shard
                            GROUP BY u.dispatch_shard
                        ) AS d
                        WHERE ps.pool = p_pool AND ps.shard = d.shard
                    )
                    SELECT true AS finished, u.tenant, NULL::uuid AS invocation_id, u.work_id, u.revision, batch_now AS timestamp_utc,
                           NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at, 0::bigint AS dispatch_rank, 0 AS assigned_shard
                    FROM all_updated AS u
                    WHERE u.op_complete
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
                            a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind, i.scope, i.generation,
                            NULLIF(a.res, '') AS result_ref, NULLIF(a.rsn, '') AS reason
                        FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                            WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                        JOIN bifrost_allocation.intent AS i
                          ON i.tenant = a.tn AND i.work_id = a.wid
                        WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                          AND a.kd IN (1, 2, 4)
                          AND i.pool = p_pool
                          AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lid
                          AND i.lease_expires_at > clock_timestamp()
                        ORDER BY a.tn, a.wid, a.ord
                    ), comp_scopes AS MATERIALIZED (
                        SELECT DISTINCT a.tenant, a.scope, a.generation FROM comp_inputs AS a
                    ), comp_fences AS MATERIALIZED (
                        SELECT g.tenant, g.scope, g.generation
                        FROM bifrost_allocation.generation AS g
                        JOIN comp_scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.tenant, g.scope
                        FOR SHARE OF g
                    ), comp_prior_locked AS MATERIALIZED (
                        SELECT i.ctid AS intent_tid, i.tenant, i.work_id, i.dispatch_shard, coalesce(i.fairness_key, '') AS key, i.fast_claim,
                               i.lease_expires_at,
                               a.kind, a.result_ref, a.reason, a.lease_id
                        FROM comp_inputs AS a
                        JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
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
                        FROM bifrost_allocation.pool_shard_key AS psk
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
                        FROM bifrost_allocation.pool_shard_key AS psk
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
                        JOIN bifrost_allocation.pool_shard_key AS psk ON gr.room > 0
                        JOIN tenant_totals AS tt ON tt.tenant = psk.tenant
                        LEFT JOIN comp_key_dec AS ck ON ck.tenant = psk.tenant AND ck.key = psk.key
                        LEFT JOIN pool_key_totals AS pkt ON pkt.tenant = psk.tenant AND pkt.key = psk.key
                        CROSS JOIN LATERAL (
                            SELECT CASE WHEN NOT rotate_keys OR probe.position <= psk.last_turn THEN psk.last_turn ELSE coalesce((SELECT p2.position FROM bifrost_allocation.workflow_pending AS p2 WHERE p2.pool = p_pool AND p2.tenant = psk.tenant AND p2.dispatch_key = psk.key AND p2.dispatch_stripe >= sr.stripe_start AND p2.dispatch_stripe <= sr.stripe_end AND p2.dispatch_stripe >= 0 AND p2.dispatch_key <> '' AND p2.dispatch_deadline > batch_now ORDER BY p2.position LIMIT 1), probe.position) END AS position
                            FROM (
                                SELECT p.position
                                FROM bifrost_allocation.workflow_pending AS p
                                WHERE p.pool = p_pool AND p.tenant = psk.tenant AND p.dispatch_key = psk.key
                                  AND p.dispatch_stripe >= sr.stripe_start AND p.dispatch_stripe <= sr.stripe_end
                                  AND p.dispatch_stripe >= 0
                                  AND (NOT rotate_keys OR p.dispatch_key <> '')
                                  AND p.dispatch_deadline > batch_now
                                ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                                LIMIT 1
                            ) AS probe
                        ) AS h
                        WHERE psk.pool = p_pool AND psk.shard = p_shard
                          AND (NOT rotate_keys OR (greatest(0, psk.active_count - coalesce(ck.cnt, 0)) < shard_key_cap
                               AND coalesce(pkt.pool_active, greatest(0, psk.active_count - coalesce(ck.cnt, 0))) < pool_key_cap))
                    ), ready_keys AS MATERIALIZED (
                        SELECT ek.tenant,
                               ek.key,
                               greatest(0, sr.tenant_capacity - ek.tenant_active)::integer AS tenant_room,
                               CASE
                                   WHEN rotate_keys THEN least(greatest(0, shard_key_cap - ek.eff_active), greatest(0, pool_key_cap - ek.pool_key_active))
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
                                      FROM bifrost_allocation.workflow_pending AS p
                                      WHERE p.pool = p_pool AND p.tenant = rk.tenant AND p.dispatch_key = rk.key
                                        AND p.dispatch_stripe = draw_a AND p.dispatch_stripe >= 0
                                        AND p.dispatch_deadline > batch_now
                                      ORDER BY p.dispatch_rank, p.position
                                      LIMIT q.quota)
                                     UNION ALL
                                     (SELECT p.invocation_id, p.position, p.dispatch_rank, p.dispatch_scope, p.dispatch_generation
                                      FROM bifrost_allocation.workflow_pending AS p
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
                                 FROM bifrost_allocation.workflow_pending AS p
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
                        FROM bifrost_allocation.generation AS g
                        JOIN grant_scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                        ORDER BY g.tenant, g.scope
                        FOR SHARE OF g SKIP LOCKED
                    ), grant_locked AS MATERIALIZED (
                        SELECT locked_pair.intent_tid, locked_pair.pending_tid, f.tenant, f.key, f.invocation_id, f.dispatch_rank, f.ord,
                               bifrost_allocation.work_uuid_v7(batch_now, f.ord) AS wid,
                               CASE WHEN p_claim THEN gen_random_uuid() END AS lid
                        FROM front AS f
                        JOIN grant_fences AS g ON g.tenant = f.tenant AND g.scope = f.dispatch_scope AND g.generation = f.dispatch_generation
                        CROSS JOIN LATERAL (
                            SELECT i.ctid AS intent_tid, p.ctid AS pending_tid
                            FROM bifrost_allocation.intent AS i
                            JOIN bifrost_allocation.workflow_pending AS p
                              ON p.tenant = f.tenant AND p.invocation_id = f.invocation_id
                            WHERE i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                              AND p.pool = p_pool AND i.deadline > batch_now
                              AND num_nonnulls(i.work_id) = 0
                              AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                              AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                            FOR UPDATE OF i, p SKIP LOCKED
                        ) AS locked_pair
                        ORDER BY f.ord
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
                        UPDATE bifrost_allocation.intent AS i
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
                            fast_lease_id = CASE WHEN d.op_complete THEN i.fast_lease_id WHEN p_claim THEN d.lid ELSE i.fast_lease_id END,
                            lease_expires_at = CASE WHEN d.op_complete THEN NULL WHEN p_claim THEN batch_now + p_lease_duration ELSE i.lease_expires_at END,
                            completed_at = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN batch_now ELSE i.completed_at END,
                            result_reference = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.result_ref ELSE i.result_reference END,
                            outcome_reason = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.reason ELSE i.outcome_reason END
                        FROM delta AS d
                        WHERE i.ctid = d.intent_tid
                          AND ((d.op_complete AND i.outcome_kind IS NULL) OR (NOT d.op_complete AND i.work_id IS NULL))
                        RETURNING d.op_complete, d.pending_tid, i.tenant, d.key, i.invocation_id, i.work_id, i.revision,
                                  d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                                  d.dispatch_shard, d.fast_claim, d.dispatch_rank, d.ord, i.fast_lease_id
                    ), written_outcomes AS MATERIALIZED (
                        INSERT INTO bifrost_allocation.outcome
                            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                        SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, batch_now
                        FROM all_updated AS u
                        WHERE u.op_complete AND NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
                        RETURNING bifrost_allocation.outcome.tenant, bifrost_allocation.outcome.work_id,
                                  bifrost_allocation.outcome.revision, bifrost_allocation.outcome.recorded_at
                    ), all_journal AS (
                        INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
                        SELECT u.tenant, u.work_id, 2, 1, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        WHERE u.op_complete AND u.fast_claim AND u.fast_lease_id IS NULL
                        UNION ALL
                        SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, batch_now, NULL::bytea, u.revision
                        FROM all_updated AS u
                        CROSS JOIN LATERAL (
                            SELECT a.sequence, a.attempt, a.lease_fingerprint
                            FROM bifrost_allocation.attempt_event AS a
                            WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                            ORDER BY a.sequence DESC
                            LIMIT 1
                        ) AS e
                        WHERE u.op_complete AND NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lid))
                    ), retire_pending AS (
                        DELETE FROM bifrost_allocation.workflow_pending AS q
                        USING all_updated AS u
                        WHERE NOT u.op_complete AND q.ctid = u.pending_tid
                    ), upd_own_keys AS (
                        UPDATE bifrost_allocation.pool_shard_key AS psk
                        SET active_count = greatest(0, psk.active_count - kd.dec_cnt + kd.inc_cnt),
                            last_turn = CASE
                                WHEN rotate_keys AND kd.inc_cnt > 0
                                THEN nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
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
                        UPDATE bifrost_allocation.pool_shard_key AS psk
                        SET active_count = greatest(0, psk.active_count - d.cnt)
                        FROM (
                            SELECT u.dispatch_shard::integer AS shard, u.tenant, u.key, count(*)::integer AS cnt
                            FROM all_updated AS u
                            WHERE u.op_complete AND u.dispatch_shard IS NOT NULL AND u.dispatch_shard <> p_shard
                            GROUP BY u.dispatch_shard, u.tenant, u.key
                        ) AS d
                        WHERE psk.pool = p_pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key
                    ), upd_own_shard AS (
                        UPDATE bifrost_allocation.pool_shard AS ps
                        SET active_count = greatest(
                                0,
                                ps.active_count
                                - (SELECT count(*)::integer FROM all_updated WHERE op_complete AND dispatch_shard = p_shard)
                                + (SELECT count(*)::integer FROM all_updated WHERE NOT op_complete)),
                            rng_state = next_rng
                        WHERE ps.pool = p_pool AND ps.shard = p_shard
                    ), upd_other_shards AS (
                        UPDATE bifrost_allocation.pool_shard AS ps
                        SET active_count = greatest(0, ps.active_count - d.cnt)
                        FROM (
                            SELECT u.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                            FROM all_updated AS u
                            WHERE u.op_complete AND u.dispatch_shard IS NOT NULL AND u.dispatch_shard <> p_shard
                            GROUP BY u.dispatch_shard
                        ) AS d
                        WHERE ps.pool = p_pool AND ps.shard = d.shard
                    )
                    SELECT true AS finished, u.tenant, NULL::uuid AS invocation_id, u.work_id, u.revision, batch_now AS timestamp_utc,
                           NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at, 0::bigint AS dispatch_rank, 0 AS assigned_shard
                    FROM all_updated AS u
                    WHERE u.op_complete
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
                FROM bifrost_allocation.pool_shard AS ps
                WHERE ps.pool = p_pool AND ps.shard = p_shard;

                remaining_wanted := p_wanted - granted_count;
                IF sr.active_count < sr.capacity AND remaining_wanted > 0 AND bifrost_allocation.collapsed_stripe_bound(p_pool, 1) IS NULL THEN
                    IF p_replace_accepted_only THEN
                        steal_budget := least(remaining_wanted, comp_count - granted_count, sr.capacity - sr.active_count);
                    ELSE
                        steal_budget := least(remaining_wanted, sr.capacity - sr.active_count);
                    END IF;

                    IF steal_budget > 0 THEN
                        prior_lock_timeout := current_setting('lock_timeout');
                        stolen := NULL;
                        BEGIN
                            PERFORM set_config('lock_timeout', '25ms', true);
                            SELECT array_agg(ROW(g.tenant, g.invocation_id, g.work_id, g.admitted_at, g.lease_id, g.payload,
                                                 g.lease_expires_at, g.dispatch_rank, g.assigned_shard)::bifrost_allocation.relaxed_shard_grant)
                            INTO stolen
                            FROM bifrost_allocation.grant_relaxed_shard_batch(
                                p_pool, p_shard, steal_budget, p_key_cap, p_retention, p_max_window, p_claim, p_lease_duration) AS g;
                        EXCEPTION WHEN lock_not_available THEN
                            stolen := NULL;
                        END;
                        PERFORM set_config('lock_timeout', prior_lock_timeout, true);
                        RETURN QUERY
                        SELECT false, g.tenant, g.invocation_id, g.work_id, 0::bigint, g.admitted_at, g.lease_id, g.payload, g.lease_expires_at, g.dispatch_rank, g.assigned_shard
                        FROM unnest(stolen) AS g;
                    END IF;
                END IF;
            END
            $function$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 43,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
