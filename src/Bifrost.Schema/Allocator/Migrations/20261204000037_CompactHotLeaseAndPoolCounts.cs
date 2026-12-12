// =============================================================================
// <copyright file="20261204000037_CompactHotLeaseAndPoolCounts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Replaces per-job <c>bifrost_allocation.open_work</c> trigger inserts and deletes on unsharded unkeyed
/// <c>fast_claim</c> pools with resident <c>bifrost_allocation.pool.active_count</c> and
/// <c>bifrost_allocation.pool_tenant_active</c> counters (<c>fillfactor = 50</c>), retains
/// <c>bifrost_allocation.intent</c> <c>fillfactor = 28</c> so 3-phase <c>Pending -&gt; Grant -&gt; Complete</c>
/// tuple chains fit on one 8 KiB heap page with &gt;90% HOT completions, and consolidates
/// duplicate retained-search B-tree indexing on <c>intent</c>.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000037_CompactHotLeaseAndPoolCounts")]
internal sealed class CompactHotLeaseAndPoolCounts : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<int>(
            name: "active_count",
            schema: "bifrost_allocation",
            table: "pool",
            type: "integer",
            nullable: false,
            defaultValue: 0);

        migrationBuilder.AddCheckConstraint(
            name: "pool_active_count_check",
            schema: "bifrost_allocation",
            table: "pool",
            sql: "(active_count >= 0)");

        migrationBuilder.CreateTable(
            name: "pool_tenant_active",
            schema: "bifrost_allocation",
            columns: table => new
            {
                pool = table.Column<string>(type: "text", nullable: false, collation: "C"),
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                active_count = table.Column<int>(type: "integer", nullable: false, defaultValue: 0),
            },
            constraints: table =>
            {
                table.PrimaryKey("pool_tenant_active_pkey", x => new { x.pool, x.tenant });
                table.CheckConstraint("pool_tenant_active_bounds_check", "(active_count >= 0)");
            });

        migrationBuilder.DropIndex(
            name: "intent_retained_scope_search",
            schema: "bifrost_allocation",
            table: "intent");

        migrationBuilder.DropIndex(
            name: "intent_retained_pool_search",
            schema: "bifrost_allocation",
            table: "intent");

        migrationBuilder.Sql("""
            ALTER TABLE bifrost_allocation.pool SET (fillfactor = 50);
            ALTER TABLE bifrost_allocation.pool_tenant_active SET (fillfactor = 50);
            ALTER TABLE bifrost_allocation.intent SET (fillfactor = 38);
            ALTER INDEX bifrost_allocation.intent_pkey SET (fillfactor = 48);
            ALTER INDEX bifrost_allocation.intent_tenant_pool_scope_operation_key_key SET (fillfactor = 48);

            ALTER FUNCTION bifrost_allocation.grant_relaxed_shard_core(
                text, integer, integer, integer, integer, integer, interval, interval, boolean, interval)
                SET jit = off;

            ALTER FUNCTION bifrost_allocation.grant_relaxed_shard_batch(
                text, integer, integer, integer, interval, interval, boolean, interval)
                SET jit = off;

            ALTER FUNCTION bifrost_allocation.complete_relaxed_shard_batch(
                text[], uuid[], uuid[], smallint[], text[], text[], text)
                SET jit = off;

            ALTER FUNCTION bifrost_allocation.handoff_relaxed_shard_batch(
                text[], uuid[], uuid[], smallint[], text[], text[], text, integer, integer, boolean, integer,
                interval, interval, boolean, interval)
                SET jit = off;

            DROP TRIGGER IF EXISTS remember_lease ON bifrost_allocation.intent;
            CREATE TRIGGER remember_lease_insert
                BEFORE INSERT ON bifrost_allocation.intent
                FOR EACH ROW
                WHEN (NEW.lease_id IS NOT NULL AND NEW.ever_leased IS NOT TRUE)
                EXECUTE FUNCTION bifrost_allocation.remember_lease();
            CREATE TRIGGER remember_lease_update
                BEFORE UPDATE OF lease_id, ever_leased ON bifrost_allocation.intent
                FOR EACH ROW
                WHEN ((NEW.lease_id IS NOT NULL AND NEW.ever_leased IS NOT TRUE)
                   OR (NEW.lease_id IS NULL AND NEW.ever_leased IS DISTINCT FROM OLD.ever_leased))
                EXECUTE FUNCTION bifrost_allocation.remember_lease();

            DROP TRIGGER IF EXISTS remember_foreign_lease ON bifrost_allocation.intent;
            CREATE TRIGGER remember_foreign_lease_insert
                BEFORE INSERT ON bifrost_allocation.intent
                FOR EACH ROW
                EXECUTE FUNCTION bifrost_allocation.remember_foreign_lease();
            CREATE TRIGGER remember_foreign_lease_update
                BEFORE UPDATE OF lease_id, fast_lease_id, supervised_lease, foreign_leased ON bifrost_allocation.intent
                FOR EACH ROW
                WHEN (
                    (coalesce(current_setting('bifrost.supervised_claim', true), '') = 'on'
                     AND ((NEW.lease_id IS NOT NULL AND NEW.lease_id IS DISTINCT FROM OLD.lease_id AND NEW.supervised_lease IS DISTINCT FROM NEW.lease_id)
                       OR (NOT (NEW.lease_id IS NOT NULL AND NEW.lease_id IS DISTINCT FROM OLD.lease_id)
                           AND NEW.fast_lease_id IS NOT NULL AND NEW.fast_lease_id IS DISTINCT FROM OLD.fast_lease_id AND NEW.supervised_lease IS DISTINCT FROM NEW.fast_lease_id)))
                    OR (NEW.foreign_leased IS DISTINCT FROM (
                        CASE
                            WHEN (NEW.lease_id IS NOT NULL AND NEW.lease_id IS DISTINCT FROM OLD.lease_id
                                  AND coalesce(current_setting('bifrost.supervised_claim', true), '') <> 'on'
                                  AND NEW.lease_id IS DISTINCT FROM NEW.supervised_lease)
                              OR (NEW.fast_lease_id IS NOT NULL AND NEW.fast_lease_id IS DISTINCT FROM OLD.fast_lease_id
                                  AND NOT (coalesce(current_setting('bifrost.supervised_claim', true), '') = 'on'
                                           AND NOT (NEW.lease_id IS NOT NULL AND NEW.lease_id IS DISTINCT FROM OLD.lease_id))
                                  AND NEW.fast_lease_id IS DISTINCT FROM NEW.supervised_lease)
                            THEN true
                            ELSE OLD.foreign_leased
                        END))
                )
                EXECUTE FUNCTION bifrost_allocation.remember_foreign_lease();

            LOCK TABLE bifrost_allocation.pool IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE bifrost_allocation.pool_tenant_active IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE bifrost_allocation.intent IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE bifrost_allocation.open_work IN SHARE ROW EXCLUSIVE MODE;

            WITH fast_open AS (
                SELECT i.pool, i.tenant, count(*)::integer AS cnt
                FROM bifrost_allocation.intent AS i
                WHERE i.work_id IS NOT NULL
                  AND i.outcome_kind IS NULL
                  AND i.dispatch_shard IS NULL
                  AND i.fast_claim
                  AND i.fairness_key IS NULL
                GROUP BY i.pool, i.tenant
            ),
            ins_tenant AS (
                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                SELECT fo.pool, fo.tenant, fo.cnt
                FROM fast_open AS fo
                ORDER BY fo.pool COLLATE "C", fo.tenant COLLATE "C"
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = EXCLUDED.active_count
            )
            INSERT INTO bifrost_allocation.pool (pool, active_count)
            SELECT psum.pool, psum.total
            FROM (
                SELECT fo.pool, sum(fo.cnt)::integer AS total
                FROM fast_open AS fo
                GROUP BY fo.pool
                ORDER BY fo.pool COLLATE "C"
            ) AS psum
            ON CONFLICT (pool) DO UPDATE
            SET active_count = EXCLUDED.active_count;

            DELETE FROM bifrost_allocation.open_work AS ow
            USING bifrost_allocation.intent AS i
            WHERE i.tenant = ow.tenant
              AND i.invocation_id = ow.invocation_id
              AND i.dispatch_shard IS NULL
              AND i.fast_claim
              AND i.fairness_key IS NULL;

            CREATE OR REPLACE FUNCTION bifrost_allocation.clean_deleted_open_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $$
            BEGIN
                IF EXISTS (
                    SELECT 1 FROM old_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND fast_claim AND fairness_key IS NULL) THEN
                    UPDATE bifrost_allocation.pool AS p
                    SET active_count = greatest(0, p.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, count(*)::integer AS cnt
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                          AND o.fast_claim AND o.fairness_key IS NULL
                        GROUP BY o.pool
                        ORDER BY o.pool COLLATE "C"
                    ) AS d
                    WHERE p.pool = d.pool;

                    UPDATE bifrost_allocation.pool_tenant_active AS pta
                    SET active_count = greatest(0, pta.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, o.tenant, count(*)::integer AS cnt
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                          AND o.fast_claim AND o.fairness_key IS NULL
                        GROUP BY o.pool, o.tenant
                        ORDER BY o.pool COLLATE "C", o.tenant COLLATE "C"
                    ) AS d
                    WHERE pta.pool = d.pool AND pta.tenant = d.tenant;
                END IF;

                IF EXISTS (
                    SELECT 1 FROM old_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND (NOT fast_claim OR fairness_key IS NOT NULL)) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                          AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL)
                    )
                    DELETE FROM bifrost_allocation.open_work AS ow
                    USING closed
                    WHERE ow.pool = closed.pool AND ow.tenant = closed.tenant AND ow.work_id = closed.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NOT NULL
                    )
                    DELETE FROM bifrost_allocation.shard_held_work AS sw
                    USING closed
                    WHERE sw.pool = closed.pool AND sw.tenant = closed.tenant AND sw.work_id = closed.work_id;
                END IF;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_inserted_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET jit = off
            AS $$
            DECLARE
                kernel_counts boolean;
            BEGIN
                -- A kernel lane function sets bifrost.kernel_counts and adds the net change of the unkeyed fast_claim
                -- counters itself, once per call. Its statements never change a row's class, so when every row is an
                -- unkeyed fast_claim row no branch below applies; with other rows, every other branch still runs.
                kernel_counts := coalesce(current_setting('bifrost.kernel_counts', true), '') = 'on';
                IF kernel_counts AND NOT EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE NOT (work_id IS NOT NULL AND dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL)) THEN
                    RETURN NULL;
                END IF;

                IF NOT kernel_counts AND EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND fast_claim AND fairness_key IS NULL) THEN
                    INSERT INTO bifrost_allocation.pool (pool, active_count)
                    SELECT d.pool, d.cnt
                    FROM (
                        SELECT n.pool, count(*)::integer AS cnt
                        FROM new_rows AS n
                        WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                          AND n.fast_claim AND n.fairness_key IS NULL
                        GROUP BY n.pool
                        ORDER BY n.pool COLLATE "C"
                    ) AS d
                    ON CONFLICT (pool) DO UPDATE
                    SET active_count = bifrost_allocation.pool.active_count + EXCLUDED.active_count;

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    SELECT d.pool, d.tenant, d.cnt
                    FROM (
                        SELECT n.pool, n.tenant, count(*)::integer AS cnt
                        FROM new_rows AS n
                        WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                          AND n.fast_claim AND n.fairness_key IS NULL
                        GROUP BY n.pool, n.tenant
                        ORDER BY n.pool COLLATE "C", n.tenant COLLATE "C"
                    ) AS d
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = bifrost_allocation.pool_tenant_active.active_count + EXCLUDED.active_count;
                END IF;

                IF EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND (NOT fast_claim OR fairness_key IS NOT NULL)) THEN
                    INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id, n.fairness_key, n.supervisor_retry_at
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL)
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NOT NULL
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) THEN
                    INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                    SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                        jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                        true
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND NOT n.fast_claim;
                END IF;

                RETURN NULL;
            END
            $$;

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
                -- A kernel lane function sets bifrost.kernel_counts and adds the net change of the unkeyed fast_claim
                -- counters itself, once per call. Its statements never change a row's class, so when every row is an
                -- unkeyed fast_claim row no branch below applies; with other rows, every other branch still runs.
                kernel_counts := coalesce(current_setting('bifrost.kernel_counts', true), '') = 'on';
                IF kernel_counts AND NOT EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE NOT (work_id IS NOT NULL AND dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL)) THEN
                    RETURN NULL;
                END IF;

                IF NOT kernel_counts AND EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL)
                       <> (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL)) THEN
                    INSERT INTO bifrost_allocation.pool (pool, active_count)
                    SELECT pd.pool, greatest(0, pd.delta)
                    FROM (
                        SELECT n.pool,
                               sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL THEN 1 ELSE 0 END))::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        GROUP BY n.pool
                        HAVING sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL THEN 1 ELSE 0 END)) <> 0
                        ORDER BY n.pool COLLATE "C"
                    ) AS pd
                    ON CONFLICT (pool) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool.active_count + (
                        SELECT sum((CASE WHEN n2.work_id IS NOT NULL AND n2.outcome_kind IS NULL AND n2.dispatch_shard IS NULL AND n2.fast_claim AND n2.fairness_key IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o2.work_id IS NOT NULL AND o2.outcome_kind IS NULL AND o2.dispatch_shard IS NULL AND o2.fast_claim AND o2.fairness_key IS NULL THEN 1 ELSE 0 END))::integer
                        FROM old_rows AS o2
                        JOIN new_rows AS n2 USING (tenant, invocation_id)
                        WHERE n2.pool = EXCLUDED.pool));

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    SELECT td.pool, td.tenant, greatest(0, td.delta)
                    FROM (
                        SELECT n.pool, n.tenant,
                               sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL THEN 1 ELSE 0 END))::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        GROUP BY n.pool, n.tenant
                        HAVING sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL THEN 1 ELSE 0 END)) <> 0
                        ORDER BY n.pool COLLATE "C", n.tenant COLLATE "C"
                    ) AS td
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool_tenant_active.active_count + (
                        SELECT sum((CASE WHEN n2.work_id IS NOT NULL AND n2.outcome_kind IS NULL AND n2.dispatch_shard IS NULL AND n2.fast_claim AND n2.fairness_key IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o2.work_id IS NOT NULL AND o2.outcome_kind IS NULL AND o2.dispatch_shard IS NULL AND o2.fast_claim AND o2.fairness_key IS NULL THEN 1 ELSE 0 END))::integer
                        FROM old_rows AS o2
                        JOIN new_rows AS n2 USING (tenant, invocation_id)
                        WHERE n2.pool = EXCLUDED.pool AND n2.tenant = EXCLUDED.tenant));
                END IF;

                -- Inline success has no intermediate open lease, shard hold or physical history.
                IF NOT EXISTS (SELECT FROM old_rows WHERE work_id IS NOT NULL)
                   AND NOT EXISTS (SELECT FROM new_rows WHERE NOT fast_claim OR work_id IS NULL
                                   OR outcome_kind IS NULL OR dispatch_shard IS NOT NULL) THEN
                    RETURN NULL;
                END IF;

                -- A fast batch contains only new leases and their predecessors' terminal transitions.
                -- Reject the whole shortcut on retries, moves, key changes, or any other mixed update.
                IF NOT EXISTS (
                    SELECT FROM old_rows o FULL JOIN new_rows n USING (tenant, invocation_id)
                    WHERE (n.fast_claim AND n.work_id IS NOT NULL AND n.pool = o.pool
                       AND o.outcome_kind IS NULL AND o.fairness_key IS NULL AND n.fairness_key IS NULL
                       AND ((o.work_id IS NULL AND n.outcome_kind IS NULL)
                         OR (o.fast_claim AND o.work_id = n.work_id AND n.outcome_kind IS NOT NULL
                             AND n.dispatch_shard IS NULL))) IS NOT TRUE
                ) THEN
                    IF EXISTS (SELECT FROM new_rows WHERE dispatch_shard IS NOT NULL)
                       OR EXISTS (SELECT FROM old_rows WHERE dispatch_shard IS NOT NULL) THEN
                        INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                        SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE dispatch_shard IS NOT NULL
                        ON CONFLICT (pool, tenant, work_id) DO NOTHING;

                        DELETE FROM bifrost_allocation.shard_held_work h USING old_rows o
                        WHERE o.dispatch_shard IS NOT NULL AND h.pool = o.pool
                          AND h.tenant = o.tenant AND h.work_id = o.work_id;
                    END IF;

                    -- Unsharded fast claims were counted above. They never enter open_work.
                    RETURN NULL;
                END IF;

                IF EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND (NOT fast_claim OR fairness_key IS NOT NULL)) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id FROM old_rows
                              WHERE NOT (work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL))) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows
                              WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL)) AS n
                            USING (tenant, invocation_id)) THEN
                        INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                        SELECT n.pool, n.tenant, n.work_id, n.invocation_id, n.fairness_key, n.supervisor_retry_at
                        FROM (SELECT tenant, invocation_id FROM old_rows
                              WHERE NOT (work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL))) AS o
                        JOIN (SELECT pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at FROM new_rows
                              WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL)) AS n
                            USING (tenant, invocation_id)
                        ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                    END IF;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL)
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at) THEN
                    UPDATE bifrost_allocation.open_work AS ow
                    SET supervisor_retry_at = n.supervisor_retry_at
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL)
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at
                      AND ow.pool = n.pool AND ow.tenant = n.tenant AND ow.work_id = n.work_id;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL))
                      AND NOT (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL))) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL))
                          AND NOT (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL))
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

            CREATE OR REPLACE FUNCTION bifrost_allocation.sweep_idle_key_turns(p_pool text, p_limit integer DEFAULT 64)
            RETURNS integer
            LANGUAGE plpgsql AS $$
            DECLARE
                idle_tenants text[];
                idle_keys text[];
                idle_locks bigint[];
                held_locks bigint[];
                swept integer := 0;
            BEGIN
                SELECT array_agg(c.tenant), array_agg(c.key), array_agg(bifrost_allocation.turn_lock_id(c.pool, c.tenant, c.key))
                INTO idle_tenants, idle_keys, idle_locks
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
                      AND NOT (
                          t.key = '' AND EXISTS (
                              SELECT 1 FROM bifrost_allocation.pool_tenant_active AS pta
                              WHERE pta.pool = t.pool AND pta.tenant = t.tenant AND pta.active_count > 0))
                      AND NOT EXISTS (
                          SELECT 1 FROM bifrost_allocation.open_work AS ow
                          WHERE ow.pool = t.pool AND ow.tenant = t.tenant
                            AND ((t.key <> '' AND ow.fairness_key = t.key) OR (t.key = '' AND ow.fairness_key IS NULL)))
                    LIMIT greatest(1, p_limit)
                    FOR UPDATE OF t SKIP LOCKED
                ) AS c;

                IF idle_locks IS NULL OR cardinality(idle_locks) = 0 THEN
                    RETURN 0;
                END IF;

                held_locks := bifrost_allocation.claim_turn_locks(idle_locks, 'sweep');
                IF cardinality(held_locks) = 0 THEN
                    RETURN 0;
                END IF;

                DELETE FROM bifrost_allocation.workflow_key_turn AS t
                USING unnest(idle_tenants, idle_keys, idle_locks) AS c(tenant, key, lock_id)
                WHERE t.pool = p_pool AND t.tenant = c.tenant AND t.key = c.key
                  AND c.lock_id = ANY(held_locks)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                      WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key
                        AND p.dispatch_stripe >= 0)
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.pool_shard_key AS psk
                      WHERE psk.pool = t.pool AND psk.tenant = t.tenant AND psk.key = t.key
                        AND psk.active_count > 0)
                  AND NOT (
                      t.key = '' AND EXISTS (
                          SELECT 1 FROM bifrost_allocation.pool_tenant_active AS pta
                          WHERE pta.pool = t.pool AND pta.tenant = t.tenant AND pta.active_count > 0))
                  AND NOT EXISTS (
                      SELECT 1 FROM bifrost_allocation.open_work AS ow
                      WHERE ow.pool = t.pool AND ow.tenant = t.tenant
                        AND ((t.key <> '' AND ow.fairness_key = t.key) OR (t.key = '' AND ow.fairness_key IS NULL)));
                GET DIAGNOSTICS swept = ROW_COUNT;

                RETURN swept;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.locked_open_work_count(p_pool text, p_limit integer)
            RETURNS integer
            LANGUAGE plpgsql VOLATILE AS $$
            DECLARE
                open_count integer;
            BEGIN
                SELECT p.active_count INTO open_count FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool FOR NO KEY UPDATE OF p;
                SELECT coalesce(open_count, 0) + count(*)::integer INTO open_count
                FROM (SELECT 1 FROM bifrost_allocation.open_work AS ow WHERE ow.pool = p_pool LIMIT greatest(0, p_limit)) AS r;
                RETURN open_count;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.locked_open_tenant_count(p_pool text, p_tenant text, p_limit integer)
            RETURNS integer
            LANGUAGE plpgsql VOLATILE AS $$
            DECLARE
                open_count integer;
            BEGIN
                PERFORM 1 FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool FOR NO KEY UPDATE OF p;
                SELECT coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta
                                 WHERE pta.pool = p_pool AND pta.tenant = p_tenant), 0)
                       + count(*)::integer INTO open_count
                FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool AND ow.tenant = p_tenant
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= clock_timestamp())
                    LIMIT greatest(0, p_limit)) AS r;
                RETURN open_count;
            END
            $$;

            DO $$
            DECLARE
                definition text;
                rewritten text;
            BEGIN
                definition := pg_get_functiondef('bifrost_allocation.ensure_pool_shards'::regproc);
                rewritten := replace(
                    definition,
                    'UNION ALL SELECT sw.tenant, sw.invocation_id FROM bifrost_allocation.shard_held_work AS sw WHERE sw.pool = p_pool',
                    'UNION ALL SELECT sw.tenant, sw.invocation_id FROM bifrost_allocation.shard_held_work AS sw WHERE sw.pool = p_pool '
                    || 'UNION ALL SELECT i.tenant, i.invocation_id FROM bifrost_allocation.intent AS i '
                    || 'WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL '
                    || 'AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'ensure_pool_shards does not have the expected open_work join.';
                END IF;

                -- pool.active_count also counts leases that have no intent row (a workflow kernel keeps a lease on its own
                -- run row and adds it to this counter). The shard counts are built from intent rows only, so a pool
                -- with such leases in flight cannot become sharded: its shards would not count them.
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    '\n(\s*)max_shards := least\(',
                    E'\n\\1IF rotation.active_count > 0 AND rotation.active_count > (\n'
                    || E'\\1    SELECT count(*) FROM bifrost_allocation.intent AS i\n'
                    || E'\\1    WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL\n'
                    || E'\\1      AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL) THEN\n'
                    || E'\\1    RAISE EXCEPTION ''The pool has active leases without allocator work; it cannot become sharded until they finish.'';\n'
                    || E'\\1END IF;\n\n'
                    || E'\\1max_shards := least(');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'ensure_pool_shards does not have the expected shard sizing.';
                END IF;
                EXECUTE rewritten;

                definition := pg_get_functiondef('bifrost_allocation.grant_workflow_batch'::regproc);
                rewritten := regexp_replace(
                    definition,
                    'SELECT 1 FROM bifrost_allocation\.open_work AS i WHERE i\.pool = p_pool\s+UNION ALL\s+SELECT 1 FROM bifrost_allocation\.pool_shard AS ps',
                    'SELECT 1 FROM bifrost_allocation.open_work AS i WHERE i.pool = p_pool UNION ALL SELECT 1 FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool AND p.active_count > 0 UNION ALL SELECT 1 FROM bifrost_allocation.pool_shard AS ps');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected precheck open-work scan.';
                END IF;
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    'UNION ALL\s+SELECT NULL::text, NULL::text, false, true\s+FROM bifrost_allocation\.pool_shard AS ps',
                    'UNION ALL SELECT pta.tenant, ''''::text, true, false FROM bifrost_allocation.pool_tenant_active AS pta CROSS JOIN LATERAL generate_series(1, pta.active_count) WHERE pta.pool = p_pool AND pta.active_count > 0 UNION ALL SELECT NULL::text, NULL::text, false, true FROM bifrost_allocation.pool AS p CROSS JOIN LATERAL generate_series(1, p.active_count) WHERE p.pool = p_pool AND p.active_count > 0 UNION ALL SELECT NULL::text, NULL::text, false, true FROM bifrost_allocation.pool_shard AS ps',
                    'g');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected busy_tenants open_scan.';
                END IF;
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    '\),\s*locked AS MATERIALIZED \(\s*SELECT f\.tenant, f\.lane_key, f\.invocation_id, f\.position, f\.ord\s+FROM front AS f\s+CROSS JOIN valid_check AS vc\s+JOIN bifrost_allocation\.generation AS g\s+ON g\.tenant = f\.tenant AND g\.scope = f\.scope AND g\.generation = f\.generation\s+JOIN bifrost_allocation\.intent AS i\s+ON i\.tenant = f\.tenant AND i\.invocation_id = f\.invocation_id\s+JOIN bifrost_allocation\.workflow_pending AS p\s+ON p\.tenant = i\.tenant AND p\.invocation_id = i\.invocation_id\s+WHERE vc\.all_ok AND p\.pool = p_pool\s+ORDER BY f\.ord\s+FOR SHARE OF g SKIP LOCKED\s+FOR UPDATE OF i, p SKIP LOCKED\s*\),\s*cutoff AS \(',
                    '), distinct_gen AS MATERIALIZED (SELECT DISTINCT f.tenant, f.scope, f.generation FROM front AS f CROSS JOIN valid_check AS vc WHERE vc.all_ok), locked_gen AS MATERIALIZED (SELECT g.tenant, g.scope, g.generation FROM distinct_gen AS dg JOIN bifrost_allocation.generation AS g ON g.tenant = dg.tenant AND g.scope = dg.scope AND g.generation = dg.generation ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C" FOR SHARE OF g SKIP LOCKED), locked AS MATERIALIZED (SELECT f.tenant, f.lane_key, f.invocation_id, f.position, f.ord FROM front AS f JOIN locked_gen AS lg ON lg.tenant = f.tenant AND lg.scope = f.scope AND lg.generation = f.generation ORDER BY f.ord), cutoff AS (',
                    'g');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected front locked CTE.';
                END IF;
                definition := rewritten;
                rewritten := regexp_replace(
                    definition,
                    'LEFT JOIN \(\s*SELECT x\.ord\s+FROM unnest\(tenants, visits, scopes, generations\) WITH ORDINALITY AS x\(tn, vid, sc, gn, ord\)\s+JOIN bifrost_allocation\.generation AS g\s+ON g\.tenant = x\.tn AND g\.scope = x\.sc AND g\.generation = x\.gn\s+JOIN bifrost_allocation\.intent AS i\s+ON i\.tenant = g\.tenant AND i\.invocation_id = x\.vid\s+JOIN bifrost_allocation\.workflow_pending AS p\s+ON p\.tenant = i\.tenant AND p\.invocation_id = i\.invocation_id\s+WHERE p\.pool = p_pool\s+ORDER BY x\.ord\s+FOR SHARE OF g SKIP LOCKED\s+FOR UPDATE OF i, p SKIP LOCKED\s*\) AS l ON l\.ord = s\.ord;',
                    'LEFT JOIN (WITH dg AS MATERIALIZED (SELECT DISTINCT x.tn, x.sc, x.gn FROM unnest(tenants, visits, scopes, generations) AS x(tn, vid, sc, gn)), lg AS MATERIALIZED (SELECT g.tenant, g.scope, g.generation FROM dg JOIN bifrost_allocation.generation AS g ON g.tenant = dg.tn AND g.scope = dg.sc AND g.generation = dg.gn ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C" FOR SHARE OF g SKIP LOCKED) SELECT x.ord FROM unnest(tenants, visits, scopes, generations) WITH ORDINALITY AS x(tn, vid, sc, gn, ord) JOIN lg ON lg.tenant = x.tn AND lg.scope = x.sc AND lg.generation = x.gn) AS l ON l.ord = s.ord;');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected unnest locked subquery.';
                END IF;
                EXECUTE rewritten;

                definition := pg_get_functiondef('bifrost_allocation.grant_relaxed_shard_core'::regproc);
                rewritten := regexp_replace(
                    definition,
                    'SELECT \(SELECT count\(\*\)::integer FROM bifrost_allocation\.open_work AS i WHERE i\.pool = p_pool\)\s*\+\s*coalesce\(\(SELECT sum\(ps\.active_count\)::integer FROM bifrost_allocation\.pool_shard AS ps WHERE ps\.pool = p_pool\), 0\)\s+INTO pool_open;',
                    'SELECT (SELECT count(*)::integer FROM bifrost_allocation.open_work AS i WHERE i.pool = p_pool) + coalesce((SELECT p.active_count FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool), 0) + coalesce((SELECT sum(ps.active_count)::integer FROM bifrost_allocation.pool_shard AS ps WHERE ps.pool = p_pool), 0) INTO pool_open;');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_relaxed_shard_core does not have the expected pool_open scan.';
                END IF;
                IF strpos(rewritten, 'locked_pair.intent_tid') = 0 THEN
                    RAISE EXCEPTION 'Missing ordered shard claim from migration 36.';
                END IF;
                EXECUTE rewritten;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.complete_lease_batch_fast(
                p_ords int[],
                p_tenants text[],
                p_scopes text[],
                p_expected_gens bigint[],
                p_invocations uuid[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_outcome_kinds int[],
                p_result_refs text[],
                p_reasons text[])
            RETURNS TABLE (
                ord int,
                active_gen bigint,
                visit_gen bigint,
                actual_work_id uuid,
                revision bigint,
                recorded_at timestamptz)
            LANGUAGE sql
            SET enable_seqscan = off
            SET jit = off
            AS $$
                WITH input AS (
                    SELECT u.ord, u.tenant, u.scope, u.expected_gen, u.invocation_id, u.work_id, u.lease_id, u.outcome_kind, u.result_ref, u.reason
                    FROM unnest(p_ords, p_tenants, p_scopes, p_expected_gens, p_invocations, p_work_ids, p_lease_ids, p_outcome_kinds, p_result_refs, p_reasons)
                        AS u(ord, tenant, scope, expected_gen, invocation_id, work_id, lease_id, outcome_kind, result_ref, reason)
                ),
                locked_gen AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation AS active_gen
                    FROM bifrost_allocation.generation AS g
                    JOIN (SELECT DISTINCT inp.tenant, inp.scope FROM input AS inp) AS d
                      ON g.tenant = d.tenant AND g.scope = d.scope
                    ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                    FOR SHARE OF g
                ),
                timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                current_intent AS MATERIALIZED (
                    SELECT inp.ord, inp.tenant, inp.scope, inp.expected_gen, inp.invocation_id, inp.work_id, inp.lease_id,
                           inp.outcome_kind, inp.result_ref, inp.reason,
                           lg.active_gen,
                           i.generation AS visit_gen,
                           i.work_id AS actual_work_id,
                           i.outcome_kind AS existing_kind,
                           i.lease_id AS active_lease_id,
                           i.lease_expires_at,
                           i.fast_claim AS was_fast_claim,
                           i.fast_lease_id
                    FROM input AS inp
                    LEFT JOIN locked_gen AS lg ON lg.tenant = inp.tenant AND lg.scope = inp.scope
                    LEFT JOIN bifrost_allocation.intent AS i ON i.tenant = inp.tenant AND i.invocation_id = inp.invocation_id
                ),
                eligible AS MATERIALIZED (
                    SELECT ci.*, t.now
                    FROM current_intent AS ci
                    CROSS JOIN timing AS t
                    WHERE ci.active_gen = ci.expected_gen
                      AND ci.visit_gen = ci.expected_gen
                      AND ci.actual_work_id = ci.work_id
                      AND ci.existing_kind IS NULL
                      AND ci.active_lease_id = ci.lease_id
                      AND ci.lease_expires_at > t.now
                ),
                revised AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = e.outcome_kind::smallint,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND e.was_fast_claim AND e.fast_lease_id IS NOT NULL THEN e.now ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND e.was_fast_claim AND e.fast_lease_id IS NOT NULL THEN NULLIF(e.result_ref, '') ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND e.was_fast_claim AND e.fast_lease_id IS NOT NULL THEN NULLIF(e.reason, '') ELSE i.outcome_reason END
                    FROM eligible AS e
                    WHERE i.tenant = e.tenant AND i.work_id = e.work_id
                      AND i.outcome_kind IS NULL AND i.lease_id = e.lease_id AND i.lease_expires_at > e.now
                    RETURNING e.ord, i.tenant, i.work_id, i.revision, e.outcome_kind, e.result_ref, e.reason, e.lease_id, e.now, e.was_fast_claim, e.fast_lease_id
                ),
                written AS (
                    INSERT INTO bifrost_allocation.outcome (
                        tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT r.tenant, r.work_id, r.revision, r.outcome_kind::smallint,
                           NULLIF(r.result_ref, ''), NULLIF(r.reason, ''), r.lease_id, r.now
                    FROM revised AS r
                    WHERE NOT (r.was_fast_claim AND r.fast_lease_id IS NOT NULL AND r.revision = 1)
                    RETURNING tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at
                ),
                finished AS (
                    INSERT INTO bifrost_allocation.attempt_event (
                        tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
                    SELECT w.tenant, w.work_id, a.sequence + 1, a.attempt, 3, w.recorded_at, w.revision
                    FROM written AS w
                    JOIN revised AS r ON r.tenant = w.tenant AND r.work_id = w.work_id
                    CROSS JOIN LATERAL (
                        SELECT ae.sequence, ae.attempt, ae.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS ae
                        WHERE ae.tenant = w.tenant AND ae.work_id = w.work_id
                        ORDER BY ae.sequence DESC LIMIT 1
                    ) AS a
                    WHERE NOT r.was_fast_claim
                      AND a.lease_fingerprint = sha256(uuid_send(w.lease_id))
                )
                SELECT ci.ord,
                       ci.active_gen,
                       ci.visit_gen,
                       ci.actual_work_id,
                       r.revision,
                       r.now
                FROM current_intent AS ci
                LEFT JOIN revised AS r ON r.ord = ci.ord
                ORDER BY ci.ord;
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.try_record_and_lease_direct_batch_fast(
                p_pool text,
                p_ords int[],
                p_tenants text[],
                p_invocations uuid[],
                p_scopes text[],
                p_generations bigint[],
                p_op_keys text[],
                p_fingerprints bytea[],
                p_payloads text[],
                p_wf_cap int,
                p_wf_tenant_cap int,
                p_pool_cap int,
                p_tenant_cap int,
                p_is_fifo boolean,
                p_deadlines timestamptz[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_lease_dur interval,
                p_virtual_policy text,
                p_retention interval)
            RETURNS TABLE (
                ord int,
                admitted_at timestamptz)
            LANGUAGE sql
            SET enable_seqscan = off
            SET jit = off
            AS $$
                WITH pool_state AS MATERIALIZED (
                    SELECT p.pool,
                           bifrost_allocation.locked_open_work_count(p.pool, p_pool_cap) AS open_pool
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = p_pool
                      AND p.workflow_capacity = p_wf_cap
                      AND p.workflow_tenant_capacity = p_wf_tenant_cap
                      AND COALESCE(p.virtual_policy, '') = p_virtual_policy
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                      AND (NOT p_is_fifo OR NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool))
                    FOR NO KEY UPDATE OF p
                ),
                timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                candidates AS (
                    SELECT u.ord, u.tenant, u.invocation_id, u.scope, u.generation, u.op_key, u.fingerprint, u.payload,
                           u.deadline, u.work_id, u.lease_id,
                           row_number() OVER (ORDER BY u.ord) AS pool_rank,
                           row_number() OVER (PARTITION BY u.tenant ORDER BY u.ord) AS tenant_rank
                    FROM unnest(p_ords, p_tenants, p_invocations, p_scopes, p_generations, p_op_keys, p_fingerprints, p_payloads,
                                p_deadlines, p_work_ids, p_lease_ids)
                        AS u(ord, tenant, invocation_id, scope, generation, op_key, fingerprint, payload, deadline, work_id, lease_id)
                ),
                tenant_open AS MATERIALIZED (
                    SELECT dt.tenant,
                           CASE WHEN p_tenant_cap >= p_pool_cap THEN 0 ELSE
                               bifrost_allocation.locked_open_tenant_count(p_pool, dt.tenant, p_tenant_cap)
                           END AS open_cnt
                    FROM (SELECT DISTINCT tenant FROM candidates) AS dt
                ),
                gen_check AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM bifrost_allocation.generation AS g
                    JOIN (SELECT DISTINCT c.tenant, c.scope FROM candidates AS c) AS dg
                      ON g.tenant = dg.tenant AND g.scope = dg.scope
                    ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                    FOR SHARE OF g
                ),
                inserted AS (
                    INSERT INTO bifrost_allocation.intent (
                        tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                        deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id,
                        receipt_replay_until)
                    SELECT c.tenant, c.invocation_id, c.scope, c.generation, p_pool, c.op_key, c.fingerprint, c.payload,
                           c.deadline, c.work_id, t.now, c.lease_id, t.now + p_lease_dur, TRUE, TRUE, c.lease_id,
                           CASE WHEN p_retention > interval '0' THEN t.now + p_retention END
                    FROM candidates AS c
                    CROSS JOIN pool_state AS ps
                    CROSS JOIN timing AS t
                    JOIN tenant_open AS tob ON tob.tenant = c.tenant
                    JOIN gen_check AS gc ON gc.tenant = c.tenant AND gc.scope = c.scope AND gc.generation = c.generation
                    WHERE t.now < c.deadline
                      AND ps.open_pool + c.pool_rank <= p_pool_cap
                      AND tob.open_cnt + c.tenant_rank <= p_tenant_cap
                    ON CONFLICT DO NOTHING
                    RETURNING tenant, invocation_id, work_id, admitted_at AS adm
                )
                SELECT c.ord, ins.adm
                FROM candidates AS c
                JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id AND ins.work_id = c.work_id
                ORDER BY c.ord;
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.handoff_freed_slots_batch_fast(
                p_pool text,
                p_ords int[],
                p_tenants text[],
                p_invocations uuid[],
                p_scopes text[],
                p_generations bigint[],
                p_op_keys text[],
                p_fingerprints bytea[],
                p_payloads text[],
                p_wf_cap int,
                p_wf_tenant_cap int,
                p_deadlines timestamptz[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_lease_dur interval,
                p_virtual_policy text,
                p_retention interval)
            RETURNS TABLE (
                ord int,
                admitted_at timestamptz)
            LANGUAGE sql
            SET enable_seqscan = off
            SET jit = off
            AS $$
                WITH pool_state AS MATERIALIZED (
                    SELECT p.pool
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = p_pool
                      AND p.workflow_capacity = p_wf_cap
                      AND p.workflow_tenant_capacity = p_wf_tenant_cap
                      AND COALESCE(p.virtual_policy, '') = p_virtual_policy
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                    FOR KEY SHARE OF p
                ),
                timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                candidates AS (
                    SELECT u.ord, u.tenant, u.invocation_id, u.scope, u.generation, u.op_key, u.fingerprint, u.payload,
                           u.deadline, u.work_id, u.lease_id
                    FROM unnest(p_ords, p_tenants, p_invocations, p_scopes, p_generations, p_op_keys, p_fingerprints, p_payloads,
                                p_deadlines, p_work_ids, p_lease_ids)
                        AS u(ord, tenant, invocation_id, scope, generation, op_key, fingerprint, payload, deadline, work_id, lease_id)
                ),
                gen_check AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM bifrost_allocation.generation AS g
                    JOIN (SELECT DISTINCT c.tenant, c.scope FROM candidates AS c) AS dg
                      ON g.tenant = dg.tenant AND g.scope = dg.scope
                    ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                    FOR SHARE OF g
                ),
                inserted AS (
                    INSERT INTO bifrost_allocation.intent (
                        tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                        deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id,
                        receipt_replay_until)
                    SELECT c.tenant, c.invocation_id, c.scope, c.generation, p_pool, c.op_key, c.fingerprint, c.payload,
                           c.deadline, c.work_id, t.now, c.lease_id, t.now + p_lease_dur, TRUE, TRUE, c.lease_id,
                           CASE WHEN p_retention > interval '0' THEN t.now + p_retention END
                    FROM candidates AS c
                    CROSS JOIN pool_state AS ps
                    CROSS JOIN timing AS t
                    JOIN gen_check AS gc ON gc.tenant = c.tenant AND gc.scope = c.scope AND gc.generation = c.generation
                    WHERE t.now < c.deadline
                    ON CONFLICT DO NOTHING
                    RETURNING tenant, invocation_id, work_id, admitted_at AS adm
                )
                SELECT c.ord, ins.adm
                FROM candidates AS c
                JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id AND ins.work_id = c.work_id
                ORDER BY c.ord;
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 37,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
