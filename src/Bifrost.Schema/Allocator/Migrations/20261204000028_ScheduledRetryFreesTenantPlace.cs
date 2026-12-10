using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Gives back the tenant and key place of allocated work while its supervised retry is scheduled.
/// </summary>
/// <remarks>
/// <para>
/// The supervisor keeps the intent of a step that waits to retry allocated and writes the retry time to
/// <c>supervisor_retry_at</c>. Before this migration every grant path counted that intent toward the tenant's and the
/// key's running limits, so failing steps that waited to retry blocked their tenant's healthy work. The pool-wide limit
/// still counts the intent.
/// </para>
/// <para>
/// <c>grant_workflow_batch</c> now leaves an intent whose retry time is later than now out of its tenant and key
/// arrays. The function is long and otherwise unchanged, so the migration rewrites only its two activity reads and
/// refuses to run if they are not where it expects. The pool total keeps every allocated intent.
/// </para>
/// <para>
/// Relaxed-priority pools keep tenant and key activity in <c>pool_shard_key.active_count</c>. A counter cannot see time
/// pass, so it counts an intent only while <c>supervisor_retry_at</c> is null. <c>log_admitted_work</c> moves the counter
/// when the mark is set or cleared, and leaves it alone when a marked intent records its outcome.
/// <c>ensure_pool_shards</c> counts only unmarked intents when it rebuilds the shards, and the migration recounts every
/// existing counter once. The supervisor clears the mark when it sees that a retry is due.
/// </para>
/// <para>
/// Stop hosts before you apply it. A host built before this migration does not clear the mark of a due retry, and a
/// transaction that runs across the change can leave a counter one off.
/// </para>
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000028_ScheduledRetryFreesTenantPlace")]
internal sealed class ScheduledRetryFreesTenantPlace : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            DO $$
            DECLARE
                definition text := pg_get_functiondef('bifrost_allocation.grant_workflow_batch'::regproc);
                rewritten text;
                holds text := '(i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= clock_timestamp())';
                activity text := 'SELECT coalesce\(array_agg\(i\.tenant\), ''\{\}''\), coalesce\(array_agg\(coalesce\(i\.fairness_key, ''''\)\), ''\{\}''\)\s+INTO busy_tenants, busy_lanes\s+FROM bifrost_allocation\.intent AS i\s+WHERE i\.pool = p_pool AND i\.work_id IS NOT NULL AND i\.outcome_kind IS NULL;';
                filtered text := 'SELECT coalesce(array_agg(i.tenant) FILTER (WHERE ' || holds || '), ''{}''), '
                    || 'coalesce(array_agg(coalesce(i.fairness_key, '''')) FILTER (WHERE ' || holds || '), ''{}'')';
                tail text := E'\n    FROM bifrost_allocation.intent AS i\n    WHERE i.pool = p_pool AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL;';
            BEGIN
                rewritten := regexp_replace(definition,
                    activity || '\s+active_total := cardinality\(busy_tenants\);',
                    filtered || ', count(*)::integer' || E'\n    INTO busy_tenants, busy_lanes, active_total' || tail);
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected first activity read.';
                END IF;

                definition := rewritten;
                rewritten := regexp_replace(definition, activity, filtered || E'\n    INTO busy_tenants, busy_lanes' || tail);
                IF rewritten = definition OR rewritten ~ activity THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected second activity read.';
                END IF;

                EXECUTE rewritten;
            END
            $$;
            """);

        migrationBuilder.Sql("""
            DO $$
            DECLARE
                definition text := pg_get_functiondef('bifrost_allocation.ensure_pool_shards'::regproc);
                rewritten text;
            BEGIN
                rewritten := regexp_replace(definition,
                    'RETURNING i\.dispatch_shard::integer AS shard, i\.tenant, coalesce\(i\.fairness_key, ''''\) AS key',
                    'RETURNING i.dispatch_shard::integer AS shard, i.tenant, coalesce(i.fairness_key, '''') AS key, i.supervisor_retry_at IS NULL AS holds');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'ensure_pool_shards does not have the expected shard assignment.';
                END IF;

                definition := rewritten;
                rewritten := regexp_replace(definition,
                    'SELECT p_pool, a\.shard, a\.tenant, a\.key, count\(\*\)::integer, 0(\s+)FROM assigned AS a',
                    'SELECT p_pool, a.shard, a.tenant, a.key, (count(*) FILTER (WHERE a.holds))::integer, 0\1FROM assigned AS a');
                IF rewritten = definition THEN
                    RAISE EXCEPTION 'ensure_pool_shards does not have the expected key count.';
                END IF;

                EXECUTE rewritten;
            END
            $$;
            """);

        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.log_admitted_work() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE
                rec record;
            BEGIN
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
            """);

        migrationBuilder.Sql("""
            LOCK TABLE bifrost_allocation.pool_shard_key IN SHARE ROW EXCLUSIVE MODE;

            UPDATE bifrost_allocation.pool_shard_key AS psk
            SET active_count = c.cnt
            FROM (
                SELECT k.pool, k.shard, k.tenant, k.key, (
                    SELECT count(*)::integer
                    FROM bifrost_allocation.intent AS i
                    WHERE i.pool = k.pool AND i.dispatch_shard = k.shard AND i.tenant = k.tenant
                      AND coalesce(i.fairness_key, '') = k.key
                      AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL AND i.supervisor_retry_at IS NULL) AS cnt
                FROM bifrost_allocation.pool_shard_key AS k
            ) AS c
            WHERE psk.pool = c.pool AND psk.shard = c.shard AND psk.tenant = c.tenant AND psk.key = c.key
              AND psk.active_count <> c.cnt;
            """);

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 28, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
