// =============================================================================
// <copyright file="20261204000036_FastDispatchTransitions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Streams FIFO claims, bounds inline completion lookups and maintains live projections for fast batches.
/// </summary>
/// <remarks>
/// <para>
/// Walk the pool's pending rows in position order. Each lateral lookup checks eligibility and locks the intent
/// and generation before the outer scan locks the pending row. SKIP LOCKED continues the same walk past a blocked
/// head. The limit is the actual room, so neither a second window nor a backlog sort is needed.
/// </para>
/// <para>
/// A generic plan does not know the <c>LIMIT</c> value, so under the default <c>plan_cache_mode</c> its estimate grows
/// with the pending backlog. On a deep backlog the custom plan wins and PostgreSQL plans the whole statement again on
/// every call: a 20,000-job <c>Fifo</c> drain at a window of four spent 2.4 ms planning each four-job batch. The
/// <c>SET</c> clause of each function applies only while the function runs, so the setting never stays on a pooled
/// connection, and the caller sends one statement for each claim. An <c>ANALYZE</c> of a table that a plan reads still
/// replaces the cached plan.
/// </para>
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000036_FastDispatchTransitions")]
internal sealed class FastDispatchTransitions : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.lock_wake_fifo(
                p_pool text,
                p_wanted integer,
                p_pool_size integer,
                p_lease_duration interval)
            RETURNS TABLE (
                tenant text,
                invocation_id uuid,
                work_id uuid,
                admitted_at timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql
            SET plan_cache_mode = force_generic_plan
            SET enable_seqscan = off
            AS $fn$
            #variable_conflict use_column
            BEGIN
                RETURN QUERY
                /* grant_workflow_batch */
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                pool_lock AS MATERIALIZED (
                    SELECT p.pool,
                           greatest(0, least($2::integer, $3::integer -
                               bifrost_allocation.locked_open_work_count(p.pool, $3::integer))) AS room
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $1
                      AND coalesce(p.virtual_policy, '') = 'fifo:1'
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                    FOR NO KEY UPDATE OF p
                ),
                locked AS MATERIALIZED (
                    SELECT wp.tenant, wp.invocation_id, wp.position, eligible.payload, t.now AS admitted
                    FROM bifrost_allocation.workflow_pending AS wp
                    CROSS JOIN timing AS t
                    CROSS JOIN LATERAL (
                        SELECT i.payload
                        FROM bifrost_allocation.intent AS i
                        JOIN bifrost_allocation.generation AS g
                          ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = wp.dispatch_generation
                        WHERE i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                          AND i.admitted_at IS NULL
                          AND i.deadline > t.now
                          AND (i.first_grant_after IS NULL OR i.first_grant_after <= t.now)
                          AND i.external_recheck_at IS NULL
                        FOR SHARE OF g SKIP LOCKED
                        FOR UPDATE OF i SKIP LOCKED
                    ) AS eligible
                    WHERE wp.pool = $1
                      AND wp.dispatch_stripe = -2
                      AND wp.dispatch_deadline > t.now
                    ORDER BY wp.position
                    LIMIT coalesce((SELECT pl.room FROM pool_lock AS pl), 0)
                    FOR UPDATE OF wp SKIP LOCKED
                )
                SELECT numbered.tenant,
                       numbered.invocation_id,
                       bifrost_allocation.work_uuid_v7(numbered.admitted, numbered.ord) AS work_id,
                       numbered.admitted AS admitted_at,
                       gen_random_uuid() AS lease_id,
                       numbered.payload,
                       numbered.admitted + $4::interval AS lease_expires_at
                FROM (
                    SELECT l.tenant, l.invocation_id, l.payload, l.admitted,
                           row_number() OVER (ORDER BY l.position) AS ord
                    FROM locked AS l
                ) AS numbered
                ORDER BY numbered.ord;
            END
            $fn$;

            -- A plan cached during warm-up must not scan the growing intent history once per completion.
            CREATE OR REPLACE FUNCTION bifrost_allocation.finish_wake_fifo(
                p_tenants text[],
                p_invocations uuid[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_admitted timestamptz[],
                p_results text[],
                p_retention interval)
            RETURNS integer
            LANGUAGE plpgsql
            SET plan_cache_mode = force_generic_plan
            SET enable_seqscan = off
            SET enable_mergejoin = off
            SET enable_hashjoin = off
            AS $fn$
            DECLARE
                applied integer;
            BEGIN
                WITH timing AS (SELECT clock_timestamp() AS now),
                retired AS (
                    DELETE FROM bifrost_allocation.workflow_pending AS wp
                    USING unnest($1::text[], $2::uuid[]) AS u(tn, inv)
                    WHERE wp.tenant = u.tn AND wp.invocation_id = u.inv
                )
                UPDATE bifrost_allocation.intent AS i
                SET work_id = u.wid,
                    admitted_at = u.adm,
                    fast_claim = true,
                    fast_lease_id = u.lid,
                    external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = 1,
                    completed_at = timing.now,
                    result_reference = NULLIF(u.res, ''),
                    outcome_reason = NULL,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    receipt_replay_until = CASE WHEN $7::interval > interval '0' THEN u.adm + $7::interval END
                FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::uuid[], $5::timestamptz[], $6::text[])
                    AS u(tn, inv, wid, lid, adm, res), timing
                WHERE i.tenant = u.tn AND i.invocation_id = u.inv AND i.work_id IS NULL;
                GET DIAGNOSTICS applied = ROW_COUNT;
                RETURN applied;
            END
            $fn$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.handoff_fast_fifo(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[],
                p_pool text,
                p_max_grants integer,
                p_replace_accepted_only boolean,
                p_pool_size integer,
                p_retention interval,
                p_lease_duration interval)
            RETURNS TABLE (
                finished boolean,
                tenant text,
                invocation_id uuid,
                work_id uuid,
                revision bigint,
                timestamp_utc timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql
            SET plan_cache_mode = force_generic_plan
            SET enable_seqscan = off
            AS $fn$
            #variable_conflict use_column
            DECLARE
                batch_now timestamptz := clock_timestamp();
            BEGIN
                RETURN QUERY
                /* handoff_workflow_batch */
                WITH pool_lock AS MATERIALIZED (
                    SELECT p.pool
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $7
                      AND coalesce(p.virtual_policy, '') = 'fifo:1'
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                    FOR NO KEY UPDATE OF p
                ),
                comp_prior AS MATERIALIZED (
                    SELECT i.ctid AS intent_tid,
                           i.tenant,
                           i.work_id,
                           i.fast_claim,
                           i.fast_lease_id,
                           u.kd AS kind,
                           NULLIF(u.res, '') AS result_ref,
                           NULLIF(u.rsn, '') AS reason,
                           u.lid AS lease_id
                    FROM (
                        SELECT DISTINCT ON (a.tn, a.wid)
                            a.tn, a.wid, a.lid, a.kd, a.res, a.rsn
                        FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::smallint[], $5::text[], $6::text[])
                            WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                        WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                          AND a.kd IN (1, 2, 4)
                          AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
                        ORDER BY a.tn, a.wid, a.ord
                    ) AS u
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = u.tn AND i.work_id = u.wid
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE i.pool = $7
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = u.lid
                      AND i.lease_expires_at > batch_now
                    ORDER BY i.tenant, i.work_id
                    FOR NO KEY UPDATE OF i
                    FOR SHARE OF g
                ),
                grant_room AS (
                    SELECT CASE WHEN accepted = 0 THEN 0
                        ELSE greatest(0, least(
                            CASE WHEN $9::boolean THEN least($8::integer, accepted) ELSE $8::integer END,
                            $10::integer - greatest(0,
                                bifrost_allocation.locked_open_work_count($7, $10::integer + 128) - accepted)))
                    END AS room
                    FROM (SELECT count(*)::integer AS accepted FROM comp_prior) AS settled
                ),
                grant_locked AS MATERIALIZED (
                    SELECT wp.ctid AS pending_tid, eligible.intent_tid, wp.tenant, wp.invocation_id, wp.position
                    FROM bifrost_allocation.workflow_pending AS wp
                    CROSS JOIN LATERAL (
                        SELECT i.ctid AS intent_tid
                        FROM bifrost_allocation.intent AS i
                        JOIN bifrost_allocation.generation AS g
                          ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = wp.dispatch_generation
                        WHERE i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                          AND i.admitted_at IS NULL
                          AND i.deadline > batch_now
                          AND (i.first_grant_after IS NULL OR i.first_grant_after <= batch_now)
                          AND i.external_recheck_at IS NULL
                        FOR SHARE OF g SKIP LOCKED
                        FOR UPDATE OF i SKIP LOCKED
                    ) AS eligible
                    WHERE wp.pool = $7
                      AND wp.dispatch_stripe = -2
                      AND wp.dispatch_deadline > batch_now
                    ORDER BY wp.position
                    LIMIT coalesce((SELECT gr.room FROM grant_room AS gr CROSS JOIN pool_lock), 0)
                    FOR UPDATE OF wp SKIP LOCKED
                ),
                grant_numbered AS MATERIALIZED (
                    SELECT n.pending_tid,
                           n.intent_tid,
                           n.tenant,
                           n.invocation_id,
                           n.ord,
                           bifrost_allocation.work_uuid_v7(batch_now, n.ord) AS wid,
                           gen_random_uuid() AS lid
                    FROM (
                        SELECT gl.pending_tid,
                               gl.intent_tid,
                               gl.tenant,
                               gl.invocation_id,
                               row_number() OVER (ORDER BY gl.position)::integer AS ord
                        FROM grant_locked AS gl
                    ) AS n
                ),
                delta AS (
                    SELECT true AS op_complete,
                           cp.intent_tid,
                           NULL::tid AS pending_tid,
                           cp.tenant,
                           cp.work_id AS wid,
                           cp.lease_id AS lid,
                           cp.kind,
                           cp.result_ref,
                           cp.reason,
                           cp.fast_claim,
                           cp.fast_lease_id,
                           0 AS ord
                    FROM comp_prior AS cp
                    UNION ALL
                    SELECT false AS op_complete,
                           gn.intent_tid,
                           gn.pending_tid,
                           gn.tenant,
                           gn.wid,
                           gn.lid,
                           NULL::smallint AS kind,
                           NULL::text AS result_ref,
                           NULL::text AS reason,
                           true AS fast_claim,
                           gn.lid AS fast_lease_id,
                           gn.ord
                    FROM grant_numbered AS gn
                ),
                all_updated AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET work_id = CASE WHEN d.op_complete THEN i.work_id ELSE d.wid END,
                        admitted_at = CASE WHEN d.op_complete THEN i.admitted_at ELSE batch_now END,
                        ever_leased = CASE WHEN d.op_complete THEN i.ever_leased ELSE true END,
                        supervisor_waiting = CASE WHEN d.op_complete THEN i.supervisor_waiting ELSE false END,
                        fast_claim = CASE WHEN d.op_complete THEN i.fast_claim ELSE true END,
                        receipt_replay_until = CASE
                            WHEN d.op_complete THEN i.receipt_replay_until
                            WHEN $11::interval > interval '0' THEN batch_now + $11::interval
                        END,
                        external_recheck_at = NULL,
                        outcome_kind = CASE WHEN d.op_complete THEN d.kind ELSE i.outcome_kind END,
                        revision = CASE WHEN d.op_complete THEN i.revision + 1 ELSE i.revision END,
                        lease_id = CASE WHEN d.op_complete THEN NULL ELSE d.lid END,
                        fast_lease_id = CASE WHEN d.op_complete THEN i.fast_lease_id ELSE d.lid END,
                        lease_expires_at = CASE WHEN d.op_complete THEN NULL ELSE batch_now + $12::interval END,
                        completed_at = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN batch_now ELSE i.completed_at END,
                        result_reference = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.reason ELSE i.outcome_reason END
                    FROM delta AS d
                    WHERE i.ctid = d.intent_tid
                      AND ((d.op_complete AND i.outcome_kind IS NULL) OR (NOT d.op_complete AND i.work_id IS NULL))
                    RETURNING d.op_complete, d.pending_tid, i.tenant, i.invocation_id, i.work_id, i.revision,
                              d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                              d.fast_claim, i.fast_lease_id, d.ord
                ),
                written_outcomes AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, batch_now
                    FROM all_updated AS u
                    WHERE u.op_complete AND NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
                ),
                all_journal AS (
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
                ),
                retire_pending AS (
                    DELETE FROM bifrost_allocation.workflow_pending AS q
                    USING all_updated AS u
                    WHERE NOT u.op_complete AND q.ctid = u.pending_tid
                )
                SELECT true AS finished, u.tenant, NULL::uuid AS invocation_id, u.work_id, u.revision, batch_now AS timestamp_utc,
                       NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at
                FROM all_updated AS u
                WHERE u.op_complete
                UNION ALL
                SELECT false AS finished, g.tenant, g.invocation_id, g.work_id, 0::bigint AS revision, batch_now AS timestamp_utc,
                       g.lid AS lease_id, g.payload, g.lease_expires_at
                FROM (
                    SELECT u.tenant, u.invocation_id, u.work_id, u.lid, u.payload, u.lease_expires_at, u.ord
                    FROM all_updated AS u
                    WHERE NOT u.op_complete
                    ORDER BY u.ord
                ) AS g;
            END
            $fn$;
            """);

        migrationBuilder.Sql("""
            -- A plan cached on nearly empty tables can join every pending row to the intent history
            -- before consulting the small stripe front. Lock by both key columns for each fenced row.
            DO $patch$
            DECLARE
                target regproc;
                definition text;
                first_join text := 'JOIN bifrost_allocation\.intent AS i\s+?ON i\.tenant = sole_tenant AND i\.invocation_id = f\.invocation_id';
                last_lock text := 'FOR UPDATE OF i, p SKIP LOCKED';
                prior text;
                lookup text := $lookup$CROSS JOIN LATERAL (
                            SELECT i.ctid AS intent_tid, p.ctid AS pending_tid
                            FROM bifrost_allocation.intent AS i
                            JOIN bifrost_allocation.workflow_pending AS p
                              ON p.tenant = sole_tenant AND p.invocation_id = f.invocation_id
                            WHERE i.tenant = sole_tenant AND i.invocation_id = f.invocation_id
                              AND p.pool = p_pool AND i.deadline > batch_now
                              -- IS NULL alone lets a warm-up plan search (tenant, work_id) for every
                              -- pending intent. Keep this as a filter on the invocation-key lookup.
                              AND num_nonnulls(i.work_id) = 0
                              AND (p_max_window IS NULL OR (i.deadline - batch_now) <= p_max_window)
                              AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= batch_now) AND i.external_recheck_at IS NULL))
                            FOR UPDATE OF i, p SKIP LOCKED
                        ) AS locked_pair
                        ORDER BY f.ord$lookup$;
            BEGIN
                FOREACH target IN ARRAY ARRAY['bifrost_allocation.grant_relaxed_shard_core'::regproc,
                                              'bifrost_allocation.handoff_relaxed_shard_batch'::regproc]
                LOOP
                    definition := pg_get_functiondef(target);
                    prior := substring(definition FROM first_join || '.*?' || last_lock);
                    IF prior IS NULL OR length(prior) > 1000 OR prior NOT LIKE '%p.tenant = sole_tenant%' THEN
                        RAISE EXCEPTION 'Missing single-tenant lock in %', target;
                    END IF;
                    definition := replace(definition, prior, lookup);
                    definition := replace(definition,
                        'i.ctid AS intent_tid, p.ctid AS pending_tid, f.invocation_id',
                        'locked_pair.intent_tid, locked_pair.pending_tid, f.invocation_id');
                    -- The first grant used to search the tenant again during UPDATE. Reuse
                    -- the pair locked by this statement, just as the handoff already does.
                    IF target = 'bifrost_allocation.grant_relaxed_shard_core'::regproc THEN
                        definition := replace(definition,
                            'SELECT f.invocation_id, f.position, f.dispatch_rank, f.ord,',
                            'SELECT locked_pair.intent_tid, locked_pair.pending_tid, f.dispatch_rank, f.ord,');
                        definition := replace(definition,
                            'WHERE i.tenant = sole_tenant AND i.invocation_id = l.invocation_id AND i.work_id IS NULL',
                            'WHERE i.ctid = l.intent_tid AND num_nonnulls(i.work_id) = 0');
                        definition := replace(definition,
                            'RETURNING i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at, l.dispatch_rank, l.ord',
                            'RETURNING i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at, l.dispatch_rank, l.ord, l.pending_tid');
                        definition := regexp_replace(definition,
                            'WHERE q\.tenant = c\.tenant AND q\.invocation_id = c\.invocation_id',
                            'WHERE q.ctid = c.pending_tid');
                        IF definition NOT LIKE '%locked_pair.intent_tid%WHERE i.ctid = l.intent_tid%l.ord, l.pending_tid%WHERE q.ctid = c.pending_tid%' THEN
                            RAISE EXCEPTION 'Missing single-tenant update in %', target;
                        END IF;
                    END IF;
                    EXECUTE definition;
                END LOOP;
            END
            $patch$;

            DO $patch$
            DECLARE
                definition text := pg_get_functiondef('bifrost_allocation.log_admitted_work'::regproc);
                marker text := E'BEGIN\n';
                fast_path text := $body$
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

                    IF EXISTS (SELECT FROM new_rows WHERE dispatch_shard IS NULL AND outcome_kind IS NULL)
                       OR EXISTS (SELECT FROM old_rows WHERE dispatch_shard IS NULL AND work_id IS NOT NULL) THEN
                        INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                        SELECT pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at
                        FROM new_rows WHERE dispatch_shard IS NULL AND outcome_kind IS NULL
                        ON CONFLICT (pool, tenant, work_id) DO NOTHING;

                        DELETE FROM bifrost_allocation.open_work h USING old_rows o
                        WHERE o.dispatch_shard IS NULL AND h.pool = o.pool
                          AND h.tenant = o.tenant AND h.work_id = o.work_id;
                    END IF;
                    RETURN NULL;
                END IF;
            $body$;
            BEGIN
                IF strpos(definition, marker) = 0 THEN
                    RAISE EXCEPTION 'Missing log_admitted_work body';
                END IF;
                EXECUTE replace(definition, marker, marker || fast_path);
            END
            $patch$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 36,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
