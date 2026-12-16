// =============================================================================
// <copyright file="20261204000044_BatchedStandalonePermitFenceAndCompactWal.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Folds the external-effect permit fence against <c>bifrost_effects.review_case</c> into batched and inline
/// fast completions, relaxes virtual and materialized outcome check constraints so empty <c>{}</c> success
/// payloads store <c>NULL</c> on disk and hydrate <c>{}</c> on read, and compacts FIFO handoff pending retirement
/// and zero-retention replay timestamp updates.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000044_BatchedStandalonePermitFenceAndCompactWal")]
internal sealed class BatchedStandalonePermitFenceAndCompactWal : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_allocation.intent DROP CONSTRAINT intent_virtual_outcome_check;
            ALTER TABLE bifrost_allocation.intent ADD CONSTRAINT intent_virtual_outcome_check CHECK (
                ((completed_at IS NULL) AND (result_reference IS NULL) AND (outcome_reason IS NULL))
                OR ((completed_at IS NOT NULL) AND (revision >= 1) AND (fast_lease_id IS NOT NULL)
                    AND ((revision > 1) OR (result_reference IS NULL) OR (outcome_kind = 1)))
            );

            ALTER TABLE bifrost_allocation.outcome DROP CONSTRAINT outcome_check;
            ALTER TABLE bifrost_allocation.outcome ADD CONSTRAINT outcome_check CHECK (
                (result_reference IS NULL) OR (outcome_kind = 1)
            );

            CREATE OR REPLACE FUNCTION bifrost_allocation.find_unconfirmed_effect_permits(
                p_tenants text[],
                p_invocation_ids uuid[],
                p_work_ids uuid[])
            RETURNS TABLE (
                tenant text,
                work_id uuid)
            LANGUAGE plpgsql
            VOLATILE
            SET plan_cache_mode = force_generic_plan
            SET enable_seqscan = off
            SET jit = off
            AS $fn$
            BEGIN
                IF pg_catalog.to_regclass('bifrost_effects.review_case') IS NULL
                   OR coalesce(cardinality($3), 0) = 0 THEN
                    RETURN;
                END IF;

                RETURN QUERY
                SELECT u.tn, u.wid
                FROM unnest($1::text[], $2::uuid[], $3::uuid[]) AS u(tn, inv, wid)
                WHERE EXISTS (
                    SELECT 1
                    FROM bifrost_effects.review_case AS rc
                    WHERE rc.tenant = u.tn
                      AND rc.invocation_id = u.inv
                      AND rc.work_id = u.wid
                      AND rc.kind = 1
                      AND (rc.observation IS NULL OR rc.observation = 1));
            END
            $fn$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.read_work_outcomes(
                p_tenant text,
                p_work uuid)
            RETURNS SETOF bifrost_allocation.outcome
            LANGUAGE sql STABLE PARALLEL SAFE AS $$
                SELECT i.tenant,
                       i.work_id,
                       1::bigint AS revision,
                       i.outcome_kind,
                       CASE WHEN i.outcome_kind = 1 THEN coalesce(i.result_reference, '{}') ELSE i.result_reference END AS result_reference,
                       i.outcome_reason AS reason,
                       i.fast_lease_id AS lease_id,
                       NULL::uuid AS decision_id,
                       NULL::bigint AS expected_revision,
                       NULL::text AS actor,
                       NULL::text AS decision_reason,
                       i.completed_at AS recorded_at
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant
                  AND i.work_id = p_work
                  AND i.revision = 1
                  AND i.completed_at IS NOT NULL
                  AND i.fast_lease_id IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.outcome AS o0
                      WHERE o0.tenant = p_tenant AND o0.work_id = p_work AND o0.revision = 1)
                UNION ALL
                SELECT o.tenant,
                       o.work_id,
                       o.revision,
                       o.outcome_kind,
                       CASE WHEN o.outcome_kind = 1 THEN coalesce(o.result_reference, '{}') ELSE o.result_reference END AS result_reference,
                       o.reason,
                       o.lease_id,
                       o.decision_id,
                       o.expected_revision,
                       o.actor,
                       o.decision_reason,
                       o.recorded_at
                FROM bifrost_allocation.outcome AS o
                WHERE o.tenant = p_tenant AND o.work_id = p_work
                ORDER BY 3
            $$;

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
            SET jit = off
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
            SET jit = off
            AS $fn$
            DECLARE
                applied integer;
            BEGIN
                WITH timing AS (SELECT clock_timestamp() AS now),
                unconfirmed AS MATERIALIZED (
                    SELECT fp.tenant, fp.work_id
                    FROM bifrost_allocation.find_unconfirmed_effect_permits($1::text[], $2::uuid[], $3::uuid[]) AS fp
                ),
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
                    outcome_kind = CASE WHEN EXISTS (SELECT 1 FROM unconfirmed AS uc WHERE uc.tenant = u.tn AND uc.work_id = u.wid) THEN 4::smallint ELSE 1::smallint END,
                    revision = 1,
                    completed_at = timing.now,
                    result_reference = CASE WHEN EXISTS (SELECT 1 FROM unconfirmed AS uc WHERE uc.tenant = u.tn AND uc.work_id = u.wid) THEN NULL::text ELSE NULLIF(NULLIF(u.res, ''), '{}') END,
                    outcome_reason = CASE WHEN EXISTS (SELECT 1 FROM unconfirmed AS uc WHERE uc.tenant = u.tn AND uc.work_id = u.wid) THEN 'UnconfirmedExternalEffectPermit'::text ELSE NULL::text END,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    receipt_replay_until = CASE WHEN $7::interval > interval '0' THEN u.adm + $7::interval ELSE i.receipt_replay_until END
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
            SET jit = off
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
                comp_locked AS MATERIALIZED (
                    SELECT i.ctid AS intent_tid,
                           i.tenant,
                           i.invocation_id,
                           i.work_id,
                           i.fast_claim,
                           i.fast_lease_id,
                           u.kd AS kind,
                           u.res AS raw_res,
                           u.rsn AS raw_rsn,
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
                    FOR UPDATE OF i
                    FOR SHARE OF g
                ),
                comp_unconfirmed AS MATERIALIZED (
                    SELECT fp.tenant, fp.work_id
                    FROM (
                        SELECT coalesce(array_agg(c.tenant), '{}'::text[]) AS tns,
                               coalesce(array_agg(c.invocation_id), '{}'::uuid[]) AS invs,
                               coalesce(array_agg(c.work_id), '{}'::uuid[]) AS wids
                        FROM comp_locked AS c
                        WHERE c.kind = 1
                    ) AS batch
                    CROSS JOIN LATERAL bifrost_allocation.find_unconfirmed_effect_permits(batch.tns, batch.invs, batch.wids) AS fp
                ),
                comp_prior AS MATERIALIZED (
                    SELECT c.intent_tid,
                           c.tenant,
                           c.invocation_id,
                           c.work_id,
                           c.fast_claim,
                           c.fast_lease_id,
                           CASE WHEN uc.work_id IS NOT NULL THEN 4::smallint ELSE c.kind END AS kind,
                           CASE WHEN uc.work_id IS NOT NULL THEN NULL::text ELSE NULLIF(NULLIF(c.raw_res, ''), '{}') END AS result_ref,
                           CASE WHEN uc.work_id IS NOT NULL THEN 'UnconfirmedExternalEffectPermit'::text ELSE NULLIF(c.raw_rsn, '') END AS reason,
                           c.lease_id
                    FROM comp_locked AS c
                    LEFT JOIN comp_unconfirmed AS uc
                      ON uc.tenant = c.tenant AND uc.work_id = c.work_id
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
                ),
                retire_pending AS MATERIALIZED (
                    DELETE FROM bifrost_allocation.workflow_pending AS q
                    USING grant_locked AS gl
                    WHERE q.ctid = gl.pending_tid
                      AND q.pool = $7
                    RETURNING gl.intent_tid, gl.tenant, gl.invocation_id, gl.position
                ),
                grant_numbered AS MATERIALIZED (
                    SELECT n.intent_tid,
                           n.tenant,
                           n.invocation_id,
                           n.ord,
                           bifrost_allocation.work_uuid_v7(batch_now, n.ord) AS wid,
                           gen_random_uuid() AS lid
                    FROM (
                        SELECT rp.intent_tid,
                               rp.tenant,
                               rp.invocation_id,
                               row_number() OVER (ORDER BY rp.position)::integer AS ord
                        FROM retire_pending AS rp
                    ) AS n
                ),
                delta AS (
                    SELECT true AS op_complete,
                           cp.intent_tid,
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
                            WHEN NOT d.op_complete AND $11::interval > interval '0' THEN batch_now + $11::interval
                            ELSE i.receipt_replay_until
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
                    RETURNING d.op_complete, i.tenant, i.invocation_id, i.work_id, i.revision,
                              d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                              d.fast_claim, i.fast_lease_id, d.ord
                ),
                missed_comp AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = cp.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND cp.fast_claim AND i.fast_lease_id IS NOT NULL THEN batch_now ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND cp.fast_claim AND i.fast_lease_id IS NOT NULL THEN cp.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND cp.fast_claim AND i.fast_lease_id IS NOT NULL THEN cp.reason ELSE i.outcome_reason END
                    FROM comp_prior AS cp
                    WHERE (SELECT count(*) FROM comp_prior) > (SELECT count(*) FILTER (WHERE op_complete) FROM all_updated)
                      AND NOT EXISTS (
                          SELECT 1 FROM all_updated AS au
                          WHERE au.op_complete AND au.tenant = cp.tenant AND au.invocation_id = cp.invocation_id)
                      AND i.tenant = cp.tenant
                      AND i.invocation_id = cp.invocation_id
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = cp.lease_id
                    RETURNING i.tenant, i.work_id, i.revision, cp.kind, cp.result_ref, cp.reason, cp.lease_id AS lid,
                              cp.fast_claim, i.fast_lease_id
                ),
                completed_rows AS (
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, u.fast_claim, u.fast_lease_id
                    FROM all_updated AS u
                    WHERE u.op_complete
                    UNION ALL
                    SELECT m.tenant, m.work_id, m.revision, m.kind, m.result_ref, m.reason, m.lid, m.fast_claim, m.fast_lease_id
                    FROM missed_comp AS m
                ),
                written_outcomes AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT c.tenant, c.work_id, c.revision, c.kind, c.result_ref, c.reason, c.lid, batch_now
                    FROM completed_rows AS c
                    WHERE NOT (c.fast_claim AND c.fast_lease_id IS NOT NULL AND c.revision = 1)
                ),
                all_journal AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
                    SELECT c.tenant, c.work_id, 2, 1, 3, batch_now, NULL::bytea, c.revision
                    FROM completed_rows AS c
                    WHERE c.fast_claim AND c.fast_lease_id IS NULL
                    UNION ALL
                    SELECT c.tenant, c.work_id, e.sequence + 1, e.attempt, 3, batch_now, NULL::bytea, c.revision
                    FROM completed_rows AS c
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS a
                        WHERE a.tenant = c.tenant AND a.work_id = c.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE NOT c.fast_claim AND e.lease_fingerprint = sha256(uuid_send(c.lid))
                )
                SELECT true AS finished, c.tenant, NULL::uuid AS invocation_id, c.work_id, c.revision, batch_now AS timestamp_utc,
                       NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at
                FROM completed_rows AS c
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

            CREATE OR REPLACE FUNCTION bifrost_allocation.complete_workflow_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[])
            RETURNS TABLE(tenant text, work_id uuid, revision bigint, recorded_at timestamp with time zone)
            LANGUAGE sql AS $function$
                WITH inputs AS MATERIALIZED (
                    SELECT DISTINCT ON (a.tn, a.wid)
                        a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,
                        i.invocation_id, i.scope, i.generation,
                        a.res AS raw_res, a.rsn AS raw_rsn
                    FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                        WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = a.tn AND i.work_id = a.wid
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                      AND a.kd IN (1, 2, 4)
                      AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = a.lid
                      AND i.lease_expires_at > clock_timestamp()
                    ORDER BY a.tn, a.wid, a.ord
                ), scopes AS MATERIALIZED (
                    SELECT DISTINCT a.tenant, a.scope, a.generation
                    FROM inputs AS a
                ), fences AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM bifrost_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g
                ), timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ), locked AS MATERIALIZED (
                    SELECT i.tenant, i.invocation_id, i.work_id, a.lease_id, a.kind, a.raw_res, a.raw_rsn, timing.now AS ts
                    FROM inputs AS a
                    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                    JOIN fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    CROSS JOIN timing
                    WHERE i.outcome_kind IS NULL AND i.lease_id = a.lease_id AND i.lease_expires_at > timing.now
                    ORDER BY i.tenant, i.work_id
                    FOR NO KEY UPDATE OF i
                ), unconfirmed AS MATERIALIZED (
                    SELECT fp.tenant, fp.work_id
                    FROM (
                        SELECT coalesce(array_agg(l.tenant), '{}'::text[]) AS tns,
                               coalesce(array_agg(l.invocation_id), '{}'::uuid[]) AS invs,
                               coalesce(array_agg(l.work_id), '{}'::uuid[]) AS wids
                        FROM locked AS l
                        WHERE l.kind = 1
                    ) AS batch
                    CROSS JOIN LATERAL bifrost_allocation.find_unconfirmed_effect_permits(batch.tns, batch.invs, batch.wids) AS fp
                ), resolved AS (
                    SELECT l.tenant,
                           l.work_id,
                           l.lease_id,
                           CASE WHEN uc.work_id IS NOT NULL THEN 4::smallint ELSE l.kind END AS kind,
                           CASE WHEN uc.work_id IS NOT NULL THEN NULL::text ELSE NULLIF(NULLIF(l.raw_res, ''), '{}') END AS result_ref,
                           CASE WHEN uc.work_id IS NOT NULL THEN 'UnconfirmedExternalEffectPermit'::text ELSE NULLIF(l.raw_rsn, '') END AS reason,
                           l.ts
                    FROM locked AS l
                    LEFT JOIN unconfirmed AS uc
                      ON uc.tenant = l.tenant AND uc.work_id = l.work_id
                ), updated AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = r.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN r.ts ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN r.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN r.reason ELSE i.outcome_reason END
                    FROM resolved AS r
                    WHERE i.tenant = r.tenant AND i.work_id = r.work_id
                      AND i.outcome_kind IS NULL AND i.lease_id = r.lease_id
                    RETURNING i.tenant, i.work_id, i.revision, r.kind, r.result_ref, r.reason, r.lease_id, r.ts, i.fast_claim, i.fast_lease_id
                ), written AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lease_id, u.ts
                    FROM updated AS u
                    WHERE NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
                ), journal AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
                    SELECT u.tenant, u.work_id, 2, 1, 3, u.ts, u.revision
                    FROM updated AS u
                    WHERE u.fast_claim AND u.fast_lease_id IS NULL
                    UNION ALL
                    SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, u.ts, u.revision
                    FROM updated AS u
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS a
                        WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lease_id))
                )
                SELECT u.tenant, u.work_id, u.revision, u.ts AS recorded_at
                FROM updated AS u
            $function$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.complete_relaxed_shard_batch(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[],
                p_pool text)
            RETURNS TABLE(tenant text, work_id uuid, revision bigint, recorded_at timestamp with time zone)
            LANGUAGE sql
            SET enable_seqscan = off
            SET jit = off
            AS $function$
                WITH inputs AS MATERIALIZED (
                    SELECT DISTINCT ON (a.tn, a.wid)
                        a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,
                        i.invocation_id, i.scope, i.generation,
                        a.res AS raw_res, a.rsn AS raw_rsn
                    FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                        WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = a.tn AND i.work_id = a.wid
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                      AND a.kd IN (1, 2, 4)
                      AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = a.lid
                      AND i.lease_expires_at > clock_timestamp()
                    ORDER BY a.tn, a.wid, a.ord
                ), scopes AS MATERIALIZED (
                    SELECT DISTINCT a.tenant, a.scope, a.generation
                    FROM inputs AS a
                ), fences AS MATERIALIZED (
                    SELECT g.tenant, g.scope, g.generation
                    FROM bifrost_allocation.generation AS g
                    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
                    ORDER BY g.tenant, g.scope
                    FOR SHARE OF g
                ), timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ), prior_locked AS MATERIALIZED (
                    SELECT i.tenant, i.invocation_id, i.work_id, i.dispatch_shard, coalesce(i.fairness_key, '') AS key, i.fast_claim,
                           a.kind, a.raw_res, a.raw_rsn, a.lease_id, timing.now AS ts
                    FROM inputs AS a
                    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                    JOIN fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    CROSS JOIN timing
                    WHERE i.pool = p_pool AND i.outcome_kind IS NULL
                      AND i.lease_id = a.lease_id AND i.lease_expires_at > timing.now
                    ORDER BY i.tenant, i.work_id
                    FOR NO KEY UPDATE OF i
                ), unconfirmed AS MATERIALIZED (
                    SELECT fp.tenant, fp.work_id
                    FROM (
                        SELECT coalesce(array_agg(p.tenant), '{}'::text[]) AS tns,
                               coalesce(array_agg(p.invocation_id), '{}'::uuid[]) AS invs,
                               coalesce(array_agg(p.work_id), '{}'::uuid[]) AS wids
                        FROM prior_locked AS p
                        WHERE p.kind = 1
                    ) AS batch
                    CROSS JOIN LATERAL bifrost_allocation.find_unconfirmed_effect_permits(batch.tns, batch.invs, batch.wids) AS fp
                ), prior AS (
                    SELECT p.tenant,
                           p.work_id,
                           p.dispatch_shard,
                           p.key,
                           p.fast_claim,
                           CASE WHEN uc.work_id IS NOT NULL THEN 4::smallint ELSE p.kind END AS kind,
                           CASE WHEN uc.work_id IS NOT NULL THEN NULL::text ELSE NULLIF(NULLIF(p.raw_res, ''), '{}') END AS result_ref,
                           CASE WHEN uc.work_id IS NOT NULL THEN 'UnconfirmedExternalEffectPermit'::text ELSE NULLIF(p.raw_rsn, '') END AS reason,
                           p.lease_id,
                           p.ts
                    FROM prior_locked AS p
                    LEFT JOIN unconfirmed AS uc
                      ON uc.tenant = p.tenant AND uc.work_id = p.work_id
                ), updated AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = pr.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        dispatch_shard = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND pr.fast_claim AND i.fast_lease_id IS NOT NULL THEN pr.ts ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND pr.fast_claim AND i.fast_lease_id IS NOT NULL THEN pr.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND pr.fast_claim AND i.fast_lease_id IS NOT NULL THEN pr.reason ELSE i.outcome_reason END
                    FROM prior AS pr
                    WHERE i.tenant = pr.tenant AND i.work_id = pr.work_id AND i.outcome_kind IS NULL
                    RETURNING i.tenant, i.work_id, i.revision, pr.kind, pr.result_ref, pr.reason, pr.lease_id, pr.ts,
                              pr.dispatch_shard, pr.key, pr.fast_claim, i.fast_lease_id
                ), locked_shards AS MATERIALIZED (
                    SELECT ps.shard, d.cnt
                    FROM bifrost_allocation.pool_shard AS ps
                    JOIN (
                        SELECT u.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                        FROM updated AS u
                        WHERE u.dispatch_shard IS NOT NULL
                        GROUP BY u.dispatch_shard
                    ) AS d ON ps.shard = d.shard
                    WHERE ps.pool = p_pool
                    ORDER BY ps.shard
                    FOR UPDATE OF ps
                ), dec_shard AS (
                    UPDATE bifrost_allocation.pool_shard AS ps
                    SET active_count = greatest(0, ps.active_count - ls.cnt)
                    FROM locked_shards AS ls
                    WHERE ps.pool = p_pool AND ps.shard = ls.shard
                ), locked_keys AS MATERIALIZED (
                    SELECT psk.shard, psk.tenant, psk.key, d.cnt
                    FROM bifrost_allocation.pool_shard_key AS psk
                    JOIN (
                        SELECT u.dispatch_shard::integer AS shard, u.tenant, u.key, count(*)::integer AS cnt
                        FROM updated AS u
                        WHERE u.dispatch_shard IS NOT NULL
                        GROUP BY u.dispatch_shard, u.tenant, u.key
                    ) AS d ON psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key
                    WHERE psk.pool = p_pool
                    ORDER BY psk.shard, psk.tenant, psk.key
                    FOR UPDATE OF psk
                ), dec_key AS (
                    UPDATE bifrost_allocation.pool_shard_key AS psk
                    SET active_count = greatest(0, psk.active_count - lk.cnt)
                    FROM locked_keys AS lk
                    WHERE psk.pool = p_pool AND psk.shard = lk.shard AND psk.tenant = lk.tenant AND psk.key = lk.key
                ), written AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lease_id, u.ts
                    FROM updated AS u
                    WHERE NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
                ), journal AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
                    SELECT u.tenant, u.work_id, 2, 1, 3, u.ts, u.revision
                    FROM updated AS u
                    WHERE u.fast_claim AND u.fast_lease_id IS NULL
                    UNION ALL
                    SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, u.ts, u.revision
                    FROM updated AS u
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS a
                        WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lease_id))
                )
                SELECT u.tenant, u.work_id, u.revision, u.ts AS recorded_at
                FROM updated AS u
            $function$;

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
                                receipt_replay_until = CASE WHEN p_retention > interval '0' THEN l.admitted + p_retention ELSE i.receipt_replay_until END,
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
                        receipt_replay_until = CASE WHEN p_retention > interval '0' THEN l.admitted + p_retention ELSE i.receipt_replay_until END,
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
                            a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind, i.invocation_id, i.scope, i.generation,
                            a.res AS raw_res, a.rsn AS raw_rsn
                        FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                            WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                        JOIN bifrost_allocation.intent AS i
                          ON i.tenant = a.tn AND i.work_id = a.wid
                        WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                          AND a.kd IN (1, 2, 4)
                          AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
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
                        SELECT i.ctid AS intent_tid, i.tenant, i.invocation_id, i.work_id, i.dispatch_shard, i.fast_claim,
                               i.lease_expires_at,
                               a.kind, a.raw_res, a.raw_rsn, a.lease_id
                        FROM comp_inputs AS a
                        JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                        JOIN comp_fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                        WHERE i.pool = p_pool AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lease_id
                        ORDER BY i.tenant, i.work_id
                        FOR UPDATE OF i
                    ), comp_prior_active AS MATERIALIZED (
                        SELECT c.intent_tid, c.tenant, c.invocation_id, c.work_id, c.dispatch_shard, c.fast_claim, c.kind, c.raw_res, c.raw_rsn, c.lease_id
                        FROM comp_prior_locked AS c
                        WHERE c.lease_expires_at > clock_timestamp()
                    ), comp_unconfirmed AS MATERIALIZED (
                        SELECT fp.tenant, fp.work_id
                        FROM (
                            SELECT coalesce(array_agg(c.tenant), '{}'::text[]) AS tns,
                                   coalesce(array_agg(c.invocation_id), '{}'::uuid[]) AS invs,
                                   coalesce(array_agg(c.work_id), '{}'::uuid[]) AS wids
                            FROM comp_prior_active AS c
                            WHERE c.kind = 1
                        ) AS batch
                        CROSS JOIN LATERAL bifrost_allocation.find_unconfirmed_effect_permits(batch.tns, batch.invs, batch.wids) AS fp
                    ), comp_prior AS MATERIALIZED (
                        SELECT c.intent_tid,
                               c.tenant,
                               c.work_id,
                               c.dispatch_shard,
                               c.fast_claim,
                               CASE WHEN uc.work_id IS NOT NULL THEN 4::smallint ELSE c.kind END AS kind,
                               CASE WHEN uc.work_id IS NOT NULL THEN NULL::text ELSE NULLIF(NULLIF(c.raw_res, ''), '{}') END AS result_ref,
                               CASE WHEN uc.work_id IS NOT NULL THEN 'UnconfirmedExternalEffectPermit'::text ELSE NULLIF(c.raw_rsn, '') END AS reason,
                               c.lease_id
                        FROM comp_prior_active AS c
                        LEFT JOIN comp_unconfirmed AS uc
                          ON uc.tenant = c.tenant AND uc.work_id = c.work_id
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
                                WHEN NOT d.op_complete AND p_retention > interval '0' THEN batch_now + p_retention
                                ELSE i.receipt_replay_until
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
                            a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind, i.invocation_id, i.scope, i.generation,
                            a.res AS raw_res, a.rsn AS raw_rsn
                        FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
                            WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                        JOIN bifrost_allocation.intent AS i
                          ON i.tenant = a.tn AND i.work_id = a.wid
                        WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                          AND a.kd IN (1, 2, 4)
                          AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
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
                        SELECT i.ctid AS intent_tid, i.tenant, i.invocation_id, i.work_id, i.dispatch_shard, coalesce(i.fairness_key, '') AS key, i.fast_claim,
                               i.lease_expires_at,
                               a.kind, a.raw_res, a.raw_rsn, a.lease_id
                        FROM comp_inputs AS a
                        JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
                        JOIN comp_fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                        WHERE i.pool = p_pool AND i.outcome_kind IS NULL
                          AND i.lease_id = a.lease_id
                        ORDER BY i.tenant, i.work_id
                        FOR UPDATE OF i
                    ), comp_prior_active AS MATERIALIZED (
                        SELECT c.intent_tid, c.tenant, c.invocation_id, c.work_id, c.dispatch_shard, c.key, c.fast_claim, c.kind, c.raw_res, c.raw_rsn, c.lease_id
                        FROM comp_prior_locked AS c
                        WHERE c.lease_expires_at > clock_timestamp()
                    ), comp_unconfirmed AS MATERIALIZED (
                        SELECT fp.tenant, fp.work_id
                        FROM (
                            SELECT coalesce(array_agg(c.tenant), '{}'::text[]) AS tns,
                                   coalesce(array_agg(c.invocation_id), '{}'::uuid[]) AS invs,
                                   coalesce(array_agg(c.work_id), '{}'::uuid[]) AS wids
                            FROM comp_prior_active AS c
                            WHERE c.kind = 1
                        ) AS batch
                        CROSS JOIN LATERAL bifrost_allocation.find_unconfirmed_effect_permits(batch.tns, batch.invs, batch.wids) AS fp
                    ), comp_prior AS MATERIALIZED (
                        SELECT c.intent_tid,
                               c.tenant,
                               c.work_id,
                               c.dispatch_shard,
                               c.key,
                               c.fast_claim,
                               CASE WHEN uc.work_id IS NOT NULL THEN 4::smallint ELSE c.kind END AS kind,
                               CASE WHEN uc.work_id IS NOT NULL THEN NULL::text ELSE NULLIF(NULLIF(c.raw_res, ''), '{}') END AS result_ref,
                               CASE WHEN uc.work_id IS NOT NULL THEN 'UnconfirmedExternalEffectPermit'::text ELSE NULLIF(c.raw_rsn, '') END AS reason,
                               c.lease_id
                        FROM comp_prior_active AS c
                        LEFT JOIN comp_unconfirmed AS uc
                          ON uc.tenant = c.tenant AND uc.work_id = c.work_id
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
                                WHEN NOT d.op_complete AND p_retention > interval '0' THEN batch_now + p_retention
                                ELSE i.receipt_replay_until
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
            value: 44,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
