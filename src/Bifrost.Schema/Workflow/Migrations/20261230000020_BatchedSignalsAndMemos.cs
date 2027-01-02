// =============================================================================
// <copyright file="20261230000020_BatchedSignalsAndMemos.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds <c>bifrost_server.write_attempt_step_memos_batch_v1</c> and
/// <c>bifrost_server.deliver_signals_batch_v1</c> for group-committed memo writes and signal-early
/// ingress, and extends <c>bifrost_server.kernel_side_records_v1</c> with kind 7 for atomic
/// buffered-signal consumption during step handoff or completion (#770 PR 3.3).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000020_BatchedSignalsAndMemos")]
internal sealed class BatchedSignalsAndMemos : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string WriteAttemptStepMemosBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.write_attempt_step_memos_batch_v1(
            p_ord integer[],
            p_tenant text[],
            p_invocation_id uuid[],
            p_generation bigint[],
            p_work_id uuid[],
            p_lease_id uuid[],
            p_effect_scope text[],
            p_step_key text[],
            p_schema_id text[],
            p_payload text[])
        RETURNS TABLE (
            o_ord integer,
            o_applied boolean,
            o_payload text,
            o_schema_id text,
            o_forbidden boolean)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            RETURN QUERY
            WITH req AS MATERIALIZED (
                SELECT u.ord, u.tenant, u.invocation_id, u.generation, u.work_id, u.lease_id,
                       u.effect_scope, u.step_key, u.schema_id, u.payload
                FROM unnest(p_ord, p_tenant, p_invocation_id, p_generation, p_work_id, p_lease_id,
                            p_effect_scope, p_step_key, p_schema_id, p_payload)
                     AS u(ord, tenant, invocation_id, generation, work_id, lease_id,
                          effect_scope, step_key, schema_id, payload)
            ),
            distinct_leases AS MATERIALIZED (
                SELECT DISTINCT r.tenant, r.invocation_id, r.generation, r.work_id, r.lease_id
                FROM req AS r
            ),
            carrier_lease AS MATERIALIZED (
                SELECT i.tenant, i.invocation_id, i.generation, i.work_id, i.lease_id, i.lease_expires_at
                FROM bifrost_allocation.intent AS i
                JOIN distinct_leases AS d
                  ON i.tenant = d.tenant
                 AND i.invocation_id = d.invocation_id
                 AND i.generation = d.generation
                 AND i.work_id = d.work_id
                 AND i.lease_id = d.lease_id
                WHERE i.outcome_kind IS NULL
                ORDER BY i.tenant COLLATE "C", i.work_id
                FOR SHARE OF i
            ),
            kernel_lease AS MATERIALIZED (
                SELECT s.tenant, s.invocation_id, wr.generation, s.work_id, wr.lease_id, wr.lease_expires_at
                FROM bifrost_server.workflow_slot AS s
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = s.tenant
                 AND wr.workflow_name = s.workflow_name
                 AND wr.workflow_version = s.workflow_version
                 AND wr.scope >= s.scope
                 AND wr.scope <= s.scope
                JOIN distinct_leases AS d
                  ON s.tenant = d.tenant
                 AND s.work_id = d.work_id
                 AND s.invocation_id = d.invocation_id
                 AND wr.generation = d.generation
                 AND wr.lease_id = d.lease_id
                WHERE wr.active_work_id = s.work_id
                  AND wr.status = 'Running'
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                FOR SHARE OF wr
            ),
            locked AS MATERIALIZED (
                SELECT cl.tenant, cl.invocation_id, cl.generation, cl.work_id, cl.lease_id, cl.lease_expires_at FROM carrier_lease AS cl
                UNION ALL
                SELECT kl.tenant, kl.invocation_id, kl.generation, kl.work_id, kl.lease_id, kl.lease_expires_at FROM kernel_lease AS kl
            ),
            timing AS MATERIALIZED (
                SELECT clock_timestamp() AS observed_at
                FROM (SELECT count(*) AS locked_rows FROM locked) AS lock_barrier
            ),
            checked AS MATERIALIZED (
                SELECT l.tenant, l.invocation_id, l.generation, l.work_id, l.lease_id, l.lease_expires_at,
                       t.observed_at
                FROM locked AS l
                CROSS JOIN timing AS t
            ),
            active_leases AS MATERIALIZED (
                SELECT DISTINCT c.tenant, c.invocation_id, c.generation, c.work_id, c.lease_id
                FROM checked AS c
                WHERE c.lease_expires_at > c.observed_at
            ),
            eligible AS MATERIALIZED (
                SELECT r.*
                FROM req AS r
                JOIN active_leases AS a
                  ON a.tenant = r.tenant
                 AND a.invocation_id = r.invocation_id
                 AND a.generation = r.generation
                 AND a.work_id = r.work_id
                 AND a.lease_id = r.lease_id
            ),
            inserted AS MATERIALIZED (
                INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
                SELECT d.tenant, d.effect_scope, d.step_key, d.schema_id, d.payload::jsonb
                FROM (
                    SELECT DISTINCT ON (e.tenant, e.effect_scope, e.step_key)
                           e.tenant, e.effect_scope, e.step_key, e.schema_id, e.payload
                    FROM eligible AS e
                    ORDER BY e.tenant, e.effect_scope, e.step_key, e.ord ASC
                ) AS d
                ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
                RETURNING tenant, effect_scope, step_key, payload::text AS payload_text, schema_id
            ),
            existing AS MATERIALIZED (
                SELECT m.tenant, m.effect_scope, m.step_key, m.payload::text AS payload_text, m.schema_id
                FROM bifrost_effects.attempt_step_memo AS m
                JOIN (
                    SELECT DISTINCT e.tenant, e.effect_scope, e.step_key
                    FROM eligible AS e
                ) AS k
                  ON m.tenant = k.tenant
                 AND m.effect_scope = k.effect_scope
                 AND m.step_key = k.step_key
            )
            SELECT
                r.ord,
                (el.ord IS NOT NULL) AS o_applied,
                CASE
                    WHEN el.ord IS NULL THEN NULL::text
                    ELSE COALESCE(ins.payload_text, ex.payload_text)
                END AS o_payload,
                CASE
                    WHEN el.ord IS NULL THEN NULL::text
                    WHEN ins.tenant IS NOT NULL THEN ins.schema_id
                    ELSE ex.schema_id
                END AS o_schema_id,
                CASE
                    WHEN el.ord IS NOT NULL
                         AND ins.tenant IS NULL
                         AND ex.schema_id = 'bifrost:operation-quota.v1'
                         AND length(r.effect_scope) = 32 THEN EXISTS (
                        SELECT 1
                        FROM bifrost_effects.attempt_step_memo AS bm
                        WHERE bm.tenant = r.tenant
                          AND bm.effect_scope = ''
                          AND bm.step_key = 'bind:' || r.effect_scope || ':' || r.step_key
                    )
                    ELSE false
                END AS o_forbidden
            FROM req AS r
            LEFT JOIN eligible AS el ON el.ord = r.ord
            LEFT JOIN inserted AS ins
              ON ins.tenant = r.tenant
             AND ins.effect_scope = r.effect_scope
             AND ins.step_key = r.step_key
            LEFT JOIN existing AS ex
              ON ex.tenant = r.tenant
             AND ex.effect_scope = r.effect_scope
             AND ex.step_key = r.step_key
            ORDER BY r.ord;
        END;
        $kernel$;
        """;

    private const string DeliverSignalsBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.deliver_signals_batch_v1(
            p_service_schema text,
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_input_id text[],
            p_input_name text[],
            p_input_schema text[],
            p_input_sha text[],
            p_input_payload text[],
            p_actor text[],
            p_adapter_digest text[],
            p_store boolean[],
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_expected_dep text[] DEFAULT NULL,
            p_expected_digest text[] DEFAULT NULL)
        RETURNS TABLE (
            o_ord integer,
            o_code smallint,
            o_generation bigint,
            o_revision integer,
            o_now timestamptz,
            o_status text,
            o_node text,
            o_effect_scope text,
            o_state text,
            o_loops text,
            o_staged text,
            o_origin text,
            o_deployment_id text,
            o_graph_digest text,
            o_format smallint,
            o_visit_id uuid,
            o_visit_deadline timestamptz,
            o_visit_wake_token uuid,
            o_visit_opened_at timestamptz,
            o_program bytea)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            it record;
            v_now timestamptz;
            v_g_pos bigint[];
            v_g_gens bigint[];
            v_r_pos bigint[];
            v_at integer;
            v_gen bigint;
            v_run_id uuid;
            v_rgen bigint;
            v_rrev integer;
            v_status text;
            v_node text;
            v_escope text;
            v_staged text;
            v_origin text;
            v_dep text;
            v_digest text;
            v_format smallint;
            v_visit uuid;
            v_deadline timestamptz;
            v_token uuid;
            v_vschema text;
            v_vopened timestamptz;
            v_live boolean;
            v_older boolean;
            v_sig_exists boolean;
            v_sig_schema text;
            v_sig_sha text;
            v_sig_cursor uuid;
            v_sig_consumed boolean;
            v_sig_name text;
            v_sig_seq bigint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            IF p_wait THEN
                IF p_check_generation THEN
                    PERFORM 1
                    FROM (
                        SELECT DISTINCT u.tenant COLLATE "C" AS tenant,
                               (CASE WHEN p_service_schema = '' THEN 'wf:' || u.wf_name || '@' || u.wf_ver::text || ':' || u.scope ELSE u.scope END) COLLATE "C" AS gscope
                        FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                        ORDER BY 1, 2
                        OFFSET 0
                    ) AS k
                    CROSS JOIN LATERAL (
                        SELECT g.generation
                        FROM bifrost_allocation.generation AS g
                        WHERE g.tenant = k.tenant AND g.scope >= k.gscope AND g.scope <= k.gscope
                        ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                        LIMIT 1
                        FOR SHARE
                    ) AS gl;
                END IF;

                PERFORM 1
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver
                      AND wr.scope >= k.scope AND wr.scope <= k.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS rl;
            END IF;

            IF p_check_generation THEN
                SELECT array_agg(u.pos ORDER BY u.pos), array_agg(gl.generation ORDER BY u.pos)
                INTO v_g_pos, v_g_gens
                FROM (
                    SELECT u0.tenant COLLATE "C" AS tenant,
                           (CASE WHEN p_service_schema = '' THEN 'wf:' || u0.wf_name || '@' || u0.wf_ver::text || ':' || u0.scope ELSE u0.scope END) COLLATE "C" AS gscope,
                           u0.pos
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u0(tenant, wf_name, wf_ver, scope, pos)
                    ORDER BY 1, 2, 3
                    OFFSET 0
                ) AS u
                CROSS JOIN LATERAL (
                    SELECT g.generation
                    FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = u.tenant AND g.scope >= u.gscope AND g.scope <= u.gscope
                    ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                    LIMIT 1
                    FOR SHARE SKIP LOCKED
                ) AS gl;
            END IF;

            SELECT array_agg(u.pos ORDER BY u.pos)
            INTO v_r_pos
            FROM (
                SELECT u0.tenant COLLATE "C" AS tenant, u0.wf_name COLLATE "C" AS wf_name, u0.wf_ver, u0.scope COLLATE "C" AS scope, u0.pos
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u0(tenant, wf_name, wf_ver, scope, pos)
                ORDER BY 1, 2, 3, 4, 5
                OFFSET 0
            ) AS u
            CROSS JOIN LATERAL (
                SELECT wr.run_id
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = u.tenant AND wr.workflow_name = u.wf_name AND wr.workflow_version = u.wf_ver
                  AND wr.scope >= u.scope AND wr.scope <= u.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE SKIP LOCKED
            ) AS rl;

            PERFORM 1
            FROM bifrost_server.workflow_signal AS s
            WHERE (s.tenant, s.workflow_name, s.workflow_version, s.scope, s.deduplication_id) IN (
                SELECT u.tenant, u.wf_name, u.wf_ver, u.scope, u.input_id
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope, p_input_id)
                     WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, input_id, pos)
                WHERE u.pos = ANY(v_r_pos))
            ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C", s.deduplication_id COLLATE "C"
            FOR UPDATE;

            v_now := clock_timestamp();

            FOR it IN
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.expected_gen, u.input_id, u.input_name,
                       u.input_schema, u.input_sha, u.input_payload, u.actor, u.adapter_digest, u.store, u.pos,
                       p_expected_dep[u.pos] AS expected_dep,
                       p_expected_digest[u.pos] AS expected_digest
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_input_id, p_input_name,
                            p_input_schema, p_input_sha, p_input_payload, p_actor, p_adapter_digest, p_store)
                     WITH ORDINALITY AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, input_id, input_name,
                                          input_schema, input_sha, input_payload, actor, adapter_digest, store, pos)
                ORDER BY u.pos
            LOOP
                o_ord := it.ord;
                o_code := 15;
                o_generation := NULL; o_revision := NULL; o_now := v_now;
                o_status := NULL; o_node := NULL; o_effect_scope := NULL; o_state := NULL; o_loops := NULL;
                o_staged := NULL; o_origin := NULL; o_deployment_id := NULL; o_graph_digest := NULL; o_format := NULL;
                o_visit_id := NULL; o_visit_deadline := NULL; o_visit_wake_token := NULL; o_visit_opened_at := NULL; o_program := NULL;
                v_visit := NULL; v_deadline := NULL; v_token := NULL; v_vschema := ''; v_vopened := NULL;

                IF COALESCE(it.input_id, '') = '' OR COALESCE(it.input_name, '') = '' OR it.input_payload IS NULL THEN
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF NOT (it.pos = ANY(COALESCE(v_r_pos, ARRAY[]::bigint[]))) THEN
                    o_code := CASE WHEN EXISTS (
                        SELECT 1 FROM bifrost_server.workflow_run AS hr
                        WHERE hr.tenant = it.tenant AND hr.workflow_name = it.wf_name
                          AND hr.workflow_version = it.wf_ver AND hr.scope >= it.scope AND hr.scope <= it.scope
                        ORDER BY hr.tenant COLLATE "C", hr.workflow_name COLLATE "C", hr.workflow_version, hr.scope COLLATE "C"
                        LIMIT 1) THEN 7 ELSE 10 END;

                    IF o_code = 7 THEN
                        SELECT s.payload_schema, s.payload_sha256, s.cursor_id, s.consumed, s.signal_name
                        INTO v_sig_schema, v_sig_sha, v_sig_cursor, v_sig_consumed, v_sig_name
                        FROM bifrost_server.workflow_signal AS s
                        WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                          AND s.scope = it.scope AND s.deduplication_id = it.input_id;
                        IF FOUND THEN
                            IF v_sig_name <> it.input_name
                               OR (v_sig_schema <> '' AND COALESCE(it.input_schema, '') <> '' AND v_sig_schema <> it.input_schema)
                               OR (v_sig_sha <> '' AND COALESCE(it.input_sha, '') <> '' AND v_sig_sha <> it.input_sha) THEN
                                o_code := 8;
                            ELSIF v_sig_consumed THEN
                                o_code := 2;
                                o_visit_id := v_sig_cursor;
                            ELSE
                                o_code := 2;
                            END IF;
                        END IF;
                    END IF;

                    RETURN NEXT;
                    CONTINUE;
                END IF;

                v_gen := NULL;
                IF p_check_generation THEN
                    v_at := array_position(v_g_pos, it.pos);
                    IF v_at IS NULL THEN
                        o_code := 7;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;
                    v_gen := v_g_gens[v_at];
                END IF;

                SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.current_effect_scope,
                       wr.staged_dispatch::text, wr.run_origin::text, wr.deployment_id, wr.graph_digest, wr.format
                INTO v_run_id, v_rgen, v_rrev, v_status, v_node, v_escope, v_staged, v_origin, v_dep, v_digest, v_format
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver
                  AND wr.scope >= it.scope AND wr.scope <= it.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1;

                o_generation := v_rgen;
                o_revision := v_rrev;

                IF (it.expected_dep IS NOT NULL AND v_dep <> it.expected_dep)
                   OR (it.expected_digest IS NOT NULL AND v_digest <> it.expected_digest) THEN
                    o_code := 11;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                SELECT s.payload_schema, s.payload_sha256, s.cursor_id, s.consumed, s.signal_name, s.signal_sequence
                INTO v_sig_schema, v_sig_sha, v_sig_cursor, v_sig_consumed, v_sig_name, v_sig_seq
                FROM bifrost_server.workflow_signal AS s
                WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                  AND s.scope = it.scope AND s.deduplication_id = it.input_id;
                v_sig_exists := FOUND;

                IF v_sig_exists AND (v_sig_name <> it.input_name
                    OR (v_sig_schema <> '' AND COALESCE(it.input_schema, '') <> '' AND v_sig_schema <> it.input_schema)
                    OR (v_sig_sha <> '' AND COALESCE(it.input_sha, '') <> '' AND v_sig_sha <> it.input_sha)) THEN
                    o_code := 8;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF v_sig_exists AND v_sig_consumed THEN
                    o_code := 2;
                    o_visit_id := v_sig_cursor;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled') THEN
                    o_code := 12;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF it.expected_gen IS NOT NULL AND (v_rgen <> it.expected_gen OR (p_check_generation AND v_gen <> it.expected_gen)) THEN
                    o_code := 11;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF v_status = 'Waiting' THEN
                    SELECT sc.cursor_id, sc.timeout_at, sc.wake_token, sc.payload_schema, sc.opened_at
                    INTO v_visit, v_deadline, v_token, v_vschema, v_vopened
                    FROM bifrost_server.workflow_signal_cursor AS sc
                    WHERE sc.tenant = it.tenant AND sc.workflow_name = it.wf_name AND sc.workflow_version = it.wf_ver
                      AND sc.scope = it.scope AND sc.generation = v_rgen AND sc.revision = v_rrev
                      AND sc.signal_name = it.input_name
                      AND (sc.payload_schema = '' OR COALESCE(it.input_schema, '') = '' OR sc.payload_schema = it.input_schema)
                      AND sc.status = 'Pending'
                    ORDER BY sc.opened_at DESC
                    LIMIT 1
                    FOR UPDATE;
                END IF;

                v_live := v_visit IS NOT NULL AND (v_deadline IS NULL OR v_now < v_deadline);
                v_older := v_visit IS NOT NULL AND EXISTS (
                    SELECT 1
                    FROM bifrost_server.workflow_signal AS s
                    WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                      AND s.scope = it.scope AND s.signal_name = it.input_name
                      AND NOT s.consumed
                      AND s.deduplication_id <> it.input_id
                      AND (NOT v_sig_exists OR s.signal_sequence < v_sig_seq)
                      AND (s.payload_schema = '' OR v_vschema = '' OR s.payload_schema = v_vschema)
                      AND (s.awakeable_generation IS NULL OR s.awakeable_generation = v_rgen));
                o_visit_id := v_visit;
                o_visit_deadline := v_deadline;
                o_visit_wake_token := v_token;
                o_visit_opened_at := v_vopened;

                IF v_live AND NOT v_older AND NOT COALESCE(it.store, false) THEN
                    o_code := 5;
                    o_status := v_status;
                    o_node := v_node;
                    o_effect_scope := v_escope;
                    o_staged := v_staged;
                    o_origin := v_origin;
                    o_deployment_id := v_dep;
                    o_graph_digest := v_digest;
                    o_format := v_format;
                    SELECT cp.state_envelope::text, cp.loop_iterations::text
                    INTO o_state, o_loops
                    FROM bifrost_server.workflow_checkpoint AS cp
                    WHERE cp.run_id = v_run_id
                    ORDER BY cp.revision DESC
                    LIMIT 1;
                    SELECT pp.program INTO o_program
                    FROM bifrost_server.portable_program AS pp
                    WHERE pp.tenant = it.tenant AND pp.graph_digest = v_digest;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF NOT v_sig_exists THEN
                    INSERT INTO bifrost_server.workflow_signal
                        (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                         awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                         history_rev, history_key)
                    VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload::jsonb,
                            it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                            it.actor, it.adapter_digest, v_rrev, nextval('bifrost_server.workflow_history_key'));
                END IF;

                IF v_status = 'Waiting' THEN
                    PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                END IF;

                o_code := CASE WHEN v_sig_exists THEN 2 ELSE 4 END;
                RETURN NEXT;
            END LOOP;
        END;
        $kernel$;
        """;

    private const string KernelSideRecordsWithSignalFold = """
        CREATE OR REPLACE FUNCTION bifrost_server.kernel_side_records_v1(
            p_now timestamptz,
            p_applied_ords integer[],
            p_applied_run_ids uuid[],
            p_ords integer[],
            p_tenants text[],
            p_wf_names text[],
            p_wf_vers integer[],
            p_scopes text[],
            p_gens bigint[],
            p_prev_revs integer[],
            p_side_ord integer[],
            p_side_kind smallint[],
            p_side_uuid1 uuid[],
            p_side_uuid2 uuid[],
            p_side_uuid3 uuid[],
            p_side_int integer[],
            p_side_big bigint[],
            p_side_text1 text[],
            p_side_text2 text[],
            p_side_text3 text[],
            p_side_text4 text[],
            p_side_text5 text[])
        RETURNS void
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_idx integer[];
            v_kind smallint[];
            v_run uuid[];
            v_tenant text[];
            v_name text[];
            v_ver integer[];
            v_scope text[];
            v_gen bigint[];
            v_rev integer[];
            v_schema text[];
            v_digest text[];
            v_u1 uuid[];
            v_u2 uuid[];
            v_u3 uuid[];
            v_int integer[];
            v_big bigint[];
            v_t1 text[];
            v_t2 text[];
            v_t3 text[];
            v_t4 text[];
            v_t5 text[];
            v_held uuid[];
            v_held_rev integer[];
        BEGIN
            IF p_side_ord IS NULL OR p_applied_ords IS NULL THEN
                RETURN;
            END IF;

            SELECT array_agg(s.idx::integer ORDER BY s.idx), array_agg(s.kind ORDER BY s.idx), array_agg(a.run_id ORDER BY s.idx),
                   array_agg(i.tenant ORDER BY s.idx), array_agg(i.wf_name ORDER BY s.idx), array_agg(i.wf_ver ORDER BY s.idx),
                   array_agg(i.scope ORDER BY s.idx), array_agg(i.gen ORDER BY s.idx), array_agg(i.prev_rev + 1 ORDER BY s.idx),
                   array_agg(COALESCE(wr.service_schema, '') ORDER BY s.idx), array_agg(COALESCE(wr.graph_digest, '') ORDER BY s.idx),
                   array_agg(s.u1 ORDER BY s.idx), array_agg(s.u2 ORDER BY s.idx), array_agg(s.u3 ORDER BY s.idx),
                   array_agg(s.i1 ORDER BY s.idx), array_agg(s.b1 ORDER BY s.idx),
                   array_agg(s.t1 ORDER BY s.idx), array_agg(s.t2 ORDER BY s.idx), array_agg(s.t3 ORDER BY s.idx),
                   array_agg(s.t4 ORDER BY s.idx), array_agg(s.t5 ORDER BY s.idx)
            INTO v_idx, v_kind, v_run, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_digest,
                 v_u1, v_u2, v_u3, v_int, v_big, v_t1, v_t2, v_t3, v_t4, v_t5
            FROM unnest(p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                        p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5)
                 WITH ORDINALITY AS s(ord, kind, u1, u2, u3, i1, b1, t1, t2, t3, t4, t5, idx)
            JOIN unnest(p_applied_ords, p_applied_run_ids) AS a(ord, run_id) ON a.ord = s.ord
            JOIN unnest(p_ords, p_tenants, p_wf_names, p_wf_vers, p_scopes, p_gens, p_prev_revs)
                 AS i(ord, tenant, wf_name, wf_ver, scope, gen, prev_rev) ON i.ord = s.ord
            LEFT JOIN LATERAL (
                SELECT wr0.service_schema, wr0.graph_digest
                FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = i.tenant
                  AND wr0.workflow_name = i.wf_name
                  AND wr0.workflow_version = i.wf_ver
                  AND wr0.scope >= i.scope
                  AND wr0.scope <= i.scope
                ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                LIMIT 1
            ) AS wr ON TRUE;

            IF v_idx IS NULL THEN
                RETURN;
            END IF;

            IF 1 = ANY(v_kind) THEN
                INSERT INTO bifrost_server.workflow_compensation_ledger
                    (run_id, step_ord, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                     node_key, invocation_id, work_id, outcome_revision, effect_id, fork_id, arm_index, recorded_at)
                SELECT s.run_id,
                       COALESCE((SELECT max(l.step_ord) FROM bifrost_server.workflow_compensation_ledger AS l WHERE l.run_id = s.run_id), 0)
                           + row_number() OVER (PARTITION BY s.run_id ORDER BY s.idx),
                       s.svc, s.tenant, s.wf_name, s.wf_ver, s.scope, s.gen,
                       COALESCE(s.t1, ''), s.u1, s.u2, COALESCE(s.b1, s.rev::bigint), COALESCE(s.t2, ''), s.u3, s.i1, p_now
                FROM unnest(v_idx, v_kind, v_run, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_u1, v_u2, v_u3, v_int, v_big, v_t1, v_t2)
                     AS s(idx, kind, run_id, tenant, wf_name, wf_ver, scope, gen, rev, svc, u1, u2, u3, i1, b1, t1, t2)
                WHERE s.kind = 1
                ON CONFLICT (run_id, invocation_id) DO NOTHING;
            END IF;

            IF 6 = ANY(v_kind) THEN
                UPDATE bifrost_server.workflow_compensation_ledger AS l
                SET rolled_back = true,
                    rolled_back_at = p_now
                FROM unnest(v_kind, v_run, v_u1, v_big) AS s(kind, run_id, u1, b1)
                WHERE s.kind = 6
                  AND l.run_id = COALESCE(s.u1, s.run_id)
                  AND l.step_ord = s.b1
                  AND NOT l.rolled_back;
            END IF;

            IF 2 = ANY(v_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_child_link AS l
                WHERE l.call_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 2)
                ORDER BY l.call_id
                FOR UPDATE;

                SELECT array_agg(p.run_id), array_agg(p.revision)
                INTO v_held, v_held_rev
                FROM (
                    SELECT DISTINCT l.parent_tenant COLLATE "C" AS tenant, l.parent_workflow_name COLLATE "C" AS wf_name,
                           l.parent_workflow_version AS wf_ver, l.parent_scope COLLATE "C" AS scope
                    FROM bifrost_server.workflow_child_link AS l
                    WHERE l.call_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 2)
                      AND l.terminal_outcome IS NULL
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id, wr.revision
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver
                      AND wr.scope >= k.scope AND wr.scope <= k.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS p;

                WITH settled AS (
                    UPDATE bifrost_server.workflow_child_link AS l
                    SET terminal_outcome = s.t1,
                        final_revision = s.rev,
                        completed_at = p_now,
                        settle_rev = v_held_rev[array_position(v_held, l.parent_run_id)],
                        settle_key = CASE WHEN l.parent_run_id = ANY(COALESCE(v_held, ARRAY[]::uuid[]))
                                          THEN nextval('bifrost_server.workflow_history_key') END,
                        terminal_sequence = COALESCE((
                            SELECT max(x.terminal_sequence)
                            FROM bifrost_server.workflow_child_link AS x
                            WHERE x.parent_run_id = l.parent_run_id), 0) + s.rn
                    FROM (
                        SELECT s0.u1, s0.t1, s0.rev, row_number() OVER (ORDER BY s0.idx) AS rn
                        FROM unnest(v_idx, v_kind, v_rev, v_u1, v_t1) AS s0(idx, kind, rev, u1, t1)
                        WHERE s0.kind = 2
                    ) AS s
                    WHERE l.call_id = s.u1
                      AND l.terminal_outcome IS NULL
                    RETURNING l.parent_tenant, l.parent_workflow_name, l.parent_workflow_version, l.parent_scope, l.parent_pool,
                              COALESCE(l.wait_id, l.call_id) AS visit_id,
                              (l.wait_id IS NULL OR EXISTS (
                                  SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                                  WHERE w.wait_id = l.wait_id AND l.call_id = ANY(w.eligible_ids))) AS eligible
                )
                INSERT INTO bifrost_server.workflow_queue AS q
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT d.parent_pool, d.parent_tenant, d.parent_workflow_name, d.parent_workflow_version, d.parent_scope,
                       d.visit_id, p_now, p_now, 6::smallint
                FROM (
                    SELECT DISTINCT ON (st.parent_tenant, st.parent_workflow_name, st.parent_workflow_version, st.parent_scope) st.*
                    FROM settled AS st
                    WHERE st.parent_pool <> ''
                      AND st.eligible
                    ORDER BY st.parent_tenant, st.parent_workflow_name, st.parent_workflow_version, st.parent_scope
                ) AS d
                ORDER BY d.parent_tenant COLLATE "C", d.parent_workflow_name COLLATE "C", d.parent_workflow_version, d.parent_scope COLLATE "C"
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 6
                WHERE q.queue_kind IN (4, 5);
            END IF;

            IF 3 = ANY(v_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.barrier_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 3)
                ORDER BY b.barrier_id
                FOR UPDATE;

                SELECT array_agg(p.run_id), array_agg(p.revision)
                INTO v_held, v_held_rev
                FROM (
                    SELECT DISTINCT b.tenant COLLATE "C" AS tenant, b.workflow_name COLLATE "C" AS wf_name,
                           b.workflow_version AS wf_ver, b.scope COLLATE "C" AS scope
                    FROM bifrost_server.workflow_join_barrier AS b
                    WHERE b.barrier_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 3)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id, wr.revision
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver
                      AND wr.scope >= k.scope AND wr.scope <= k.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS p;

                WITH arms AS (
                    INSERT INTO bifrost_server.workflow_arm_outcome
                        (barrier_id, arm_index, run_id, outcome, final_revision, settled_at, history_rev, history_key)
                    SELECT s.u1, s.i1, s.run_id, s.t1, s.rev, p_now,
                           v_held_rev[array_position(v_held, b.parent_run_id)],
                           CASE WHEN b.parent_run_id = ANY(COALESCE(v_held, ARRAY[]::uuid[]))
                                THEN nextval('bifrost_server.workflow_history_key') END
                    FROM unnest(v_kind, v_run, v_rev, v_u1, v_int, v_t1) AS s(kind, run_id, rev, u1, i1, t1)
                    LEFT JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = s.u1
                    WHERE s.kind = 3
                    ON CONFLICT (barrier_id, arm_index) DO NOTHING
                    RETURNING barrier_id, outcome
                ),
                counted AS (
                    SELECT a.barrier_id, count(*)::integer AS settled,
                           min(a.outcome) FILTER (WHERE a.outcome <> 'Completed') AS failure
                    FROM arms AS a
                    GROUP BY a.barrier_id
                ),
                barriers AS (
                    UPDATE bifrost_server.workflow_join_barrier AS b
                    SET remaining_arms = greatest(0, b.remaining_arms - c.settled),
                        failed_reason = COALESCE(b.failed_reason, c.failure)
                    FROM counted AS c
                    WHERE b.barrier_id = c.barrier_id
                      AND NOT b.joined
                    RETURNING b.tenant, b.workflow_name, b.workflow_version, b.scope, b.pool, b.barrier_id,
                              b.remaining_arms, b.failed_reason
                )
                INSERT INTO bifrost_server.workflow_queue AS q
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT b.pool, b.tenant, b.workflow_name, b.workflow_version, b.scope, b.barrier_id, p_now, p_now, 6::smallint
                FROM barriers AS b
                WHERE b.pool <> ''
                  AND b.remaining_arms = 0
                ORDER BY b.tenant COLLATE "C", b.workflow_name COLLATE "C", b.workflow_version, b.scope COLLATE "C"
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 6
                WHERE q.queue_kind IN (4, 5);
            END IF;

            IF 4 = ANY(v_kind) THEN
                INSERT INTO bifrost_server.workflow_emission_receipt
                    (service_schema, emission_id, tenant, scope, generation, workflow_name, workflow_version, end_node, revision,
                     message_schema, message_version, codec_digest, payload_digest, payload, recorded_at, relay_state)
                SELECT s.svc, s.u1, s.tenant, s.scope, s.gen, s.wf_name, s.wf_ver, COALESCE(s.t1, ''), s.rev,
                       COALESCE(s.t2, ''), COALESCE(s.i1, 1), COALESCE(s.t3, ''), COALESCE(s.t4, ''), s.t5::jsonb, p_now, 0
                FROM unnest(v_kind, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_u1, v_int, v_t1, v_t2, v_t3, v_t4, v_t5)
                     AS s(kind, tenant, wf_name, wf_ver, scope, gen, rev, svc, u1, i1, t1, t2, t3, t4, t5)
                WHERE s.kind = 4
                ON CONFLICT (service_schema, emission_id) DO NOTHING;
            END IF;

            IF 5 = ANY(v_kind) THEN
                INSERT INTO bifrost_server.workflow_decision_failure
                    (run_id, revision, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                     reason, program_digest, node_key, input_kind, input_id, evidence, recorded_at)
                SELECT s.run_id, s.rev, s.svc, s.tenant, s.wf_name, s.wf_ver, s.scope, s.gen,
                       COALESCE(s.t1, ''), s.digest, COALESCE(s.t2, ''), COALESCE(s.i1, 0)::smallint, COALESCE(s.t3, ''),
                       NULLIF(s.t5, '')::jsonb, p_now
                FROM unnest(v_kind, v_run, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_digest, v_int, v_t1, v_t2, v_t3, v_t5)
                     AS s(kind, run_id, tenant, wf_name, wf_ver, scope, gen, rev, svc, digest, i1, t1, t2, t3, t5)
                WHERE s.kind = 5
                ON CONFLICT (run_id, revision) DO NOTHING;
            END IF;

            IF 7 = ANY(v_kind) THEN
                WITH consumed_signals AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_signal AS ws
                    SET consumed = true,
                        consumed_revision = s.rev,
                        consumed_at = p_now
                    FROM unnest(v_kind, v_tenant, v_name, v_ver, v_scope, v_rev, v_t1, v_t2)
                         AS s(kind, tenant, wf_name, wf_ver, scope, rev, signal_name, dedup_id)
                    WHERE s.kind = 7
                      AND ws.tenant = s.tenant
                      AND ws.workflow_name = s.wf_name
                      AND ws.workflow_version = s.wf_ver
                      AND ws.scope = s.scope
                      AND ws.signal_name = s.signal_name
                      AND ws.deduplication_id = s.dedup_id
                      AND NOT ws.consumed
                    RETURNING ws.tenant, ws.workflow_name, ws.workflow_version, ws.scope,
                              ws.signal_name, ws.deduplication_id, ws.payload_schema, ws.actor
                ),
                folded_waits AS MATERIALIZED (
                    SELECT s.run_id, s.svc, s.tenant, s.wf_name, s.wf_ver, s.scope, s.rev, s.gen,
                           s.u1 AS cursor_id, s.u2 AS successor_inv,
                           s.t1 AS signal_name, s.t2 AS dedup_id,
                           s.t3 AS wait_node, s.t4 AS wait_state, s.t5 AS wait_loops
                    FROM unnest(v_kind, v_run, v_schema, v_tenant, v_name, v_ver, v_scope, v_rev, v_gen, v_u1, v_u2, v_t1, v_t2, v_t3, v_t4, v_t5)
                         AS s(kind, run_id, svc, tenant, wf_name, wf_ver, scope, rev, gen, u1, u2, t1, t2, t3, t4, t5)
                    WHERE s.kind = 7
                      AND COALESCE(s.t3, '') <> ''
                ),
                shifted_cp AS (
                    UPDATE bifrost_server.workflow_checkpoint AS wc
                    SET revision = fw.rev + 1
                    FROM folded_waits AS fw
                    WHERE wc.run_id = fw.run_id
                      AND wc.revision = fw.rev
                    RETURNING wc.run_id, wc.state_envelope, wc.loop_iterations
                ),
                inserted_wait_cp AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT fw.run_id, fw.rev, fw.gen, fw.wait_node, NULL,
                           COALESCE(NULLIF(fw.wait_state, '')::jsonb, sc.state_envelope),
                           COALESCE(NULLIF(fw.wait_loops, '')::jsonb, sc.loop_iterations),
                           NULL, p_now
                    FROM folded_waits AS fw
                    JOIN shifted_cp AS sc ON sc.run_id = fw.run_id
                    ON CONFLICT (run_id, revision) DO NOTHING
                ),
                inserted_wait_cursor AS (
                    INSERT INTO bifrost_server.workflow_signal_cursor
                        (cursor_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                         node_key, signal_name, payload_schema, opened_at, timeout_at, wake_token, status, delivery_id, actor, resolved_at, successor_invocation)
                    SELECT COALESCE(fw.cursor_id, gen_random_uuid()), COALESCE(fw.svc, ''),
                           fw.tenant, fw.wf_name, fw.wf_ver, fw.scope, fw.gen, fw.rev,
                           fw.wait_node, COALESCE(fw.signal_name, ''), COALESCE(cs.payload_schema, ''),
                           p_now, NULL, NULL, 'Signaled', fw.dedup_id, cs.actor, p_now, fw.successor_inv
                    FROM folded_waits AS fw
                    JOIN shifted_cp AS sc ON sc.run_id = fw.run_id
                    LEFT JOIN consumed_signals AS cs
                      ON cs.tenant = fw.tenant
                     AND cs.workflow_name = fw.wf_name
                     AND cs.workflow_version = fw.wf_ver
                     AND cs.scope = fw.scope
                     AND cs.signal_name = fw.signal_name
                     AND cs.deduplication_id = fw.dedup_id
                    ON CONFLICT (cursor_id) DO NOTHING
                )
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = fw.rev + 1
                FROM folded_waits AS fw
                JOIN shifted_cp AS sc ON sc.run_id = fw.run_id
                WHERE wr.run_id = fw.run_id
                  AND wr.revision = fw.rev;
            END IF;
        END
        $kernel$;
        """;

    /// <inheritdoc/>
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(WriteAttemptStepMemosBatchV1);
        migrationBuilder.Sql(DeliverSignalsBatchV1);
        migrationBuilder.Sql(KernelSideRecordsWithSignalFold);
    }

    /// <inheritdoc/>
    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("DROP FUNCTION IF EXISTS bifrost_server.write_attempt_step_memos_batch_v1(integer[], text[], uuid[], bigint[], uuid[], uuid[], text[], text[], text[], text[]);");
        migrationBuilder.Sql("DROP FUNCTION IF EXISTS bifrost_server.deliver_signals_batch_v1(text, integer[], text[], text[], integer[], text[], bigint[], text[], text[], text[], text[], text[], text[], text[], boolean[], boolean, boolean, text, bigint, text[], text[]);");
    }
}
