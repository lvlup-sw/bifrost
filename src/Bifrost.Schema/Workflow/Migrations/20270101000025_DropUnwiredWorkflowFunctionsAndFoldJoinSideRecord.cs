// =============================================================================
// <copyright file="20270101000025_DropUnwiredWorkflowFunctionsAndFoldJoinSideRecord.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Drops unreachable <c>bifrost_server</c> SQL functions (<c>renew_leases_v1</c>,
/// <c>lock_children_parents_v1</c>, <c>deliver_signals_and_claim_batch_v1</c>,
/// <c>record_approvals_and_claim_batch_v1</c>, and <c>commit_lane_batch_v1</c>) and adds
/// side-record kind <c>8</c> (<c>FoldedJoinBarrier</c>) to <c>kernel_side_records_v1</c>
/// for inline single-pool parallel join completion (<c>U-23</c>, <c>PG017</c>).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20270101000025_DropUnwiredWorkflowFunctionsAndFoldJoinSideRecord")]
internal sealed class DropUnwiredWorkflowFunctionsAndFoldJoinSideRecord : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string DropUnwiredFunctionsSql = """
        DROP FUNCTION IF EXISTS bifrost_server.renew_leases_v1(text[], text[], integer[], text[], uuid[], uuid[], interval, boolean, boolean, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.lock_children_parents_v1(integer[], text[], text[], integer[], text[], uuid[]);
        DROP FUNCTION IF EXISTS bifrost_server.deliver_signals_and_claim_batch_v1(text, text, integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], uuid[], uuid[], uuid[], boolean[], interval, integer, integer, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.record_approvals_and_claim_batch_v1(text, integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], uuid[], uuid[], uuid[], boolean[], interval, integer, integer, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.commit_lane_batch_v1(text, bigint, uuid[], integer[], bytea[], smallint[], text[], jsonb[], text);
        """;

    private const string KernelSideRecordsV1 = """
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
            v_fold record;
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
                           COALESCE(NULLIF(fw.wait_state, ''), sc.state_envelope),
                           COALESCE(NULLIF(fw.wait_loops, ''), sc.loop_iterations),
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

            IF 8 = ANY(v_kind) THEN
                FOR v_fold IN
                    SELECT s.run_id, s.tenant, s.wf_name, s.wf_ver, s.scope, s.gen, GREATEST(0, s.rev - 1) AS prev_rev, s.u1 AS barrier_id
                    FROM unnest(v_idx, v_kind, v_run, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_u1)
                         AS s(idx, kind, run_id, tenant, wf_name, wf_ver, scope, gen, rev, u1)
                    WHERE s.kind = 8
                    ORDER BY s.idx
                LOOP
                    PERFORM bifrost_server.stamp_settlements_v1(v_fold.run_id, v_fold.prev_rev);
                    UPDATE bifrost_server.workflow_join_barrier AS jb
                    SET joined = true,
                        joined_at = p_now,
                        history_rev = v_fold.prev_rev,
                        history_key = nextval('bifrost_server.workflow_history_key')
                    WHERE jb.barrier_id = v_fold.barrier_id
                      AND NOT jb.joined;
                    PERFORM bifrost_server.close_visits_v1(v_fold.tenant, v_fold.wf_name, v_fold.wf_ver, v_fold.scope, v_fold.gen, p_now);
                END LOOP;
            END IF;
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(DropUnwiredFunctionsSql);
        migrationBuilder.Sql(KernelSideRecordsV1);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
