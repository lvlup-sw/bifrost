// =============================================================================
// <copyright file="20261204000005_KernelSignalsAndApprovals.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Kernelizes <c>NodeKind.Signal</c> and <c>NodeKind.Approval</c> in <c>bifrost_server</c> (#593 Layer 3):
/// extends <c>workflow_signal</c> with schema, SHA-256 conflict metadata, and a partial FIFO index, adds
/// <c>workflow_signal_cursor</c> and <c>workflow_approval</c>, and creates <c>park_or_consume_signal_v1</c>,
/// <c>deliver_signal_v1</c>, <c>open_approval_v1</c>, <c>decide_approval_v1</c>, and <c>claim_due_waits_v1</c>.
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261204000005_KernelSignalsAndApprovals")]
internal sealed class KernelSignalsAndApprovals : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string SignalsAndApprovalsTables = """
        ALTER TABLE bifrost_server.workflow_signal
            ADD COLUMN service_schema text COLLATE "C" NOT NULL DEFAULT '',
            ADD COLUMN payload_schema text COLLATE "C" NOT NULL DEFAULT '',
            ADD COLUMN payload_sha256 text COLLATE "C" NOT NULL DEFAULT '',
            ADD COLUMN actor text COLLATE "C" NULL,
            ADD COLUMN consumed_revision integer NULL,
            ADD COLUMN cursor_id uuid NULL,
            ADD COLUMN consumed_at timestamptz NULL,
            ADD COLUMN delivery_id text COLLATE "C" NULL;

        CREATE INDEX workflow_signal_fifo_idx
            ON bifrost_server.workflow_signal (tenant, workflow_name, workflow_version, scope, signal_name, signal_sequence)
            WHERE NOT consumed;

        CREATE TABLE bifrost_server.workflow_signal_cursor (
            cursor_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            revision integer NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            signal_name text COLLATE "C" NOT NULL,
            payload_schema text COLLATE "C" NOT NULL,
            opened_at timestamptz NOT NULL,
            timeout_at timestamptz NULL,
            wake_token uuid NULL,
            status text COLLATE "C" NOT NULL DEFAULT 'Pending',
            delivery_id text COLLATE "C" NULL,
            actor text COLLATE "C" NULL,
            resolved_at timestamptz NULL,
            successor_invocation uuid NULL
        );

        CREATE INDEX workflow_signal_cursor_run_idx
            ON bifrost_server.workflow_signal_cursor (tenant, workflow_name, workflow_version, scope, generation, revision);

        CREATE TABLE bifrost_server.workflow_approval (
            approval_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            revision integer NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            required_grant text COLLATE "C" NOT NULL DEFAULT '',
            prompt text COLLATE "C" NULL,
            status text COLLATE "C" NOT NULL DEFAULT 'Pending',
            decision_id uuid NULL,
            actor text COLLATE "C" NULL,
            reason text COLLATE "C" NULL,
            wake_token uuid NULL,
            opened_at timestamptz NOT NULL,
            timeout_at timestamptz NULL,
            decided_at timestamptz NULL,
            successor_invocation uuid NULL,
            UNIQUE (tenant, workflow_name, workflow_version, scope, generation, revision)
        );

        -- Index only the recovery marker. Indexing status, updated_at or revision would
        -- prevent PostgreSQL from using HOT updates for ordinary dispatch handoffs.
        ALTER TABLE bifrost_server.workflow_run ADD COLUMN wait_recovery_due timestamptz;
        CREATE INDEX workflow_wait_registration_idx ON bifrost_server.workflow_run (wait_recovery_due)
            WHERE wait_recovery_due IS NOT NULL;

        CREATE FUNCTION bifrost_server.schedule_wait_registration() RETURNS trigger
        LANGUAGE plpgsql AS $registration$
        BEGIN
            NEW.wait_recovery_due := CASE WHEN NEW.status = 'Waiting' THEN clock_timestamp() END;
            RETURN NEW;
        END
        $registration$;
        CREATE TRIGGER schedule_wait_registration
            BEFORE INSERT OR UPDATE OF revision, generation, status ON bifrost_server.workflow_run
            FOR EACH ROW WHEN (NEW.service_schema = '' AND (NEW.status = 'Waiting' OR NEW.wait_recovery_due IS NOT NULL))
            EXECUTE FUNCTION bifrost_server.schedule_wait_registration();

        CREATE INDEX workflow_approval_pending_idx
            ON bifrost_server.workflow_approval (service_schema, tenant, opened_at DESC)
            WHERE status = 'Pending';

        CREATE INDEX workflow_approval_recent_idx
            ON bifrost_server.workflow_approval (service_schema, tenant, opened_at DESC);
        """;

    private const string AdvanceWaitingRunV1Update = """
        DROP FUNCTION bifrost_server.advance_waiting_run_v1(text, text, integer, text, bigint, integer, text, text, text, text, text, text, text, uuid, timestamptz, boolean, boolean, uuid, uuid, integer, integer, integer, integer, interval, text, boolean);

        CREATE FUNCTION bifrost_server.advance_waiting_run_v1(
            text,
            text,
            integer,
            text,
            bigint,
            integer,
            text,
            text,
            text,
            text,
            text,
            text,
            text,
            uuid,
            timestamptz,
            boolean,
            boolean,
            uuid,
            uuid,
            integer,
            integer,
            integer,
            integer,
            interval,
            text DEFAULT 'fifo:1',
            boolean DEFAULT false,
            smallint DEFAULT 2)
        RETURNS TABLE (o_applied boolean, o_admitted boolean, o_taken_at timestamptz, o_expires_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_tid tid;
            v_run_id uuid;
            v_now timestamptz := clock_timestamp();
            v_admit boolean := false;
            v_pool_room integer := 0;
            v_tenant_open integer := 0;
            v_expires timestamptz := NULL;
        BEGIN
            IF $7 = 'Running' AND $8 <> '' AND $16 AND $17 THEN
                PERFORM 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = $13
                FOR NO KEY UPDATE;
            END IF;

            SELECT wr0.ctid, wr0.run_id
            INTO v_tid, v_run_id
            FROM bifrost_server.workflow_run AS wr0
            WHERE wr0.tenant = $1
              AND wr0.workflow_name = $2
              AND wr0.workflow_version = $3
              AND wr0.scope >= $4
              AND wr0.scope <= $4
              AND wr0.generation = $5
              AND wr0.revision = $6
              AND wr0.status = 'Waiting'
              AND wr0.lease_id IS NULL
              AND (NOT $26 OR EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr0.tenant
                    AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                    AND g.generation = $5))
            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            IF v_tid IS NULL THEN
                RETURN QUERY SELECT false, false, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            v_now := clock_timestamp();

            IF $7 = 'Running' AND $8 <> '' AND $16 AND $17 THEN
                SELECT greatest(0, $22::integer - (p.active_count + (
                    SELECT count(*)::int FROM (
                        SELECT 1 FROM bifrost_allocation.open_work AS oi
                        WHERE oi.pool = $13::text
                        LIMIT $22::integer
                    ) AS po
                )))
                INTO v_pool_room
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = $13::text
                  AND p.workflow_capacity = $20::integer
                  AND p.workflow_tenant_capacity = $21::integer
                  AND COALESCE(p.virtual_policy, '') = COALESCE($25::text, '')
                  AND p.relaxed_version = 0
                  AND coalesce(p.fairness_pending, 0) = 0
                  AND coalesce(p.fairness_concurrency, 0) = 0
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $13::text)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $13::text AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $13::text AND wq.not_before IS NOT NULL AND wq.not_before <= v_now AND wq.queue_kind IN (0, 1, 3));

                v_pool_room := COALESCE(v_pool_room, 0);
                IF v_pool_room > 0 THEN
                    IF $23 < $22 THEN
                        SELECT coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $13::text AND pta.tenant = $1), 0)
                               + (SELECT count(*)::int FROM (
                                   SELECT 1 FROM bifrost_allocation.open_work AS ti
                                   WHERE ti.pool = $13::text AND ti.tenant = $1
                                     AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= v_now)
                                   LIMIT $23::integer) AS trows)
                        INTO v_tenant_open;
                    END IF;

                    IF v_tenant_open < $23 THEN
                        v_admit := true;
                        v_expires := v_now + $24;
                    END IF;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = $6 + 1,
                status = $7,
                current_node = NULLIF($8, ''),
                current_effect_scope = CASE WHEN $8 <> '' THEN NULLIF($9, '') END,
                staged_dispatch = NULLIF($12, '')::jsonb,
                active_work_id = CASE WHEN v_admit THEN $18 END,
                lease_id = CASE WHEN v_admit THEN $19 END,
                lease_expires_at = v_expires,
                attempt = 0,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (
                v_run_id,
                $6 + 1,
                $5,
                NULLIF($8, ''),
                CASE WHEN $8 <> '' THEN NULLIF($9, '') END,
                $10::jsonb,
                CASE WHEN $11 = '{}' THEN '{}'::jsonb ELSE $11::jsonb END,
                NULLIF($12, '')::jsonb,
                v_now);

            IF v_admit THEN
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = $1
                  AND wq.workflow_name = $2
                  AND wq.workflow_version = $3
                  AND wq.scope = $4;

                INSERT INTO bifrost_server.workflow_slot
                    (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                VALUES ($1, $18, $14, $13, $2, $3, $4, v_now);

                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + 1
                WHERE p.pool = $13;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES ($13, $1, 1)
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
            ELSIF $7 = 'Running' AND $8 <> '' AND $16 THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($13, $1, $2, $3, $4, $14, v_now, NULL, 3)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = NULL,
                    queue_kind = 3;
            ELSIF $7 = 'Waiting' AND $15 IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($13, $1, $2, $3, $4, $14, v_now, $15, $27)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = EXCLUDED.queue_kind;
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = $1
                  AND wq.workflow_name = $2
                  AND wq.workflow_version = $3
                  AND wq.scope = $4;
            END IF;

            RETURN QUERY SELECT true, v_admit, CASE WHEN v_admit THEN v_now END, v_expires;
        END
        $kernel$;
        """;

    private const string ParkOrConsumeSignal = """
        CREATE FUNCTION bifrost_server.park_or_consume_signal_v1(
            text,
            text,
            text,
            integer,
            text,
            bigint,
            integer,
            uuid,
            uuid,
            uuid,
            text,
            text,
            text,
            text,
            text,
            text,
            text,
            timestamptz,
            uuid,
            boolean DEFAULT true)
        RETURNS TABLE (o_outcome smallint, o_dedup_id text, o_delivery_id text, o_payload_text text, o_actor text, o_recorded_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_tid tid;
            v_run_id uuid;
            v_now timestamptz;
            v_expiry timestamptz;
            v_sig_dedup text;
            v_sig_delivery text;
            v_sig_payload text;
            v_sig_actor text;
            v_slot_pool text;
        BEGIN
            SELECT wr0.ctid, wr0.run_id, wr0.lease_expires_at
            INTO v_tid, v_run_id, v_expiry
            FROM bifrost_server.workflow_run AS wr0
            WHERE wr0.tenant = $2
              AND wr0.workflow_name = $3
              AND wr0.workflow_version = $4
              AND wr0.scope >= $5
              AND wr0.scope <= $5
              AND wr0.generation = $6
              AND wr0.revision = $7
              AND (
                  ($8 <> '00000000-0000-0000-0000-000000000000'::uuid
                   AND wr0.status = 'Running'
                   AND wr0.active_work_id = $8
                   AND wr0.lease_id = $9
                   AND wr0.lease_expires_at IS NOT NULL)
                  OR
                  ($8 = '00000000-0000-0000-0000-000000000000'::uuid
                   AND wr0.lease_id IS NULL
                   AND wr0.status IN ('Running', 'Waiting'))
              )
              AND (NOT $20 OR EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr0.tenant
                    AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                    AND g.generation = $6))
            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();
            IF v_tid IS NULL OR ($8 <> '00000000-0000-0000-0000-000000000000'::uuid AND v_expiry <= v_now) THEN
                RETURN QUERY SELECT 0::smallint, NULL::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT s.deduplication_id, COALESCE(s.delivery_id, s.deduplication_id), s.payload::text, s.actor
            INTO v_sig_dedup, v_sig_delivery, v_sig_payload, v_sig_actor
            FROM bifrost_server.workflow_signal AS s
            WHERE s.tenant = $2
              AND s.workflow_name = $3
              AND s.workflow_version = $4
              AND s.scope = $5
              AND s.signal_name = $12
              AND NOT s.consumed
              AND (s.payload_schema = '' OR $13 = '' OR s.payload_schema = $13)
              AND (s.awakeable_generation IS NULL OR s.awakeable_generation = $6)
            ORDER BY s.signal_sequence ASC
            LIMIT 1
            FOR UPDATE;

            IF v_sig_dedup IS NOT NULL THEN
                UPDATE bifrost_server.workflow_signal AS s
                SET consumed = true,
                    consumed_revision = $7 + 1,
                    cursor_id = $10,
                    consumed_at = v_now
                WHERE s.tenant = $2
                  AND s.workflow_name = $3
                  AND s.workflow_version = $4
                  AND s.scope = $5
                  AND s.deduplication_id = v_sig_dedup;

                INSERT INTO bifrost_server.workflow_signal_cursor
                    (cursor_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                     node_key, signal_name, payload_schema, opened_at, timeout_at, wake_token, status, delivery_id, actor, resolved_at)
                VALUES
                    ($10, $1, $2, $3, $4, $5, $6, $7 + 1,
                     $11, $12, $13, v_now, NULL, NULL, 'Signaled', v_sig_delivery, v_sig_actor, v_now);

                RETURN QUERY SELECT 1::smallint, v_sig_dedup, v_sig_delivery, v_sig_payload, v_sig_actor, v_now;
                RETURN;
            END IF;

            IF $8 <> '00000000-0000-0000-0000-000000000000'::uuid THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = $2
                  AND s.work_id = $8
                RETURNING s.pool INTO v_slot_pool;

                IF v_slot_pool IS NOT NULL THEN
                    UPDATE bifrost_allocation.pool AS p
                    SET active_count = greatest(0, p.active_count - 1)
                    WHERE p.pool = v_slot_pool;

                    UPDATE bifrost_allocation.pool_tenant_active AS pta
                    SET active_count = greatest(0, pta.active_count - 1)
                    WHERE pta.pool = v_slot_pool
                      AND pta.tenant = $2;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = $7 + 1,
                status = 'Waiting',
                current_node = $11,
                current_effect_scope = replace($10::text, '-', ''),
                staged_dispatch = NULLIF($16, '')::jsonb,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES
                (v_run_id, $7 + 1, $6, $11, replace($10::text, '-', ''), $14::jsonb,
                 CASE WHEN $15 = '{}' THEN '{}'::jsonb ELSE $15::jsonb END,
                 NULLIF($16, '')::jsonb, v_now);

            INSERT INTO bifrost_server.workflow_signal_cursor
                (cursor_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                 node_key, signal_name, payload_schema, opened_at, timeout_at, wake_token, status)
            VALUES
                ($10, $1, $2, $3, $4, $5, $6, $7 + 1,
                 $11, $12, $13, v_now, $18, $19, 'Pending');

            IF $18 IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($17, $2, $3, $4, $5, $10, v_now, $18, 4)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 4;
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = $2
                  AND wq.workflow_name = $3
                  AND wq.workflow_version = $4
                  AND wq.scope = $5;
            END IF;

            RETURN QUERY SELECT 2::smallint, NULL::text, NULL::text, NULL::text, NULL::text, v_now;
        END
        $kernel$;
        """;

    private const string DeliverSignal = """
        CREATE FUNCTION bifrost_server.deliver_signal_v1(
            text,
            text,
            text,
            integer,
            text,
            bigint,
            text,
            text,
            text,
            text,
            boolean DEFAULT true)
        RETURNS TABLE (
            o_status smallint,
            o_cursor_id uuid,
            o_revision integer,
            o_current_node text,
            o_state_text text,
            o_loops_text text,
            o_origin_text text,
            o_deployment_id text,
            o_graph_digest text,
            o_now timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_active_gen bigint;
            v_existing_schema text;
            v_existing_sha text;
            v_existing_cursor uuid;
            v_run_id uuid;
            v_run_gen bigint;
            v_run_rev integer;
            v_run_status text;
            v_run_node text;
            v_run_origin text;
            v_dep_id text;
            v_graph text;
            v_state text;
            v_loops text;
            v_active_cursor uuid;
            v_now timestamptz;
        BEGIN
            IF $11 THEN
                SELECT g.generation
                INTO v_active_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = $2
                  AND g.scope = CASE WHEN $1 = '' THEN ('wf:' || $3 || '@' || $4::text || ':' || $5) COLLATE "C" ELSE $5 END
                FOR UPDATE;
            END IF;

            v_now := clock_timestamp();

            SELECT s.payload_schema, s.payload_sha256, s.cursor_id
            INTO v_existing_schema, v_existing_sha, v_existing_cursor
            FROM bifrost_server.workflow_signal AS s
            WHERE s.tenant = $2
              AND s.workflow_name = $3
              AND s.workflow_version = $4
              AND s.scope = $5
              AND s.deduplication_id = $7;

            IF FOUND THEN
                IF (v_existing_schema <> '' AND $9 <> '' AND v_existing_schema <> $9)
                   OR (v_existing_sha <> '' AND $10 <> '' AND v_existing_sha <> $10) THEN
                    RETURN QUERY SELECT (-1)::smallint, NULL::uuid, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, v_now;
                    RETURN;
                END IF;

                RETURN QUERY SELECT 3::smallint, v_existing_cursor, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, v_now;
                RETURN;
            END IF;

            IF $11 AND (v_active_gen IS NULL OR v_active_gen <> $6) THEN
                RETURN QUERY SELECT 4::smallint, NULL::uuid, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, v_now;
                RETURN;
            END IF;

            SELECT wr0.run_id, wr0.generation, wr0.revision, wr0.status, wr0.current_node,
                   wr0.run_origin::text, wr0.deployment_id, wr0.graph_digest
            INTO v_run_id, v_run_gen, v_run_rev, v_run_status, v_run_node,
                 v_run_origin, v_dep_id, v_graph
            FROM bifrost_server.workflow_run AS wr0
            WHERE wr0.tenant = $2
              AND wr0.workflow_name = $3
              AND wr0.workflow_version = $4
              AND wr0.scope >= $5
              AND wr0.scope <= $5
            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            IF v_run_id IS NULL
               OR v_run_gen <> $6
               OR v_run_status NOT IN ('Running', 'Waiting', 'Paused')
               OR v_run_node IS NULL THEN
                RETURN QUERY SELECT 4::smallint, NULL::uuid, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, v_now;
                RETURN;
            END IF;

            SELECT COALESCE(wc.state_envelope::text, '{}'), COALESCE(wc.loop_iterations::text, '{}')
            INTO v_state, v_loops
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = v_run_id
            ORDER BY wc.revision DESC
            LIMIT 1;

            v_state := COALESCE(v_state, '{}');
            v_loops := COALESCE(v_loops, '{}');

            IF v_run_status = 'Waiting' THEN
                SELECT sc.cursor_id
                INTO v_active_cursor
                FROM bifrost_server.workflow_signal_cursor AS sc
                WHERE sc.tenant = $2
                  AND sc.workflow_name = $3
                  AND sc.workflow_version = $4
                  AND sc.scope = $5
                  AND sc.generation = $6
                  AND sc.revision = v_run_rev
                  AND sc.node_key = v_run_node
                  AND sc.signal_name = $8
                  AND (sc.payload_schema = '' OR $9 = '' OR sc.payload_schema = $9)
                  AND sc.status = 'Pending'
                  AND (sc.timeout_at IS NULL OR v_now < sc.timeout_at)
                ORDER BY sc.opened_at DESC
                LIMIT 1
                FOR UPDATE;

                IF v_active_cursor IS NOT NULL THEN
                    RETURN QUERY SELECT 1::smallint, v_active_cursor, v_run_rev, v_run_node, v_state, v_loops, v_run_origin, v_dep_id, v_graph, v_now;
                    RETURN;
                END IF;
            END IF;

            RETURN QUERY SELECT 2::smallint, NULL::uuid, v_run_rev, v_run_node, v_state, v_loops, v_run_origin, v_dep_id, v_graph, v_now;
        END
        $kernel$;
        """;

    private const string OpenApproval = """
        CREATE FUNCTION bifrost_server.open_approval_v1(
            text,
            text,
            text,
            integer,
            text,
            bigint,
            integer,
            uuid,
            uuid,
            uuid,
            text,
            text,
            text,
            text,
            text,
            text,
            text,
            timestamptz,
            uuid,
            boolean DEFAULT true)
        RETURNS boolean
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_tid tid;
            v_run_id uuid;
            v_now timestamptz;
            v_expiry timestamptz;
            v_slot_pool text;
        BEGIN
            SELECT wr0.ctid, wr0.run_id, wr0.lease_expires_at
            INTO v_tid, v_run_id, v_expiry
            FROM bifrost_server.workflow_run AS wr0
            WHERE wr0.tenant = $2
              AND wr0.workflow_name = $3
              AND wr0.workflow_version = $4
              AND wr0.scope >= $5
              AND wr0.scope <= $5
              AND wr0.generation = $6
              AND wr0.revision = $7
              AND (
                  ($8 <> '00000000-0000-0000-0000-000000000000'::uuid
                   AND wr0.status = 'Running'
                   AND wr0.active_work_id = $8
                   AND wr0.lease_id = $9
                   AND wr0.lease_expires_at IS NOT NULL)
                  OR
                  ($8 = '00000000-0000-0000-0000-000000000000'::uuid
                   AND wr0.lease_id IS NULL
                   AND wr0.status IN ('Running', 'Waiting'))
              )
              AND (NOT $20 OR EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr0.tenant
                    AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                    AND g.generation = $6))
            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();
            IF v_tid IS NULL OR ($8 <> '00000000-0000-0000-0000-000000000000'::uuid AND v_expiry <= v_now) THEN
                RETURN false;
            END IF;

            IF $8 <> '00000000-0000-0000-0000-000000000000'::uuid THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = $2
                  AND s.work_id = $8
                RETURNING s.pool INTO v_slot_pool;

                IF v_slot_pool IS NOT NULL THEN
                    UPDATE bifrost_allocation.pool AS p
                    SET active_count = greatest(0, p.active_count - 1)
                    WHERE p.pool = v_slot_pool;

                    UPDATE bifrost_allocation.pool_tenant_active AS pta
                    SET active_count = greatest(0, pta.active_count - 1)
                    WHERE pta.pool = v_slot_pool
                      AND pta.tenant = $2;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = $7 + 1,
                status = 'Waiting',
                current_node = $11,
                current_effect_scope = replace($10::text, '-', ''),
                staged_dispatch = NULLIF($16, '')::jsonb,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES
                (v_run_id, $7 + 1, $6, $11, replace($10::text, '-', ''), $14::jsonb,
                 CASE WHEN $15 = '{}' THEN '{}'::jsonb ELSE $15::jsonb END,
                 NULLIF($16, '')::jsonb, v_now);

            INSERT INTO bifrost_server.workflow_approval
                (approval_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                 node_key, required_grant, prompt, status, wake_token, opened_at, timeout_at)
            VALUES
                ($10, $1, $2, $3, $4, $5, $6, $7 + 1,
                 $11, $12, $13, 'Pending', $19, v_now, $18);

            IF $18 IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($17, $2, $3, $4, $5, $10, v_now, $18, 5)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 5;
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = $2
                  AND wq.workflow_name = $3
                  AND wq.workflow_version = $4
                  AND wq.scope = $5;
            END IF;

            RETURN true;
        END
        $kernel$;
        """;

    private const string DecideApproval = """
        CREATE FUNCTION bifrost_server.decide_approval_v1(
            uuid,
            text,
            text,
            integer,
            text,
            bigint,
            text,
            uuid,
            text,
            text[],
            uuid,
            boolean DEFAULT true)
        RETURNS TABLE (
            o_status smallint,
            o_revision integer,
            o_node_key text,
            o_state_text text,
            o_loops_text text,
            o_origin_text text,
            o_deployment_id text,
            o_graph_digest text,
            o_saved_status text,
            o_saved_decision_id uuid,
            o_saved_actor text,
            o_opened_at timestamptz,
            o_timeout_at timestamptz,
            o_saved_wake_token uuid,
            o_decided_at timestamptz,
            o_successor_inv uuid)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_active_gen bigint;
            v_now timestamptz;
            v_wa_schema text;
            v_wa_tenant text;
            v_wa_wf_name text;
            v_wa_wf_ver integer;
            v_wa_scope text;
            v_wa_gen bigint;
            v_wa_rev integer;
            v_wa_node text;
            v_wa_grant text;
            v_wa_status text;
            v_wa_decision uuid;
            v_wa_actor text;
            v_wa_wake uuid;
            v_wa_opened timestamptz;
            v_wa_timeout timestamptz;
            v_wa_decided timestamptz;
            v_wa_succ uuid;
            v_run_id uuid;
            v_run_gen bigint;
            v_run_rev integer;
            v_run_status text;
            v_run_node text;
            v_run_origin text;
            v_dep_id text;
            v_graph text;
            v_state text;
            v_loops text;
        BEGIN
            IF $12 THEN
                SELECT g.generation
                INTO v_active_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = $2
                  AND g.scope = $5
                FOR UPDATE;
            END IF;

            v_now := clock_timestamp();

            SELECT wa.service_schema, wa.tenant, wa.workflow_name, wa.workflow_version, wa.scope,
                   wa.generation, wa.revision, wa.node_key, wa.required_grant, wa.status,
                   wa.decision_id, wa.actor, wa.wake_token, wa.opened_at, wa.timeout_at,
                   wa.decided_at, wa.successor_invocation
            INTO v_wa_schema, v_wa_tenant, v_wa_wf_name, v_wa_wf_ver, v_wa_scope,
                 v_wa_gen, v_wa_rev, v_wa_node, v_wa_grant, v_wa_status,
                 v_wa_decision, v_wa_actor, v_wa_wake, v_wa_opened, v_wa_timeout,
                 v_wa_decided, v_wa_succ
            FROM bifrost_server.workflow_approval AS wa
            WHERE wa.approval_id = $1
            FOR UPDATE;

            IF NOT FOUND
               OR v_wa_tenant <> $2
               OR v_wa_wf_name <> $3
               OR v_wa_wf_ver <> $4
               OR v_wa_scope <> $5
               OR v_wa_gen <> $6 THEN
                RETURN QUERY SELECT 0::smallint, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                    NULL::text, NULL::uuid, NULL::text, NULL::timestamptz, NULL::timestamptz, NULL::uuid, NULL::timestamptz, NULL::uuid;
                RETURN;
            END IF;

            IF $7 IN ('Approved', 'Rejected') THEN
                IF v_wa_grant <> '' AND (COALESCE(cardinality($10), 0) = 0 OR NOT (v_wa_grant = ANY($10))) THEN
                    RETURN QUERY SELECT (-2)::smallint, 0, v_wa_node, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                        v_wa_status, v_wa_decision, v_wa_actor, v_wa_opened, v_wa_timeout, v_wa_wake, v_wa_decided, v_wa_succ;
                    RETURN;
                END IF;
            END IF;

            IF v_wa_status <> 'Pending' THEN
                IF $7 IN ('Approved', 'Rejected')
                   AND v_wa_decision = $8
                   AND (COALESCE(v_wa_actor, '') <> COALESCE($9, '') OR v_wa_status <> $7) THEN
                    RETURN QUERY SELECT (-1)::smallint, v_wa_rev, v_wa_node, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                        v_wa_status, v_wa_decision, v_wa_actor, v_wa_opened, v_wa_timeout, v_wa_wake, v_wa_decided, v_wa_succ;
                    RETURN;
                END IF;

                IF $7 IN ('Approved', 'Rejected') AND v_wa_decision = $8 THEN
                    SELECT wr0.run_id, wr0.generation, wr0.revision, wr0.status, wr0.current_node,
                           wr0.run_origin::text, wr0.deployment_id, wr0.graph_digest
                    INTO v_run_id, v_run_gen, v_run_rev, v_run_status, v_run_node,
                         v_run_origin, v_dep_id, v_graph
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = $2
                      AND wr0.workflow_name = $3
                      AND wr0.workflow_version = $4
                      AND wr0.scope >= $5
                      AND wr0.scope <= $5
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1;

                    IF v_run_id IS NOT NULL
                       AND v_run_gen = $6
                       AND v_run_rev = v_wa_rev
                       AND v_run_status = 'Waiting'
                       AND v_run_node = v_wa_node THEN
                        SELECT COALESCE(wc.state_envelope::text, '{}'), COALESCE(wc.loop_iterations::text, '{}')
                        INTO v_state, v_loops
                        FROM bifrost_server.workflow_checkpoint AS wc
                        WHERE wc.run_id = v_run_id
                        ORDER BY wc.revision DESC
                        LIMIT 1;

                        RETURN QUERY SELECT 2::smallint, v_run_rev, v_run_node, COALESCE(v_state, '{}'), COALESCE(v_loops, '{}'), v_run_origin, v_dep_id, v_graph,
                            v_wa_status, v_wa_decision, v_wa_actor, v_wa_opened, v_wa_timeout, v_wa_wake, v_wa_decided, v_wa_succ;
                        RETURN;
                    END IF;
                END IF;

                RETURN QUERY SELECT 2::smallint, v_wa_rev, v_wa_node, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                    v_wa_status, v_wa_decision, v_wa_actor, v_wa_opened, v_wa_timeout, v_wa_wake, v_wa_decided, v_wa_succ;
                RETURN;
            END IF;

            IF $12 AND (v_active_gen IS NULL OR v_active_gen <> $6) THEN
                RETURN QUERY SELECT 0::smallint, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                    NULL::text, NULL::uuid, NULL::text, NULL::timestamptz, NULL::timestamptz, NULL::uuid, NULL::timestamptz, NULL::uuid;
                RETURN;
            END IF;

            SELECT wr0.run_id, wr0.generation, wr0.revision, wr0.status, wr0.current_node,
                   wr0.run_origin::text, wr0.deployment_id, wr0.graph_digest
            INTO v_run_id, v_run_gen, v_run_rev, v_run_status, v_run_node,
                 v_run_origin, v_dep_id, v_graph
            FROM bifrost_server.workflow_run AS wr0
            WHERE wr0.tenant = $2
              AND wr0.workflow_name = $3
              AND wr0.workflow_version = $4
              AND wr0.scope >= $5
              AND wr0.scope <= $5
            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            IF v_run_id IS NULL
               OR v_run_gen <> $6
               OR v_run_rev <> v_wa_rev
               OR v_run_status <> 'Waiting'
               OR v_run_node <> v_wa_node THEN
                RETURN QUERY SELECT 0::smallint, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                    NULL::text, NULL::uuid, NULL::text, NULL::timestamptz, NULL::timestamptz, NULL::uuid, NULL::timestamptz, NULL::uuid;
                RETURN;
            END IF;

            IF $7 = 'TimedOut' THEN
                IF v_wa_timeout IS NULL OR ($11 IS NOT NULL AND v_wa_wake IS DISTINCT FROM $11) THEN
                    RETURN QUERY SELECT 0::smallint, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                        NULL::text, NULL::uuid, NULL::text, NULL::timestamptz, NULL::timestamptz, NULL::uuid, NULL::timestamptz, NULL::uuid;
                    RETURN;
                END IF;

                IF v_now < v_wa_timeout THEN
                    RETURN QUERY SELECT 3::smallint, v_wa_rev, v_wa_node, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                        v_wa_status, v_wa_decision, v_wa_actor, v_wa_opened, v_wa_timeout, v_wa_wake, v_wa_decided, v_wa_succ;
                    RETURN;
                END IF;
            ELSE
                IF v_wa_timeout IS NOT NULL AND v_now >= v_wa_timeout THEN
                    RETURN QUERY SELECT 0::smallint, 0, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
                        NULL::text, NULL::uuid, NULL::text, NULL::timestamptz, NULL::timestamptz, NULL::uuid, NULL::timestamptz, NULL::uuid;
                    RETURN;
                END IF;
            END IF;

            SELECT COALESCE(wc.state_envelope::text, '{}'), COALESCE(wc.loop_iterations::text, '{}')
            INTO v_state, v_loops
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = v_run_id
            ORDER BY wc.revision DESC
            LIMIT 1;

            v_state := COALESCE(v_state, '{}');
            v_loops := COALESCE(v_loops, '{}');

            UPDATE bifrost_server.workflow_approval AS wa
            SET status = $7,
                decision_id = COALESCE($8, $11, v_wa_wake),
                actor = $9,
                decided_at = v_now
            WHERE wa.approval_id = $1;

            RETURN QUERY SELECT 1::smallint, v_run_rev, v_run_node, v_state, v_loops, v_run_origin, v_dep_id, v_graph,
                $7, COALESCE($8, $11, v_wa_wake), $9, v_wa_opened, v_wa_timeout, v_wa_wake, v_now, NULL::uuid;
        END
        $kernel$;
        """;

    private const string ClaimDueWaits = """
        CREATE FUNCTION bifrost_server.claim_due_waits_v1(
            text,
            interval,
            integer,
            boolean DEFAULT false,
            text DEFAULT '')
        RETURNS TABLE (
            o_queue_kind smallint,
            o_tenant text,
            o_wf_name text,
            o_wf_ver integer,
            o_scope text,
            o_invocation_id uuid,
            o_deployment_id text,
            o_graph_digest text,
            o_generation bigint,
            o_revision integer,
            o_current_node text,
            o_effect_scope text,
            o_state_json text,
            o_loops_json text,
            o_staged_json text,
            o_origin_json text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            RETURN QUERY
            WITH timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            locked_queue AS MATERIALIZED (
                SELECT wq.queued_seq,
                       wq.queue_kind,
                       wq.tenant,
                       wq.workflow_name,
                       wq.workflow_version,
                       wq.scope,
                       wq.invocation_id
                FROM bifrost_server.workflow_queue AS wq
                CROSS JOIN timing AS t
                WHERE wq.pool = $1::text
                  AND wq.not_before IS NOT NULL
                  AND wq.not_before <= t.now
                  AND wq.queue_kind IN (2, 4, 5)
                  AND ($5 = '' OR EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = wq.tenant
                            AND wr0.workflow_name = wq.workflow_name
                            AND wr0.workflow_version = wq.workflow_version
                            AND wr0.scope >= wq.scope
                            AND wr0.scope <= wq.scope
                            AND wr0.service_schema = $5
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS matching_wait_schema))
                ORDER BY wq.not_before ASC, wq.queued_seq ASC
                LIMIT $3::integer
                FOR UPDATE SKIP LOCKED
            ),
            valid_waits AS MATERIALIZED (
                SELECT lq.queued_seq,
                       lq.queue_kind,
                       lq.tenant,
                       lq.workflow_name,
                       lq.workflow_version,
                       lq.scope,
                       lq.invocation_id,
                       wr.run_id,
                       wr.deployment_id,
                       wr.graph_digest,
                       wr.generation,
                       wr.revision,
                       wr.current_node,
                       wr.current_effect_scope,
                       wr.staged_dispatch::text AS staged_text,
                       wr.run_origin::text AS origin_text
                FROM (
                    SELECT *
                    FROM locked_queue
                    ORDER BY tenant COLLATE "C", workflow_name COLLATE "C", workflow_version, scope COLLATE "C"
                    OFFSET 0
                ) AS lq
                CROSS JOIN LATERAL (
                    SELECT wr0.*
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = lq.tenant
                      AND wr0.workflow_name = lq.workflow_name
                      AND wr0.workflow_version = lq.workflow_version
                      AND wr0.scope >= lq.scope
                      AND wr0.scope <= lq.scope
                      AND wr0.status = 'Waiting'
                      AND wr0.lease_id IS NULL
                      AND wr0.current_node IS NOT NULL
                      AND ($5 = '' OR wr0.service_schema = $5)
                      AND (NOT $4 OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr0.tenant
                            AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                            AND g.generation = wr0.generation))
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                ) AS wr
            ),
            dropped_stale AS MATERIALIZED (
                DELETE FROM bifrost_server.workflow_queue AS dq
                USING locked_queue AS lq
                WHERE dq.pool = $1::text
                  AND dq.queued_seq = lq.queued_seq
                  AND ($5 = '' OR EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = lq.tenant
                            AND wr0.workflow_name = lq.workflow_name
                            AND wr0.workflow_version = lq.workflow_version
                            AND wr0.scope >= lq.scope
                            AND wr0.scope <= lq.scope
                            AND wr0.service_schema = $5
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS owned))
                  AND NOT EXISTS (
                      SELECT 1
                      FROM valid_waits AS vw
                      WHERE vw.queued_seq = lq.queued_seq)
            ),
            leased_queue AS MATERIALIZED (
                UPDATE bifrost_server.workflow_queue AS uq
                SET not_before = t.now + $2::interval
                FROM valid_waits AS vw
                CROSS JOIN timing AS t
                WHERE uq.pool = $1::text
                  AND uq.queued_seq = vw.queued_seq
                RETURNING vw.queued_seq
            )
            SELECT vw.queue_kind,
                   vw.tenant,
                   vw.workflow_name,
                   vw.workflow_version,
                   vw.scope,
                   vw.invocation_id,
                   vw.deployment_id,
                   vw.graph_digest,
                   vw.generation,
                   vw.revision,
                   vw.current_node,
                   vw.current_effect_scope,
                   COALESCE(cp.state_envelope::text, '{}'),
                   COALESCE(cp.loop_iterations::text, '{}'),
                   vw.staged_text,
                   vw.origin_text
            FROM valid_waits AS vw
            JOIN leased_queue AS lsq ON lsq.queued_seq = vw.queued_seq
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = vw.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            ORDER BY vw.queued_seq ASC;
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(SignalsAndApprovalsTables);
        migrationBuilder.Sql(AdvanceWaitingRunV1Update);
        migrationBuilder.Sql(ParkOrConsumeSignal);
        migrationBuilder.Sql(DeliverSignal);
        migrationBuilder.Sql(OpenApproval);
        migrationBuilder.Sql(DecideApproval);
        migrationBuilder.Sql(ClaimDueWaits);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
