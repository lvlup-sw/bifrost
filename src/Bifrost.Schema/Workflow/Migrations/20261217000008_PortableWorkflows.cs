// =============================================================================
// <copyright file="20261217000008_PortableWorkflows.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds the storage and the SQL functions of portable workflows (v4.2.0): the program registry with its per-tenant
/// catalog epoch, the format of a pinned program on <c>workflow_run</c>, timer visits, arm outcome rows, decision
/// failures, the relay state of terminal messages, and the kernel protocol that commits every workflow transition.
/// </summary>
/// <remarks>
/// <para>
/// <b>Lock order.</b> Every kernel function takes its locks in this one order, and takes each kind of row in key order
/// (<c>COLLATE "C"</c> for text keys): the recovery epoch row (shared), the generation row, the run row
/// (<c>FOR NO KEY UPDATE</c>), the visit row (timer, signal cursor or approval), the signal row, the child link, child
/// wait or join barrier row, the queue row, the slot row, the allocator intent row, the pool row, the tenant count
/// row. Two exceptions exist. A claim function locks the pool row first, then takes queue rows and run rows with
/// <c>SKIP LOCKED</c>, so it never waits for a run while it holds a pool row. A registry function locks only the
/// catalog epoch row of its tenant, then the program, pointer, owner and adapter rows.
/// </para>
/// <para>
/// <b>Ownership protocol.</b> A function that checks a lease or a deadline locks first. Then it samples
/// <c>clock_timestamp()</c> one time, and it makes each time decision of the call from that sample. An expiry that is
/// equal to the sample is stale. A new expiry is the sample plus the duration that the caller gives. No function takes
/// the current time from its caller. A result that is not <c>Applied</c> writes nothing, with these stated exceptions:
/// a signal that is <c>Buffered</c> is stored, and <c>NotDue</c> can repair the queue row of the run.
/// </para>
/// <para>
/// <b>Result codes.</b> The functions that return <c>o_code</c> use one set: 1 Applied, 2 Duplicate,
/// 3 DecidedNotAdvanced, 4 Buffered, 5 WaitingForDecision, 6 Stale, 7 Busy, 8 Conflict, 9 Forbidden, 10 NotFound,
/// 11 Superseded, 12 Terminal, 13 Expired, 14 NotDue, 15 Invalid. A run is terminal when its status is
/// <c>Completed</c>, <c>Succeeded</c> (the name that the server host stores for a completed run), <c>Failed</c> or
/// <c>Cancelled</c>. Busy means that another session holds the run or
/// generation row: the caller sends the same item again, with no new read and no new decision. The registry
/// functions have their own codes, stated at each function.
/// </para>
/// <para>
/// <b>Wait mode.</b> A lane function takes its run rows with <c>SKIP LOCKED</c> and returns Busy for a locked run.
/// When <c>p_wait</c> is true, the function first locks its runs in key order and waits for them, so no item is
/// Busy. Use wait mode only for a call that no other tenant shares.
/// </para>
/// <para>
/// <b>Recovery epoch.</b> Each kernel write function has the optional arguments <c>p_recovery_installation</c> and
/// <c>p_recovery_epoch</c>. When the installation is given, the function calls <c>require_recovery_epoch_v1</c> before
/// its first write. If the epoch moved, that function raises SQLSTATE <c>BFR01</c>, so the call commits nothing. The
/// check adds no exchange.
/// </para>
/// <para>
/// <b>Side records.</b> A transition can carry rows that commit with it. The twelve <c>p_side_*</c> arrays hold one
/// record in each position: <c>p_side_ord</c> names the item, and <c>p_side_kind</c> selects the row.
/// Kind 1 is a compensation ledger entry (uuid1 invocation, uuid2 work, uuid3 fork, int arm index, big outcome
/// revision, text1 node, text2 effect id). Kind 2 settles a child (uuid1 call id, text1 outcome). Kind 3 settles a
/// fork arm (uuid1 barrier, int arm index, text1 outcome). Kind 4 is a terminal message (uuid1 emission id, int
/// message version, text1 end node, text2 message schema, text3 codec digest, text4 payload digest, text5 receipt
/// JSON). Kind 5 is a decision failure (int input kind, text1 reason, text2 node, text3 input identity, text5
/// evidence JSON). Kind 6 marks a ledger entry as rolled back (uuid1 the run of the entry, or null for the same run,
/// big step ordinal). Only the records of applied items are written. The statements run only when the call has a
/// record, so a call without records keeps its statement count.
/// </para>
/// <para>
/// <b>Queue kinds.</b> 0 start, 1 retry delay, 2 sleep, 3 continuation, 4 signal timeout, 5 approval timeout,
/// 6 run ready. A run-ready row is due at once and means: read this run, an input waits for it.
/// </para>
/// </remarks>
[DbContext(typeof(WorkflowContext))]
[Migration("20261217000008_PortableWorkflows")]
internal sealed class PortableWorkflows : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    /// <summary>The tables and columns of portable workflows.</summary>
    /// <remarks>
    /// <para>
    /// <c>workflow_run.format</c> is the format of the pinned program: 0 for a compiled catalog or a worker graph, 4 for a
    /// published program. It has no index, check, key or trigger, so a hand-off stays a HOT update.
    /// </para>
    /// <para>
    /// <c>workflow_timer</c> is the visit of a sleep. With <c>workflow_signal_cursor</c> and <c>workflow_approval</c> it makes
    /// the three visit tables. A visit owns its deadline, and the new <c>pool</c> column of each visit names the pool of the
    /// queue row. <c>workflow_arm_outcome</c> has one small row for each settled fork arm; the state of the arm stays in its
    /// last checkpoint. <c>workflow_decision_failure</c> keeps the evidence of a run in <c>ReviewRequired</c>.
    /// </para>
    /// <para>
    /// <c>workflow_emission_receipt.relay_state</c> is 0 for a message that the relay must send and 1 for a sent message.
    /// The default is 1, because a row that the kernel did not write is not a relay duty.
    /// </para>
    /// <para>
    /// <c>workflow_history_key</c> is the sequence of the history keys (cache 1, so the values increase in the order of the
    /// calls). A row that records an event that is not a checkpoint gets a key from it in the statement that writes the
    /// event, while the transaction holds the lock of the run whose history it is. The run lock is held until the commit, so
    /// a later transaction of the same run always gets a larger key. A row that a later transaction of the run can write
    /// also stores the revision of the run at that time (<c>history_rev</c>, <c>settle_rev</c>, <c>select_rev</c>), or uses
    /// the revision of its visit when the run is at that visit. A history reader orders by revision, then checkpoint before
    /// event, then key, so an event that commits later never sorts before an event that a reader saw. The value -1 marks a
    /// row that was written before this migration, and null marks a row that has no event yet. A child or arm that settles
    /// while another session holds its parent gets a null key, and the next wake of the parent gives it one
    /// (<c>stamp_settlements_v1</c>).
    /// </para>
    /// <para>
    /// <c>portable_program</c> holds exact bytes; a check refuses bytes whose SHA-256 is not the key. The pointer names the
    /// active program of one service. <c>portable_workflow_owner</c> lets one service use a workflow name: its primary key
    /// is the tenant and the name. <c>portable_schema_adapter</c> holds adapter bytes with the same digest check.
    /// </para>
    /// </remarks>
    private const string Tables = """
        ALTER TABLE bifrost_server.workflow_run
            ADD COLUMN format smallint NOT NULL DEFAULT 0;

        ALTER TABLE bifrost_server.workflow_signal
            ADD COLUMN disposition smallint NOT NULL DEFAULT 0,
            ADD COLUMN adapter_digest text COLLATE "C" NULL;

        ALTER TABLE bifrost_server.workflow_signal_cursor
            ADD COLUMN pool text COLLATE "C" NOT NULL DEFAULT '';

        ALTER TABLE bifrost_server.workflow_approval
            ADD COLUMN pool text COLLATE "C" NOT NULL DEFAULT '';

        ALTER TABLE bifrost_server.workflow_child_wait
            ADD COLUMN pool text COLLATE "C" NOT NULL DEFAULT '';

        ALTER TABLE bifrost_server.workflow_child_link
            ADD COLUMN parent_pool text COLLATE "C" NOT NULL DEFAULT '',
            ADD COLUMN final_revision integer NULL;

        ALTER TABLE bifrost_server.workflow_join_barrier
            ADD COLUMN pool text COLLATE "C" NOT NULL DEFAULT '';

        CREATE TABLE bifrost_server.workflow_timer (
            timer_id uuid PRIMARY KEY,
            wake_token uuid NOT NULL DEFAULT gen_random_uuid(),
            successor_invocation uuid NULL,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            revision integer NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            pool text COLLATE "C" NOT NULL DEFAULT '',
            due_at timestamptz NOT NULL,
            status text COLLATE "C" NOT NULL DEFAULT 'Pending',
            opened_at timestamptz NOT NULL,
            resolved_at timestamptz NULL,
            history_key bigint NULL
        );

        CREATE INDEX workflow_timer_run_idx
            ON bifrost_server.workflow_timer (tenant, workflow_name, workflow_version, scope, generation, revision);

        CREATE TABLE bifrost_server.workflow_arm_outcome (
            barrier_id uuid NOT NULL,
            arm_index integer NOT NULL,
            run_id uuid NOT NULL,
            outcome text COLLATE "C" NOT NULL,
            final_revision integer NOT NULL,
            settled_at timestamptz NOT NULL,
            history_rev integer NULL,
            history_key bigint NULL,
            PRIMARY KEY (barrier_id, arm_index)
        );

        CREATE TABLE bifrost_server.workflow_decision_failure (
            run_id uuid NOT NULL,
            revision integer NOT NULL,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            reason text COLLATE "C" NOT NULL,
            program_digest text COLLATE "C" NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            input_kind smallint NOT NULL,
            input_id text COLLATE "C" NOT NULL,
            evidence jsonb NULL,
            recorded_at timestamptz NOT NULL,
            resolved_at timestamptz NULL,
            resolution text COLLATE "C" NULL,
            PRIMARY KEY (run_id, revision)
        );

        ALTER TABLE bifrost_server.workflow_emission_receipt
            ADD COLUMN relay_state smallint NOT NULL DEFAULT 1,
            ADD COLUMN relay_owner uuid NULL,
            ADD COLUMN relay_claimed_until timestamptz NULL,
            ADD COLUMN relay_attempts integer NOT NULL DEFAULT 0,
            ADD COLUMN relayed_at timestamptz NULL;

        CREATE INDEX workflow_emission_relay_idx
            ON bifrost_server.workflow_emission_receipt (service_schema, recorded_at, emission_id)
            WHERE relay_state = 0;

        ALTER TABLE bifrost_server.workflow_operator_event
            ADD COLUMN detail jsonb NULL;

        CREATE SEQUENCE bifrost_server.workflow_history_key AS bigint MINVALUE 1 CACHE 1;

        ALTER TABLE bifrost_server.workflow_approval
            ADD COLUMN history_key bigint NULL DEFAULT -1;
        ALTER TABLE bifrost_server.workflow_approval
            ALTER COLUMN history_key DROP DEFAULT;

        ALTER TABLE bifrost_server.workflow_signal_cursor
            ADD COLUMN history_key bigint NULL DEFAULT -1;
        ALTER TABLE bifrost_server.workflow_signal_cursor
            ALTER COLUMN history_key DROP DEFAULT;

        ALTER TABLE bifrost_server.workflow_join_barrier
            ADD COLUMN history_rev integer NULL,
            ADD COLUMN history_key bigint NULL DEFAULT -1;
        ALTER TABLE bifrost_server.workflow_join_barrier
            ALTER COLUMN history_key DROP DEFAULT;

        ALTER TABLE bifrost_server.workflow_child_link
            ADD COLUMN settle_rev integer NULL,
            ADD COLUMN settle_key bigint NULL DEFAULT -1,
            ADD COLUMN select_rev integer NULL,
            ADD COLUMN select_key bigint NULL;
        ALTER TABLE bifrost_server.workflow_child_link
            ALTER COLUMN settle_key DROP DEFAULT;

        ALTER TABLE bifrost_server.workflow_signal
            ADD COLUMN history_rev integer NULL,
            ADD COLUMN history_key bigint NULL;

        ALTER TABLE bifrost_server.workflow_operator_event
            ADD COLUMN history_rev integer NULL,
            ADD COLUMN history_key bigint NOT NULL DEFAULT -1;
        ALTER TABLE bifrost_server.workflow_operator_event
            ALTER COLUMN history_key SET DEFAULT nextval('bifrost_server.workflow_history_key');

        ALTER TABLE bifrost_server.workflow_attempt_event
            ADD COLUMN history_key bigint NOT NULL DEFAULT -1;
        ALTER TABLE bifrost_server.workflow_attempt_event
            ALTER COLUMN history_key SET DEFAULT nextval('bifrost_server.workflow_history_key');

        CREATE INDEX workflow_attempt_event_run_idx
            ON bifrost_server.workflow_attempt_event (run_id, revision);

        CREATE TABLE bifrost_server.catalog_epoch (
            tenant text COLLATE "C" PRIMARY KEY,
            epoch bigint NOT NULL DEFAULT 1 CHECK (epoch > 0),
            changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE bifrost_server.portable_program (
            tenant text COLLATE "C" NOT NULL,
            graph_digest text COLLATE "C" NOT NULL,
            program bytea NOT NULL,
            format smallint NOT NULL,
            semantics_version integer NOT NULL,
            publisher text COLLATE "C" NOT NULL,
            published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            retired boolean NOT NULL DEFAULT false,
            retired_at timestamptz NULL,
            proof_status smallint NOT NULL DEFAULT 0,
            unproved_actions text[] NOT NULL DEFAULT ARRAY[]::text[],
            PRIMARY KEY (tenant, graph_digest),
            CONSTRAINT portable_program_digest_check CHECK (graph_digest = encode(sha256(program), 'hex')),
            CONSTRAINT portable_program_proof_check CHECK ((proof_status = 0) = (cardinality(unproved_actions) = 0))
        );

        CREATE TABLE bifrost_server.portable_program_pointer (
            tenant text COLLATE "C" NOT NULL,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            service_key text COLLATE "C" NOT NULL,
            graph_digest text COLLATE "C" NOT NULL,
            activation_id text COLLATE "C" NOT NULL,
            activated_by text COLLATE "C" NOT NULL,
            activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant, service_schema, service_key),
            FOREIGN KEY (tenant, graph_digest) REFERENCES bifrost_server.portable_program (tenant, graph_digest)
        );

        CREATE TABLE bifrost_server.portable_workflow_owner (
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            service_key text COLLATE "C" NOT NULL,
            claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant, workflow_name)
        );

        CREATE TABLE bifrost_server.portable_schema_adapter (
            tenant text COLLATE "C" NOT NULL,
            source_digest text COLLATE "C" NOT NULL,
            target_digest text COLLATE "C" NOT NULL,
            adapter bytea NOT NULL,
            adapter_digest text COLLATE "C" NOT NULL,
            publisher text COLLATE "C" NOT NULL,
            published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant, source_digest, target_digest),
            CONSTRAINT portable_schema_adapter_digest_check CHECK (adapter_digest = encode(sha256(adapter), 'hex'))
        );
        """;

    /// <summary>The per-tenant catalog epoch and the statements that raise it.</summary>
    /// <remarks>
    /// <c>raise_catalog_epoch_v1(tenant)</c> adds one to the epoch of the tenant, sends the tenant name on the channel
    /// <c>bifrost_catalog_changed</c>, and returns the new epoch. Row triggers call it for each insert, delete and real
    /// change of a deployment, program, pointer, owner or adapter row, so the epoch moves in the transaction of the write.
    /// The epoch row is also the lock of the catalog of one tenant. A transaction that writes the catalog of two tenants
    /// must write them in tenant order. No start, hand-off or finish reads the epoch.
    /// </remarks>
    private const string CatalogEpoch = """
        CREATE FUNCTION bifrost_server.raise_catalog_epoch_v1(p_tenant text)
        RETURNS bigint
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        DECLARE
            v_epoch bigint;
        BEGIN
            INSERT INTO bifrost_server.catalog_epoch AS e (tenant, epoch, changed_at)
            VALUES (p_tenant, 1, clock_timestamp())
            ON CONFLICT (tenant) DO UPDATE
            SET epoch = e.epoch + 1,
                changed_at = clock_timestamp()
            RETURNING e.epoch INTO v_epoch;

            PERFORM pg_notify('bifrost_catalog_changed', p_tenant);
            RETURN v_epoch;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.raise_catalog_epoch() RETURNS trigger
        LANGUAGE plpgsql AS $catalog$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                PERFORM bifrost_server.raise_catalog_epoch_v1(OLD.tenant);
                RETURN OLD;
            END IF;

            IF TG_OP = 'UPDATE' AND OLD.tenant <> NEW.tenant THEN
                PERFORM bifrost_server.raise_catalog_epoch_v1(OLD.tenant);
            END IF;

            PERFORM bifrost_server.raise_catalog_epoch_v1(NEW.tenant);
            RETURN NEW;
        END
        $catalog$;

        CREATE TRIGGER raise_catalog_epoch
            AFTER INSERT OR DELETE ON bifrost_server.deployment
            FOR EACH ROW EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();
        CREATE TRIGGER raise_catalog_epoch_on_change
            AFTER UPDATE ON bifrost_server.deployment
            FOR EACH ROW WHEN (OLD IS DISTINCT FROM NEW) EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();

        CREATE TRIGGER raise_catalog_epoch
            AFTER INSERT OR DELETE ON bifrost_server.portable_program
            FOR EACH ROW EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();
        CREATE TRIGGER raise_catalog_epoch_on_change
            AFTER UPDATE ON bifrost_server.portable_program
            FOR EACH ROW WHEN (OLD IS DISTINCT FROM NEW) EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();

        CREATE TRIGGER raise_catalog_epoch
            AFTER INSERT OR DELETE ON bifrost_server.portable_program_pointer
            FOR EACH ROW EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();
        CREATE TRIGGER raise_catalog_epoch_on_change
            AFTER UPDATE ON bifrost_server.portable_program_pointer
            FOR EACH ROW WHEN (OLD IS DISTINCT FROM NEW) EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();

        CREATE TRIGGER raise_catalog_epoch
            AFTER INSERT OR DELETE ON bifrost_server.portable_workflow_owner
            FOR EACH ROW EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();
        CREATE TRIGGER raise_catalog_epoch_on_change
            AFTER UPDATE ON bifrost_server.portable_workflow_owner
            FOR EACH ROW WHEN (OLD IS DISTINCT FROM NEW) EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();

        CREATE TRIGGER raise_catalog_epoch
            AFTER INSERT OR DELETE ON bifrost_server.portable_schema_adapter
            FOR EACH ROW EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();
        CREATE TRIGGER raise_catalog_epoch_on_change
            AFTER UPDATE ON bifrost_server.portable_schema_adapter
            FOR EACH ROW WHEN (OLD IS DISTINCT FROM NEW) EXECUTE FUNCTION bifrost_server.raise_catalog_epoch();
        """;

    /// <summary>The recovery epoch fence of the kernel write functions.</summary>
    /// <remarks>
    /// <c>require_recovery_epoch_v1(p_installation, p_epoch)</c> returns at once when the installation is null. If not, it
    /// takes a shared lock on the row of the installation in <c>bifrost_allocation.managed_epoch</c>. The row must have the
    /// given epoch and must name the server address, the port, the timeline and, when the role can read it, the cluster of
    /// the connection. When no such row exists, the function raises SQLSTATE <c>BFR01</c>, and the calling statement commits
    /// nothing. It takes the first lock of the lock order, samples no clock and returns no code.
    /// </remarks>
    private const string RecoveryEpoch = """
        CREATE FUNCTION bifrost_server.require_recovery_epoch_v1(p_installation text, p_epoch bigint)
        RETURNS void
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        DECLARE
            v_cluster text;
            v_actual text;
        BEGIN
            IF p_installation IS NULL THEN
                RETURN;
            END IF;

            SELECT pg_catalog.split_part(COALESCE(e.system_identifier, ''), '/', 1)
            INTO v_cluster
            FROM bifrost_allocation.managed_epoch AS e
            WHERE e.installation = p_installation
              AND e.epoch = p_epoch
              AND NOT pg_catalog.pg_is_in_recovery()
              AND e.server_address IS NOT DISTINCT FROM pg_catalog.host(pg_catalog.inet_server_addr())
              AND e.server_port IS NOT DISTINCT FROM pg_catalog.inet_server_port()
              AND pg_catalog.split_part(COALESCE(e.system_identifier, ''), '/', 2) =
                  CASE WHEN pg_catalog.pg_is_in_recovery() THEN ''
                       ELSE pg_catalog.substr(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 1, 8) END
            FOR SHARE;

            IF NOT FOUND THEN
                RAISE EXCEPTION 'The managed recovery epoch moved before the mutation committed.' USING ERRCODE = 'BFR01';
            END IF;

            IF v_cluster <> '' AND pg_catalog.has_function_privilege('pg_catalog.pg_control_system()', 'EXECUTE') THEN
                SELECT c.system_identifier::text INTO v_actual FROM pg_catalog.pg_control_system() AS c;
                IF v_actual IS DISTINCT FROM v_cluster THEN
                    RAISE EXCEPTION 'The managed recovery epoch moved before the mutation committed.' USING ERRCODE = 'BFR01';
                END IF;
            END IF;
        END
        $kernel$;
        """;

    /// <summary>Writes the side records of the applied items of one kernel call.</summary>
    /// <remarks>
    /// <para>
    /// <c>kernel_side_records_v1</c> is called by the kernel functions only, in their transaction. Arguments: the clock
    /// sample of the caller, the ordinals and run ids of the applied items, the item arrays of the caller (ordinal, tenant,
    /// workflow name, version, scope, generation, expected revision) and the twelve side arrays. The class remarks state the
    /// kinds.
    /// </para>
    /// <para>
    /// Locks: child links in call id order, then join barriers in barrier id order, then queue rows of the parents in run key
    /// order. It waits for no run. A child or arm settlement tries the parent run with <c>SKIP LOCKED</c> after the link or
    /// barrier: when it gets the parent, the settlement takes a history key and the revision of the parent under that lock;
    /// when another session holds the parent, the key stays null and the next wake of the parent gives it one. It samples
    /// no clock. A ledger entry gets the next step ordinal of its run. A child settlement
    /// writes the outcome and the last revision on the link. Arm settlements insert one outcome row for each arm, then lower
    /// <c>remaining_arms</c> one time for each barrier of the call. When a link has a parent pool and its child can win the
    /// wait (a single child, or a member that the wait row names as eligible), or when a barrier has no arm left, the
    /// parent gets a run-ready queue row. A failed arm writes its outcome and <c>failed_reason</c>, and the barrier still
    /// waits for the last arm. A queue row of kind 0 to 3 is never changed.
    /// </para>
    /// <para>
    /// A record with JSON that is not valid fails the whole call. The host must check side payloads before the call.
    /// </para>
    /// </remarks>
    private const string SideRecords = """
        CREATE FUNCTION bifrost_server.kernel_side_records_v1(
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
            v_link record;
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
                  AND wr0.scope = i.scope
            ) AS wr ON TRUE;

            IF v_idx IS NULL THEN
                RETURN;
            END IF;

            IF 9 = ANY(v_kind) THEN
                INSERT INTO bifrost_allocation.work_result (service_schema, result_id, work_id, revision, payload, recorded_at)
                SELECT s.svc, s.id, s.work, 1, s.payload::jsonb, p_now
                FROM unnest(v_kind, v_schema, v_u1, v_t1, v_t5) AS s(kind, svc, work, id, payload)
                WHERE s.kind = 9;
            END IF;

            IF 7 = ANY(v_kind) THEN
                INSERT INTO bifrost_allocation.inference_evidence (service_schema, evidence_id, payload)
                SELECT s.svc, s.id, s.payload::jsonb
                FROM unnest(v_kind, v_schema, v_t1, v_t5) AS s(kind, svc, id, payload)
                WHERE s.kind = 7;
            END IF;

            IF 8 = ANY(v_kind) THEN
                FOR v_link IN
                    SELECT s.*
                    FROM unnest(v_kind, v_tenant, v_scope, v_gen, v_u1, v_u2, v_u3, v_big)
                        AS s(kind, tenant, scope, gen, invocation, work, effect, rev)
                    WHERE s.kind = 8
                    ORDER BY s.tenant COLLATE "C", s.work
                LOOP
                    PERFORM bifrost_allocation.materialize_virtual_outcome(v_link.tenant, v_link.work);
                    INSERT INTO bifrost_effects.outcome_effect
                        (tenant, scope, generation, invocation_id, work_id, outcome_revision, case_id, case_revision)
                    SELECT v_link.tenant, v_link.scope, v_link.gen, v_link.invocation, v_link.work, 1, v_link.effect, v_link.rev
                    FROM bifrost_effects.event AS e
                    WHERE e.tenant = v_link.tenant AND e.case_id = v_link.effect
                      AND e.revision = v_link.rev AND e.observation = 3;
                    IF NOT FOUND THEN
                        RAISE EXCEPTION 'Missing applied effect for the carrier outcome';
                    END IF;
                END LOOP;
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
                WHERE l.parent_run_id IN (
                    SELECT source.parent_run_id
                    FROM unnest(v_kind, v_u1) AS s(kind, u1)
                    JOIN bifrost_server.workflow_child_link AS source ON source.call_id = s.u1
                    WHERE s.kind = 2)
                  AND l.terminal_outcome IS NULL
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
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver AND wr.scope = k.scope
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
                        SELECT s0.u1, s0.t1, s0.rev, row_number() OVER (PARTITION BY source.parent_run_id ORDER BY s0.idx) AS rn
                        FROM unnest(v_idx, v_kind, v_rev, v_u1, v_t1) AS s0(idx, kind, rev, u1, t1)
                        JOIN bifrost_server.workflow_child_link AS source ON source.call_id = s0.u1
                        WHERE s0.kind = 2 AND source.terminal_outcome IS NULL
                    ) AS s
                    WHERE l.call_id = s.u1
                      AND l.terminal_outcome IS NULL
                    RETURNING l.parent_tenant, l.parent_workflow_name, l.parent_workflow_version, l.parent_scope, l.parent_pool,
                              COALESCE(l.wait_id, l.call_id) AS visit_id,
                              (l.wait_id IS NULL OR EXISTS (
                                  SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                                  WHERE w.wait_id = l.wait_id AND (w.draining OR l.call_id = ANY(w.eligible_ids)))) AS eligible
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
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver AND wr.scope = k.scope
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
        END
        $kernel$;
        """;

    /// <summary>The helpers that keep the queue row and the visit rows of a waiting run.</summary>
    /// <remarks>
    /// <para>
    /// <c>sync_wait_queue_v1(run id, tenant, name, version, scope, generation, revision, now)</c> computes the queue row of
    /// a waiting run again from its visit: run ready (kind 6, due now) when an eligible signal is buffered, a decision is
    /// saved, a child that can win the wait is settled or a barrier has no arm left; if not, the deadline of the visit
    /// (kind 2, 4 or 5); if not, no row.
    /// It writes only when the pool, the visit or the kind changes, and it never changes a row of kind 0, 1 or 3. A sleep row
    /// (kind 2) changes only when the run has a visit row: a sleep that has no timer visit owns its wake time, so a signal
    /// that is buffered during that sleep leaves the row as it is. It returns the kind, or null. The caller holds the run
    /// lock.
    /// </para>
    /// <para>
    /// <c>open_visit_v1</c> inserts the visit of a sleep (2), a signal wait (4) or an approval (5).
    /// <c>close_visits_v1</c> marks the pending visits of one generation as <c>Superseded</c>. A superseded visit gets no
    /// history key, because the operator event that closes it is the event.
    /// </para>
    /// <para>
    /// <c>stamp_settlements_v1(run id, revision)</c> gives a history key and the revision to each child and arm of the run
    /// that settled while another session held the run. The caller holds the run lock, and the revision is the revision of
    /// the run before the transition of the caller. A wake of the parent calls it before it writes its own events.
    /// </para>
    /// <para>
    /// <c>stamp_held_settlements_v1(limit, recovery epoch)</c> is the owner of a settlement that no later wake of its parent
    /// stamps: a parent that ended, or that moved on with no child or join wake, while it held its run when the child or arm
    /// settled. It finds the parents of unstamped settled links and arm outcomes through two partial indexes, at most
    /// <c>limit</c> rows of each, takes each parent run in key order with <c>FOR NO KEY UPDATE SKIP LOCKED</c>, and calls
    /// <c>stamp_settlements_v1</c> with the revision that it reads under that lock. So the stamp is a write of the run lock
    /// at the current revision of the run, as a wake is, and the keys of the stamp come after every event that a reader
    /// already saw. A parent that another session holds is skipped and found again by the next call. It samples no clock. It
    /// returns the number of parents that it stamped. The deadline sweeper calls it on each pass.
    /// </para>
    /// </remarks>
    private const string WaitHelpers = """
        CREATE FUNCTION bifrost_server.sync_wait_queue_v1(
            p_run_id uuid,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_generation bigint,
            p_revision integer,
            p_now timestamptz)
        RETURNS smallint
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_visit uuid;
            v_pool text;
            v_due timestamptz;
            v_kind smallint;
            v_name text;
            v_schema text;
            v_status text;
            v_remaining integer;
            v_failed text;
            v_found boolean := false;
        BEGIN
            SELECT sc.cursor_id, sc.pool, sc.timeout_at, sc.signal_name, sc.payload_schema
            INTO v_visit, v_pool, v_due, v_name, v_schema
            FROM bifrost_server.workflow_signal_cursor AS sc
            WHERE sc.tenant = p_tenant
              AND sc.workflow_name = p_wf_name
              AND sc.workflow_version = p_wf_ver
              AND sc.scope = p_scope
              AND sc.generation = p_generation
              AND sc.revision = p_revision
              AND sc.status = 'Pending'
            ORDER BY sc.opened_at DESC
            LIMIT 1;
            IF FOUND THEN
                v_found := true;
                IF EXISTS (
                    SELECT 1
                    FROM bifrost_server.workflow_signal AS s
                    WHERE s.tenant = p_tenant
                      AND s.workflow_name = p_wf_name
                      AND s.workflow_version = p_wf_ver
                      AND s.scope = p_scope
                      AND s.signal_name = v_name
                      AND NOT s.consumed
                      AND (s.payload_schema = '' OR v_schema = '' OR s.payload_schema = v_schema)
                      AND (s.awakeable_generation IS NULL OR s.awakeable_generation = p_generation)) THEN
                    v_kind := 6;
                    v_due := p_now;
                ELSIF v_due IS NOT NULL THEN
                    v_kind := 4;
                END IF;
            END IF;

            IF NOT v_found THEN
                SELECT wa.approval_id, wa.pool, wa.timeout_at, wa.status
                INTO v_visit, v_pool, v_due, v_status
                FROM bifrost_server.workflow_approval AS wa
                WHERE wa.tenant = p_tenant
                  AND wa.workflow_name = p_wf_name
                  AND wa.workflow_version = p_wf_ver
                  AND wa.scope = p_scope
                  AND wa.generation = p_generation
                  AND wa.revision = p_revision;
                IF FOUND THEN
                    v_found := true;
                    IF v_status <> 'Pending' THEN
                        v_kind := 6;
                        v_due := p_now;
                    ELSIF v_due IS NOT NULL THEN
                        v_kind := 5;
                    END IF;
                END IF;
            END IF;

            IF NOT v_found THEN
                SELECT t.timer_id, t.pool, t.due_at
                INTO v_visit, v_pool, v_due
                FROM bifrost_server.workflow_timer AS t
                WHERE t.tenant = p_tenant
                  AND t.workflow_name = p_wf_name
                  AND t.workflow_version = p_wf_ver
                  AND t.scope = p_scope
                  AND t.generation = p_generation
                  AND t.revision = p_revision
                  AND t.status = 'Pending'
                LIMIT 1;
                IF FOUND THEN
                    v_found := true;
                    v_kind := 2;
                END IF;
            END IF;

            IF NOT v_found THEN
                SELECT b.barrier_id, b.pool, b.remaining_arms, b.failed_reason
                INTO v_visit, v_pool, v_remaining, v_failed
                FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.parent_run_id = p_run_id
                  AND b.parent_revision = p_revision
                  AND b.generation = p_generation
                  AND NOT b.joined
                LIMIT 1;
                IF FOUND THEN
                    v_found := true;
                    IF v_remaining = 0 THEN
                        v_kind := 6;
                        v_due := p_now;
                    END IF;
                END IF;
            END IF;

            IF NOT v_found THEN
                SELECT COALESCE(l.wait_id, l.call_id), l.parent_pool
                INTO v_visit, v_pool
                FROM bifrost_server.workflow_child_link AS l
                WHERE l.parent_run_id = p_run_id
                  AND l.parent_generation = p_generation
                  AND l.parent_revision = p_revision
                  AND l.terminal_outcome IS NOT NULL
                  AND l.consumed_by_wait_id IS NULL
                  AND (l.wait_id IS NULL OR EXISTS (
                      SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                      WHERE w.wait_id = l.wait_id AND (w.draining OR l.call_id = ANY(w.eligible_ids))))
                ORDER BY l.terminal_sequence, l.call_id
                LIMIT 1;
                IF FOUND THEN
                    v_found := true;
                    v_kind := 6;
                    v_due := p_now;
                END IF;
            END IF;

            IF v_found AND v_pool = '' THEN
                RETURN NULL;
            END IF;

            IF v_kind IS NULL THEN
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant
                  AND q.workflow_name = p_wf_name
                  AND q.workflow_version = p_wf_ver
                  AND q.scope = p_scope
                  AND (q.queue_kind IN (4, 5, 6) OR (v_found AND q.queue_kind = 2));
                RETURN NULL;
            END IF;

            INSERT INTO bifrost_server.workflow_queue AS q
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            VALUES (v_pool, p_tenant, p_wf_name, p_wf_ver, p_scope, v_visit, p_now, v_due, v_kind)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = EXCLUDED.not_before,
                queue_kind = EXCLUDED.queue_kind
            WHERE q.queue_kind IN (2, 4, 5, 6)
              AND (q.pool, q.invocation_id, q.queue_kind) IS DISTINCT FROM (EXCLUDED.pool, EXCLUDED.invocation_id, EXCLUDED.queue_kind);
            RETURN v_kind;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.open_visit_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_generation bigint,
            p_revision integer,
            p_node text,
            p_pool text,
            p_wait_kind smallint,
            p_wait_id uuid,
            p_deadline timestamptz,
            p_wake_token uuid,
            p_signal_name text,
            p_payload_schema text,
            p_required_grant text,
            p_prompt text,
            p_now timestamptz)
        RETURNS void
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        BEGIN
            IF p_wait_kind = 2 THEN
                INSERT INTO bifrost_server.workflow_timer
                    (timer_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                     node_key, pool, due_at, status, opened_at)
                VALUES (p_wait_id, p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_generation, p_revision,
                        p_node, p_pool, p_deadline, 'Pending', p_now);
            ELSIF p_wait_kind = 4 THEN
                INSERT INTO bifrost_server.workflow_signal_cursor
                    (cursor_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                     node_key, signal_name, payload_schema, opened_at, timeout_at, wake_token, status, pool)
                VALUES (p_wait_id, p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_generation, p_revision,
                        p_node, p_signal_name, COALESCE(p_payload_schema, ''), p_now, p_deadline, p_wake_token, 'Pending', p_pool);
            ELSIF p_wait_kind = 5 THEN
                INSERT INTO bifrost_server.workflow_approval
                    (approval_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                     node_key, required_grant, prompt, status, wake_token, opened_at, timeout_at, pool)
                VALUES (p_wait_id, p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_generation, p_revision,
                        p_node, COALESCE(p_required_grant, ''), p_prompt, 'Pending', p_wake_token, p_now, p_deadline, p_pool);
            END IF;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.close_visits_v1(
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_generation bigint,
            p_now timestamptz)
        RETURNS void
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        BEGIN
            UPDATE bifrost_server.workflow_signal_cursor AS sc
            SET status = 'Superseded', resolved_at = p_now
            WHERE sc.tenant = p_tenant AND sc.workflow_name = p_wf_name AND sc.workflow_version = p_wf_ver
              AND sc.scope = p_scope AND sc.generation = p_generation AND sc.status = 'Pending';

            UPDATE bifrost_server.workflow_approval AS wa
            SET status = 'Superseded', decided_at = p_now
            WHERE wa.tenant = p_tenant AND wa.workflow_name = p_wf_name AND wa.workflow_version = p_wf_ver
              AND wa.scope = p_scope AND wa.generation = p_generation AND wa.status = 'Pending';

            UPDATE bifrost_server.workflow_timer AS t
            SET status = 'Superseded', resolved_at = p_now
            WHERE t.tenant = p_tenant AND t.workflow_name = p_wf_name AND t.workflow_version = p_wf_ver
              AND t.scope = p_scope AND t.generation = p_generation AND t.status = 'Pending';
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.stamp_settlements_v1(p_run_id uuid, p_revision integer)
        RETURNS void
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        BEGIN
            UPDATE bifrost_server.workflow_child_link AS l
            SET settle_rev = p_revision,
                settle_key = nextval('bifrost_server.workflow_history_key')
            WHERE l.parent_run_id = p_run_id
              AND l.terminal_outcome IS NOT NULL
              AND l.settle_key IS NULL;

            UPDATE bifrost_server.workflow_arm_outcome AS o
            SET history_rev = p_revision,
                history_key = nextval('bifrost_server.workflow_history_key')
            FROM bifrost_server.workflow_join_barrier AS b
            WHERE b.parent_run_id = p_run_id
              AND o.barrier_id = b.barrier_id
              AND o.history_key IS NULL;
        END
        $kernel$;

        CREATE INDEX workflow_child_link_unstamped_idx ON bifrost_server.workflow_child_link (parent_run_id)
            WHERE terminal_outcome IS NOT NULL AND settle_key IS NULL;

        CREATE INDEX workflow_arm_outcome_unstamped_idx ON bifrost_server.workflow_arm_outcome (barrier_id)
            WHERE history_key IS NULL;

        CREATE FUNCTION bifrost_server.stamp_held_settlements_v1(
            p_limit integer,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS integer
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        DECLARE
            v_parent record;
            v_count integer := 0;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            FOR v_parent IN
                SELECT p.run_id, p.revision
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver,
                           u.scope COLLATE "C" AS scope
                    FROM (
                        (SELECT l.parent_tenant AS tenant, l.parent_workflow_name AS wf_name,
                                l.parent_workflow_version AS wf_ver, l.parent_scope AS scope
                         FROM bifrost_server.workflow_child_link AS l
                         WHERE l.terminal_outcome IS NOT NULL AND l.settle_key IS NULL
                         LIMIT p_limit)
                        UNION ALL
                        (SELECT b.tenant, b.workflow_name, b.workflow_version, b.scope
                         FROM bifrost_server.workflow_arm_outcome AS o
                         JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = o.barrier_id
                         WHERE o.history_key IS NULL
                         LIMIT p_limit)) AS u
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id, wr.revision
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver AND wr.scope = k.scope
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS p
            LOOP
                PERFORM bifrost_server.stamp_settlements_v1(v_parent.run_id, v_parent.revision);
                v_count := v_count + 1;
            END LOOP;

            RETURN v_count;
        END
        $kernel$;
        """;

    /// <summary>
    /// The successor of a transition that rests or composes, in a pool that needs a carrier (task 4.1, DR-8):
    /// <c>kernel_carrier_refusal_v1</c> and <c>kernel_carrier_write_v1</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <c>commit_transition_v1</c>, <c>kernel_advance_waiting_v1</c> (through <c>apply_wait_inputs_v1</c>) and
    /// <c>start_children_v1</c> take the allocator intent of a dispatch successor whose pool needs a carrier, in the
    /// descriptor form of <c>hand_off_cross_pool_v1</c>, with two more members: <c>wc</c> and <c>tc</c>, the workflow and
    /// tenant capacities of the pool. Such a successor gets the intent row and its pending row in the commit of the
    /// transition, and never a queue row or a kernel lease. The allocator grants the carrier after the commit.
    /// </para>
    /// <para>
    /// <c>kernel_carrier_refusal_v1(tenant, generation scope, pool, descriptor)</c> makes the admission check of the
    /// allocator and writes nothing. The caller holds the pool row (<c>FOR NO KEY UPDATE</c>), so the counts cannot change
    /// under it. Result: 15 for a descriptor that cannot be read or that names another generation scope, 16 for a pool row
    /// whose configuration differs, 17 for a pool, tenant or fairness-key pending count at its ceiling, 8 for an intent that
    /// holds the operation key already, and null when the successor can be admitted.
    /// </para>
    /// <para>
    /// <c>kernel_carrier_write_v1(tenant, generation scope, generation, pool, invocation, descriptor, sample)</c> writes the
    /// intent row and its pending row. The deadline and the first grant are the sample of the caller plus the durations of
    /// the descriptor, so no host time is stored (U-16). It returns false and writes nothing when an intent with the same
    /// invocation or operation key exists.
    /// </para>
    /// </remarks>
    private const string CarrierSuccessors = """
        CREATE FUNCTION bifrost_server.kernel_carrier_refusal_v1(p_tenant text, p_gscope text, p_pool text, p_carrier jsonb)
        RETURNS smallint
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        BEGIN
            IF p_carrier IS NULL OR jsonb_typeof(p_carrier) <> 'object' OR COALESCE(p_pool, '') = ''
               OR p_carrier->>'s' IS DISTINCT FROM p_gscope
               OR COALESCE(p_carrier->>'o', '') = '' OR p_carrier->>'p' IS NULL
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'d', ''), 'bigint')
               OR NOT COALESCE(p_carrier->>'f', '') ~ '^[0-9a-f]{64}$'
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'r', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'t', ''), 'integer')
               OR (p_carrier ? 'v' AND NOT pg_input_is_valid(COALESCE(p_carrier->>'v', ''), 'bigint'))
               OR (p_carrier ? 'a' AND NOT pg_input_is_valid(COALESCE(p_carrier->>'a', ''), 'bigint'))
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'cp', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'ct', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'fp', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'fc', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rv', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rs', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'re', ''), 'boolean')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rn', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'wc', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'tc', ''), 'integer')
               OR (p_carrier->>'vp') IS NULL
               OR (p_carrier->>'d')::bigint <= 0
               OR (p_carrier ? 'a' AND (p_carrier->>'a')::bigint < 0)
               OR (p_carrier->>'cp')::integer <= 0 OR (p_carrier->>'ct')::integer <= 0 THEN
                RETURN 15;
            END IF;

            IF NOT EXISTS (
                SELECT 1
                FROM bifrost_allocation.pool AS cp
                WHERE cp.pool = p_pool
                  AND cp.workflow_capacity = (p_carrier->>'wc')::integer
                  AND cp.workflow_tenant_capacity = (p_carrier->>'tc')::integer
                  AND COALESCE(cp.virtual_policy, '') = p_carrier->>'vp'
                  AND (cp.relaxed_version, cp.relaxed_sizing_input, cp.relaxed_explicit, cp.relaxed_stripes)
                      = ((p_carrier->>'rv')::integer, (p_carrier->>'rs')::integer, (p_carrier->>'re')::boolean, (p_carrier->>'rn')::integer)
                  AND COALESCE(cp.fairness_pending, 0) = (p_carrier->>'fp')::integer
                  AND COALESCE(cp.fairness_concurrency, 0) = (p_carrier->>'fc')::integer) THEN
                RETURN 16;
            END IF;

            IF (SELECT count(*) FROM (
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'cp')::integer)
                    UNION ALL
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'cp')::integer)
                    UNION ALL
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'cp')::integer)) AS c1) >= (p_carrier->>'cp')::integer
               OR (SELECT count(*) FROM (
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'ct')::integer)
                    UNION ALL
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'ct')::integer)
                    UNION ALL
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'ct')::integer)) AS c2) >= (p_carrier->>'ct')::integer
               OR (p_carrier ? 'q' AND (SELECT count(*) FROM (
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'fp')::integer)
                    UNION ALL
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'fp')::integer)
                    UNION ALL
                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'fp')::integer)) AS c3) >= (p_carrier->>'fp')::integer) THEN
                RETURN 17;
            END IF;

            IF EXISTS (
                SELECT 1 FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.pool = p_pool AND i.scope = p_gscope AND i.operation_key = p_carrier->>'o') THEN
                RETURN 8;
            END IF;

            RETURN NULL;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.kernel_carrier_write_v1(
            p_tenant text, p_gscope text, p_generation bigint, p_pool text, p_invocation uuid, p_carrier jsonb, p_now timestamptz)
        RETURNS boolean
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        DECLARE
            v_deadline timestamptz;
            v_vt bigint;
            v_rows integer;
        BEGIN
            v_deadline := LEAST(p_now + (p_carrier->>'d')::bigint * interval '1 microsecond',
                                (p_carrier->>'hold')::timestamptz);
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                 fairness_key, first_grant_after, is_continuation)
            VALUES (p_tenant, p_invocation, p_gscope, p_generation, p_pool, p_carrier->>'o',
                    decode(p_carrier->>'f', 'hex'), p_carrier->>'p', v_deadline,
                    NULLIF(p_carrier->>'q', ''),
                    CASE WHEN p_carrier ? 'a' THEN p_now + (p_carrier->>'a')::bigint * interval '1 microsecond' END,
                    COALESCE((p_carrier->>'n')::boolean, false))
            ON CONFLICT DO NOTHING;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
            IF v_rows = 0 THEN
                RETURN false;
            END IF;

            v_vt := CASE WHEN p_carrier ? 'v' THEN (EXTRACT(EPOCH FROM p_now) * 1000000)::bigint + (p_carrier->>'v')::bigint END;
            INSERT INTO bifrost_allocation.workflow_pending
                (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank,
                 dispatch_scope, dispatch_generation, dispatch_deadline)
            VALUES (p_tenant, p_invocation, p_pool, (p_carrier->>'r')::integer,
                    CASE WHEN COALESCE((p_carrier->>'c')::boolean, false) THEN (EXTRACT(EPOCH FROM p_now) * 1000000)::bigint ELSE v_vt END,
                    COALESCE(p_carrier->>'k', ''), (p_carrier->>'t')::integer, COALESCE(v_vt, -((p_carrier->>'r')::bigint)),
                    p_gscope, p_generation, v_deadline);
            RETURN true;
        END
        $kernel$;

        CREATE TABLE bifrost_server.workflow_admission_hold (
            tenant text COLLATE "C" NOT NULL,
            invocation_id uuid NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            run_id uuid NOT NULL,
            revision integer NOT NULL,
            group_id uuid NOT NULL,
            group_revision integer NOT NULL,
            pool text COLLATE "C" NOT NULL,
            carrier jsonb NOT NULL,
            parked_at timestamptz NOT NULL,
            recovered_at timestamptz,
            recovered_by text,
            wake_token uuid,
            PRIMARY KEY (tenant, invocation_id),
            CHECK ((recovered_at IS NULL) = (recovered_by IS NULL) AND (recovered_at IS NULL) = (wake_token IS NULL))
        );

        CREATE INDEX workflow_admission_group_idx
            ON bifrost_server.workflow_admission_hold (tenant, group_id, group_revision);

        CREATE FUNCTION bifrost_server.inspect_admission_v1(
            p_service text, p_tenant text, p_scope text, p_generation bigint, p_invocation uuid,
            p_name text, p_version integer, p_pool text)
        RETURNS TABLE (expired boolean, sampled_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        DECLARE
            cutoff timestamptz;
        BEGIN
            PERFORM 1 FROM bifrost_allocation.generation AS g
            WHERE g.tenant = p_tenant AND g.scope = p_scope AND g.generation = p_generation FOR UPDATE;
            IF NOT FOUND THEN RETURN; END IF;

            PERFORM 1 FROM bifrost_server.workflow_run AS r
            WHERE r.tenant = p_tenant AND r.workflow_name = p_name AND r.workflow_version = p_version
                AND r.scope = p_scope AND r.generation = p_generation AND r.service_schema = p_service
                AND r.status = 'Running' AND (r.staged_dispatch->>'i')::uuid = p_invocation FOR UPDATE;
            IF NOT FOUND THEN RETURN; END IF;

            PERFORM 1 FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool FOR NO KEY UPDATE;
            IF NOT FOUND THEN RETURN; END IF;
            SELECT i.deadline INTO cutoff FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.invocation_id = p_invocation AND i.scope = p_scope
                AND i.generation = p_generation AND i.pool = p_pool AND i.work_id IS NULL FOR UPDATE;
            IF NOT FOUND THEN RETURN; END IF;
            PERFORM 1 FROM bifrost_allocation.workflow_pending AS w
            WHERE w.tenant = p_tenant AND w.invocation_id = p_invocation FOR UPDATE;

            sampled_at := clock_timestamp();
            expired := cutoff <= sampled_at;
            IF expired THEN
                DELETE FROM bifrost_allocation.workflow_pending AS w
                WHERE w.tenant = p_tenant AND w.invocation_id = p_invocation;
            END IF;
            RETURN NEXT;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.recover_admission_v1(
            p_service text, p_tenant text, p_scope text, p_generation bigint, p_invocation uuid,
            p_run uuid, p_deployment text, p_digest text, p_actor text)
        RETURNS TABLE (disposition text, work_scope text, work_generation bigint, invocation uuid, token uuid)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        DECLARE
            h bifrost_server.workflow_admission_hold%ROWTYPE;
            member bifrost_server.workflow_admission_hold%ROWTYPE;
            sampled_at timestamptz;
            refusal smallint;
            members integer;
            locked integer;
        BEGIN
            SELECT a.* INTO h FROM bifrost_server.workflow_admission_hold AS a
            JOIN bifrost_server.workflow_run AS r ON r.run_id = p_run AND r.service_schema = p_service
                 AND r.tenant = a.tenant AND r.deployment_id = p_deployment AND r.graph_digest = p_digest
            WHERE a.tenant = p_tenant AND a.invocation_id = p_invocation AND a.scope = p_scope AND a.generation = p_generation
              AND (r.run_id = a.run_id OR EXISTS (
                  SELECT 1 FROM bifrost_server.workflow_join_barrier AS b
                  WHERE b.parent_run_id = r.run_id AND b.generation = r.generation AND b.parent_revision = r.revision
                    AND NOT b.joined AND starts_with(a.scope, r.scope || chr(31) || 'fork:' || replace(b.barrier_id::text, '-', '') || ':')));
            IF NOT FOUND OR COALESCE(p_actor, '') = '' THEN
                RETURN;
            END IF;

            SELECT count(*) INTO members FROM bifrost_server.workflow_admission_hold AS a
            WHERE a.tenant = h.tenant AND a.group_id = h.group_id AND a.group_revision = h.group_revision;

            PERFORM 1 FROM bifrost_server.workflow_admission_hold AS a
            JOIN bifrost_allocation.generation AS g ON g.tenant = a.tenant AND g.scope = a.scope AND g.generation = a.generation
            WHERE a.tenant = h.tenant AND a.group_id = h.group_id AND a.group_revision = h.group_revision
            ORDER BY g.scope FOR UPDATE OF g;
            GET DIAGNOSTICS locked = ROW_COUNT;
            IF locked <> members THEN
                RETURN;
            END IF;

            PERFORM 1 FROM bifrost_server.workflow_admission_hold AS a
            JOIN bifrost_server.workflow_run AS r ON r.run_id = a.run_id AND r.tenant = a.tenant AND r.generation = a.generation
              AND r.service_schema = p_service AND r.scope = a.scope
              AND (a.recovered_at IS NOT NULL OR (r.status = 'Running' AND r.revision = a.revision
                   AND (r.staged_dispatch->>'i')::uuid = a.invocation_id))
            WHERE a.tenant = h.tenant AND a.group_id = h.group_id AND a.group_revision = h.group_revision
            ORDER BY r.workflow_name, r.workflow_version, r.scope FOR UPDATE OF r;
            GET DIAGNOSTICS locked = ROW_COUNT;
            IF locked <> members THEN
                RETURN;
            END IF;

            IF EXISTS (SELECT 1 FROM bifrost_server.workflow_admission_hold AS a
                       WHERE a.tenant = h.tenant AND a.invocation_id = p_invocation AND a.recovered_at IS NOT NULL) THEN
                RETURN QUERY SELECT 'AlreadyQueued'::text, NULL::text, NULL::bigint, NULL::uuid, NULL::uuid;
                RETURN;
            END IF;

            PERFORM 1 FROM bifrost_allocation.pool AS p
            JOIN bifrost_server.workflow_admission_hold AS a ON p.pool = a.pool
            WHERE a.tenant = h.tenant AND a.group_id = h.group_id AND a.group_revision = h.group_revision
            ORDER BY p.pool COLLATE "C" FOR NO KEY UPDATE OF p;
            GET DIAGNOSTICS locked = ROW_COUNT;
            IF locked <> members THEN
                RETURN;
            END IF;

            sampled_at := clock_timestamp();
            IF EXISTS (SELECT 1 FROM bifrost_server.workflow_admission_hold AS a
                       WHERE a.tenant = h.tenant AND a.group_id = h.group_id AND a.group_revision = h.group_revision
                         AND LEAST(a.parked_at + (a.carrier->>'d')::bigint * interval '1 microsecond',
                                   (a.carrier->>'hold')::timestamptz) <= sampled_at) THEN
                RETURN QUERY SELECT 'Expired'::text, NULL::text, NULL::bigint, NULL::uuid, NULL::uuid;
                RETURN;
            END IF;

            BEGIN
                FOR member IN SELECT a.* FROM bifrost_server.workflow_admission_hold AS a
                    WHERE a.tenant = h.tenant AND a.group_id = h.group_id AND a.group_revision = h.group_revision
                    ORDER BY a.pool, a.scope, a.invocation_id
                LOOP
                    refusal := bifrost_server.kernel_carrier_refusal_v1(member.tenant, member.scope, member.pool, member.carrier);
                    IF refusal = 17 THEN
                        RAISE EXCEPTION 'Pending capacity unavailable' USING ERRCODE = 'BFK17';
                    END IF;
                    IF refusal IS NOT NULL OR NOT bifrost_server.kernel_carrier_write_v1(
                            member.tenant, member.scope, member.generation, member.pool, member.invocation_id, member.carrier, member.parked_at) THEN
                        RAISE EXCEPTION 'Carrier no longer eligible' USING ERRCODE = 'BFK03';
                    END IF;
                END LOOP;
            EXCEPTION
                WHEN SQLSTATE 'BFK17' THEN
                    RETURN QUERY SELECT 'Full'::text, NULL::text, NULL::bigint, NULL::uuid, NULL::uuid;
                    RETURN;
                WHEN SQLSTATE 'BFK03' THEN
                    RETURN;
            END;

            RETURN QUERY
                UPDATE bifrost_server.workflow_admission_hold AS a
                SET recovered_at = sampled_at, recovered_by = p_actor, wake_token = gen_random_uuid()
                WHERE a.tenant = h.tenant AND a.group_id = h.group_id AND a.group_revision = h.group_revision
                RETURNING 'Queued'::text, a.scope, a.generation, a.invocation_id, a.wake_token;
        END
        $kernel$;
        """;

    /// <summary>Leaves a step into a wait: <c>kernel_leave_step_v1</c> and <c>register_wait_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// <c>register_wait_v1</c> commits a wait, its visit and its timer, releases the pool place and, when an eligible signal
    /// is buffered, stages a run-ready queue row. One call is one exchange and one run.
    /// </para>
    /// <para>
    /// Arguments: the service schema; the run key (tenant, workflow name, version, scope); the expected generation and
    /// revision; the expected claim <c>p_work_id</c> and <c>p_lease_id</c>, or two nulls for a run that holds no lease;
    /// <c>p_wait_kind</c> (2 sleep, 4 signal, 5 approval, 9 review); <c>p_wait_id</c>, the id of the new visit; the node,
    /// the state, the loop counters and the staged dispatch of the new checkpoint; the pool of the queue row; one of
    /// <c>p_delay</c> (the function adds it to its clock sample) and <c>p_deadline</c> (an instant from the state); the wake
    /// token; the signal name and payload schema; the required grant and the prompt; <c>p_check_generation</c>;
    /// <c>p_wait</c> (true waits for a locked row, false returns Busy); the side arrays; the recovery epoch.
    /// </para>
    /// <para>
    /// Locks: generation (shared), run, slot, intent of a carrier lease. Then the clock is sampled one time. The lease must
    /// match the claim and must end after the sample. A carrier lease is the allocator intent of the same generation
    /// scope with the work and the lease of the claim. The server host admits a step through the allocator and does not
    /// write that work on the run row, so for a carrier lease the run row names the same work or no work. Kind 9 moves the run to <c>ReviewRequired</c>, opens no visit and
    /// removes the queue row; give the reason as a side record of kind 5.
    /// </para>
    /// <para>
    /// Codes: 1 Applied (with the new revision, the sample, the deadline, and the oldest eligible buffered signal of a
    /// signal wait), 6 Stale (the lease ended, another owner has it, or the revision moved), 7 Busy, 10 NotFound,
    /// 11 Superseded (generation), 12 Terminal, 15 Invalid. Only Applied writes.
    /// </para>
    /// <para>
    /// <c>kernel_leave_step_v1</c> takes <c>p_carrier_pools</c>, the pools of the carried successors of the transition
    /// (task 4.1, DR-8). It locks those pool rows, with the pool of the slot and the pool of the carrier intent of the step,
    /// in pool order after the intent and before the one sample, so the caller checks and writes their pending rows under
    /// the lock.
    /// </para>
    /// </remarks>
    private const string EnterWait = """
        CREATE FUNCTION bifrost_server.kernel_leave_step_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_work_id uuid,
            p_lease_id uuid,
            p_status text,
            p_node text,
            p_effect_scope text,
            p_state text,
            p_loops text,
            p_staged text,
            p_check_generation boolean,
            p_wait boolean,
            p_carrier_pools text[] DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_run_id uuid, o_revision integer, o_now timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_gscope text;
            v_gen bigint;
            v_tid tid;
            v_run_id uuid;
            v_run_gen bigint;
            v_run_rev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_now timestamptz;
            v_slot_pool text;
            v_carrier boolean := false;
            v_intent_expires timestamptz;
            v_i_rev bigint;
            v_i_fast boolean;
            v_i_pool text;
            v_i_counted boolean;
            v_intent_pool text;
        BEGIN
            IF NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(p_loops, 'jsonb')
               OR (COALESCE(p_staged, '') <> '' AND NOT pg_input_is_valid(p_staged, 'jsonb')) THEN
                RETURN QUERY SELECT 15::smallint, NULL::uuid, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            IF p_check_generation THEN
                IF p_wait THEN
                    SELECT g.generation INTO v_gen
                    FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = p_tenant AND g.scope = v_gscope
                    FOR SHARE;
                ELSE
                    SELECT g.generation INTO v_gen
                    FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = p_tenant AND g.scope = v_gscope
                    FOR SHARE SKIP LOCKED;
                    IF NOT FOUND AND EXISTS (
                        SELECT 1 FROM bifrost_allocation.generation AS g WHERE g.tenant = p_tenant AND g.scope = v_gscope) THEN
                        RETURN QUERY SELECT 7::smallint, NULL::uuid, NULL::integer, NULL::timestamptz;
                        RETURN;
                    END IF;
                END IF;

                IF v_gen IS DISTINCT FROM p_expected_gen THEN
                    RETURN QUERY SELECT 11::smallint, NULL::uuid, NULL::integer, NULL::timestamptz;
                    RETURN;
                END IF;
            END IF;

            IF p_wait THEN
                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at
                INTO v_tid, v_run_id, v_run_gen, v_run_rev, v_status, v_active, v_lease, v_expires
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope
                FOR NO KEY UPDATE;
            ELSE
                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at
                INTO v_tid, v_run_id, v_run_gen, v_run_rev, v_status, v_active, v_lease, v_expires
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope
                FOR NO KEY UPDATE SKIP LOCKED;
            END IF;

            IF v_tid IS NULL THEN
                RETURN QUERY SELECT CASE WHEN NOT p_wait AND EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope)
                    THEN 7::smallint ELSE 10::smallint END, NULL::uuid, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            IF p_work_id IS NOT NULL THEN
                SELECT s.pool INTO v_slot_pool
                FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = p_work_id
                FOR UPDATE;

                IF v_lease IS NULL THEN
                    SELECT i.lease_expires_at, i.pool INTO v_intent_expires, v_intent_pool
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.lease_id = p_lease_id AND i.outcome_kind IS NULL
                      AND i.scope = v_gscope
                    FOR NO KEY UPDATE;
                    v_carrier := FOUND;
                END IF;
            END IF;

            IF p_carrier_pools IS NOT NULL THEN
                PERFORM 1
                FROM (
                    SELECT DISTINCT u.pool COLLATE "C" AS pool
                    FROM unnest(array_append(array_append(p_carrier_pools, v_slot_pool), v_intent_pool)) AS u(pool)
                    WHERE u.pool IS NOT NULL
                    ORDER BY 1
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1 FROM bifrost_allocation.pool AS p WHERE p.pool = k.pool FOR NO KEY UPDATE
                ) AS held;
            END IF;

            v_now := clock_timestamp();

            IF v_run_gen <> p_expected_gen THEN
                RETURN QUERY SELECT 11::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled', 'TimedOut', 'Rejected') THEN
                RETURN QUERY SELECT 12::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_run_rev <> p_expected_rev THEN
                RETURN QUERY SELECT 6::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF p_work_id IS NOT NULL THEN
                IF v_status <> 'Running'
                   OR (v_carrier AND (v_intent_expires <= v_now OR (v_active IS NOT NULL AND v_active <> p_work_id)))
                   OR (NOT v_carrier AND (v_active IS DISTINCT FROM p_work_id OR v_lease IS DISTINCT FROM p_lease_id
                                          OR v_expires IS NULL OR v_expires <= v_now)) THEN
                    RETURN QUERY SELECT 6::smallint, v_run_id, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF v_lease IS NOT NULL OR v_status NOT IN ('Running', 'Waiting') THEN
                RETURN QUERY SELECT 6::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_carrier THEN
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN v_now ELSE i.completed_at END,
                    outcome_reason = NULL
                WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.lease_id = p_lease_id AND i.outcome_kind IS NULL
                RETURNING i.revision, (i.fast_claim AND i.fast_lease_id IS NOT NULL), i.pool,
                          (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL)
                INTO v_i_rev, v_i_fast, v_i_pool, v_i_counted;

                IF NOT (v_i_fast AND v_i_rev = 1) THEN
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    VALUES (p_tenant, p_work_id, v_i_rev, 1, NULL, NULL, p_lease_id, v_now);
                END IF;

                IF v_i_counted THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_i_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            IF v_slot_pool IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = p_work_id;
                PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = p_expected_rev + 1,
                status = p_status,
                current_node = NULLIF(p_node, ''),
                current_effect_scope = NULLIF(p_effect_scope, ''),
                staged_dispatch = NULLIF(p_staged, '')::jsonb,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (v_run_id, p_expected_rev + 1, p_expected_gen, NULLIF(p_node, ''), NULLIF(p_effect_scope, ''), p_state::jsonb,
                    CASE WHEN p_loops = '{}' THEN '{}'::jsonb ELSE p_loops::jsonb END, NULLIF(p_staged, '')::jsonb, v_now);

            RETURN QUERY SELECT 1::smallint, v_run_id, p_expected_rev + 1, v_now;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.register_wait_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_work_id uuid,
            p_lease_id uuid,
            p_wait_kind smallint,
            p_wait_id uuid,
            p_node text,
            p_state text,
            p_loops text,
            p_staged text,
            p_pool text,
            p_delay interval DEFAULT NULL,
            p_deadline timestamptz DEFAULT NULL,
            p_wake_token uuid DEFAULT NULL,
            p_signal_name text DEFAULT NULL,
            p_payload_schema text DEFAULT NULL,
            p_required_grant text DEFAULT NULL,
            p_prompt text DEFAULT NULL,
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT true,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_code smallint,
            o_revision integer,
            o_now timestamptz,
            o_deadline timestamptz,
            o_signal_id text,
            o_signal_delivery_id text,
            o_signal_payload text,
            o_signal_actor text,
            o_signal_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_code smallint;
            v_run_id uuid;
            v_rev integer;
            v_now timestamptz;
            v_deadline timestamptz;
            v_sig_id text;
            v_sig_delivery text;
            v_sig_payload text;
            v_sig_actor text;
            v_sig_at timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_wait_kind NOT IN (2, 4, 5, 9)
               OR p_wait_id IS NULL
               OR (p_wait_kind = 2 AND p_delay IS NULL AND p_deadline IS NULL)
               OR (p_wait_kind = 4 AND COALESCE(p_signal_name, '') = '')
               OR (p_wait_kind <> 9 AND COALESCE(p_pool, '') = '')
               OR (p_delay IS NOT NULL AND p_deadline IS NOT NULL) THEN
                RETURN QUERY SELECT 15::smallint, NULL::integer, NULL::timestamptz, NULL::timestamptz,
                    NULL::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT k.o_code, k.o_run_id, k.o_revision, k.o_now
            INTO v_code, v_run_id, v_rev, v_now
            FROM bifrost_server.kernel_leave_step_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_work_id, p_lease_id,
                CASE WHEN p_wait_kind = 9 THEN 'ReviewRequired' ELSE 'Waiting' END,
                p_node, replace(p_wait_id::text, '-', ''), p_state, p_loops,
                CASE WHEN p_wait_kind = 5 AND p_delay IS NULL AND p_deadline IS NULL AND p_service_schema <> ''
                    THEN (COALESCE(NULLIF(p_staged, '')::jsonb, '{}'::jsonb) ||
                          jsonb_build_object('unboundedGrant', COALESCE(p_required_grant, ''), 'approvalPool', p_pool, 'unboundedVisit', p_wait_id))::text
                    ELSE p_staged END,
                p_check_generation, p_wait) AS k;

            IF v_code <> 1 THEN
                RETURN QUERY SELECT v_code, v_rev, v_now, NULL::timestamptz,
                    NULL::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz;
                RETURN;
            END IF;

            v_deadline := COALESCE(p_deadline, v_now + p_delay);
            PERFORM bifrost_server.open_visit_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, v_rev, p_node, p_pool,
                p_wait_kind, p_wait_id, v_deadline, p_wake_token, p_signal_name, p_payload_schema, p_required_grant, p_prompt, v_now);

            IF p_side_ord IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_now, ARRAY[0], ARRAY[v_run_id], ARRAY[0], ARRAY[p_tenant], ARRAY[p_wf_name], ARRAY[p_wf_ver], ARRAY[p_scope],
                    ARRAY[p_expected_gen], ARRAY[p_expected_rev],
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            IF p_work_id IS NULL AND p_expected_rev = 1 THEN
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver
                  AND q.scope = p_scope AND q.queue_kind = 0;
            END IF;

            IF p_wait_kind = 9 THEN
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;
            ELSE
                PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, v_rev, v_now);
            END IF;

            IF p_wait_kind = 4 THEN
                SELECT s.deduplication_id, COALESCE(s.delivery_id, s.deduplication_id), s.payload::text, s.actor, s.recorded_at
                INTO v_sig_id, v_sig_delivery, v_sig_payload, v_sig_actor, v_sig_at
                FROM bifrost_server.workflow_signal AS s
                WHERE s.tenant = p_tenant
                  AND s.workflow_name = p_wf_name
                  AND s.workflow_version = p_wf_ver
                  AND s.scope = p_scope
                  AND s.signal_name = p_signal_name
                  AND NOT s.consumed
                  AND (s.payload_schema = '' OR COALESCE(p_payload_schema, '') = '' OR s.payload_schema = p_payload_schema)
                  AND (s.awakeable_generation IS NULL OR s.awakeable_generation = p_expected_gen)
                ORDER BY s.signal_sequence ASC
                LIMIT 1;
            END IF;

            RETURN QUERY SELECT 1::smallint, v_rev, v_now, v_deadline, v_sig_id, v_sig_delivery, v_sig_payload, v_sig_actor, v_sig_at;
        END
        $kernel$;
        """;

    /// <summary>Commits one planned transition that is not a wait and not a composition: <c>commit_transition_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// One call is one exchange and one run. It serves each route that leaves a position with a plan that the host made
    /// before the call, with no transaction open: a rollback step (the next compensation dispatch, its retry, or the end of
    /// the rollback), the rollback that a parent begins at its wake, an operator rollback, the first transition of a start
    /// that the host inserted at revision 0, and the continuation of an overdue start. The successor is a dispatch (a node
    /// and an invocation) or an end (no node).
    /// </para>
    /// <para>
    /// Arguments: the service schema; the run key; the expected generation and revision; the expected claim
    /// <c>p_work_id</c> and <c>p_lease_id</c>, or two nulls; <c>p_from_succeeded</c>, which lets an operator rollback leave a
    /// <c>Succeeded</c> run; <c>p_close_kind</c> (0 none, 7 the child link <c>p_close_id</c>, 8 the join barrier
    /// <c>p_close_id</c>) for a parent that begins its rollback at its wake; the status, node, effect scope, state, loops and
    /// staged dispatch of the new checkpoint; the pool and invocation of a dispatch and <c>p_retry_delay</c>, which the
    /// function adds to its clock sample; the rollback row (<c>p_rb_id</c> null leaves it as it is); the side arrays; the
    /// recovery epoch.
    /// </para>
    /// <para>
    /// Locks: generation (shared), run, the child link or the join barrier, the slot of the active work. Then the clock is
    /// sampled one time. With a claim, the run must be <c>Running</c> and its lease must match the claim and end after the
    /// sample. With no claim, a lease that ends after the sample gives Busy; an expired lease gives back its slot in the
    /// commit. A link to close must be settled and not consumed, and a barrier to close must have no arm left. A side record
    /// of kind 6 marks a ledger entry as rolled back. The rollback row is inserted or updated in the same commit.
    /// </para>
    /// <para>
    /// Codes: 1 Applied (with the new revision and the sample), 6 Stale (the lease ended, another owner has it, the
    /// revision moved, or the visit to close moved), 7 Busy (a live lease of another owner), 10 NotFound, 11 Superseded,
    /// 12 Terminal, 15 Invalid. Only Applied writes.
    /// </para>
    /// <para>
    /// A work stop (DR-8 (e)) sets <c>p_stop_decision</c>: its claim is the expected revision and the active work
    /// <c>p_stop_work</c>, and the operator's authority replaces the lease test. It takes the generation row for update, as
    /// the other operator verbs do. In the same commit it records the stop decision on the run and the operator event, gives
    /// back the slot or removes the queue row, and, when the run ends, raises the generation on the row that it holds and
    /// keeps the stopped work and attempt on the run for the audit. A continuation that is not a dispatch rests at its node,
    /// and the pool that claims its queue row plans that position under the lease.
    /// </para>
    /// <para>
    /// A lapsed carrier (U-12, DR-8) sets <c>p_lapsed_invocation</c>: the allocator intent of a carried step whose admission
    /// window passed before any grant. Its claim is the expected revision and the intent: the run is <c>Running</c> at the
    /// expected generation with no lease and no active work, and the intent is of the generation scope and the generation of
    /// the run, was never granted, has no outcome, and its pending row has a deadline at or before the sample. The intent and
    /// its pending row are locked after the run and the slot, before the one sample. The commit deletes the pending row with
    /// the planned <c>DeadlineElapsed</c> transition, so the run leaves the carried position and the pool counts the row no
    /// more. A stale claim gives 6 and writes nothing. It takes no claim, no close, no rollback row and no work stop.
    /// </para>
    /// <para>
    /// The carrier forms (task 4.1, DR-8). <c>p_source_carrier</c> makes <c>p_work_id</c> and <c>p_lease_id</c> the lease of
    /// a carried step: the open allocator intent of the generation scope and the expected generation with that work, locked
    /// after the slot and before the sample. The run must be <c>Running</c> with no kernel lease, and the intent lease must end
    /// after the sample. The commit completes that intent (its outcome, and the pool count of a fast claim). <c>p_carrier</c>
    /// gives the allocator intent of a dispatch successor whose pool needs a carrier (the descriptor of
    /// <c>kernel_carrier_refusal_v1</c>). The pool rows of the successor, the slot and the source intent are locked in pool
    /// order before the sample. After the claim checks the successor passes the admission of the allocator: 16, 17 and 8
    /// write nothing. The successor then gets the intent and its pending row, and never a queue row. A retry delay goes in
    /// the descriptor as the delay of the first grant, so <c>p_carrier</c> excludes <c>p_retry_delay</c>.
    /// </para>
    /// </remarks>
    private const string CommitTransition = """
        CREATE FUNCTION bifrost_server.commit_transition_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_work_id uuid,
            p_lease_id uuid,
            p_from_succeeded boolean,
            p_close_kind smallint,
            p_close_id uuid,
            p_status text,
            p_node text,
            p_effect_scope text,
            p_state text,
            p_loops text,
            p_staged text,
            p_pool text,
            p_invocation uuid,
            p_retry_delay interval,
            p_rb_id uuid,
            p_rb_actor text,
            p_rb_reason text,
            p_rb_final text,
            p_rb_step bigint,
            p_rb_invocation uuid,
            p_rb_attempt integer,
            p_rb_completed boolean,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_stop_work uuid DEFAULT NULL,
            p_stop_decision uuid DEFAULT NULL,
            p_stop_actor text DEFAULT NULL,
            p_stop_reason text DEFAULT NULL,
            p_stop_meta text DEFAULT NULL,
            p_stop_attempt integer DEFAULT NULL,
            p_lapsed_invocation uuid DEFAULT NULL,
            p_source_carrier boolean DEFAULT false,
            p_carrier jsonb DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_revision integer, o_now timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_gscope text;
            v_gen bigint;
            v_tid tid;
            v_run_id uuid;
            v_run_gen bigint;
            v_run_rev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_slot_pool text;
            v_close_ok boolean := true;
            v_now timestamptz;
            v_node text := NULLIF(p_node, '');
            v_stop boolean := p_stop_decision IS NOT NULL;
            v_lapsed boolean := p_lapsed_invocation IS NOT NULL;
            v_lapsed_work uuid;
            v_lapsed_outcome smallint;
            v_lapsed_gen bigint;
            v_lapsed_scope text;
            v_lapsed_deadline timestamptz;
            v_lapsed_pending boolean := false;
            v_src boolean := COALESCE(p_source_carrier, false);
            v_si_lease uuid;
            v_si_expires timestamptz;
            v_si_scope text;
            v_si_gen bigint;
            v_si_pool text;
            v_i_rev bigint;
            v_i_fast boolean;
            v_i_counted boolean;
            v_refusal smallint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(COALESCE(p_loops, '{}'), 'jsonb')
               OR (COALESCE(p_staged, '') <> '' AND NOT pg_input_is_valid(p_staged, 'jsonb'))
               OR COALESCE(p_status, '') = ''
               OR p_close_kind NOT IN (0, 7, 8)
               OR (p_close_kind <> 0 AND p_close_id IS NULL)
               OR ((p_work_id IS NULL) <> (p_lease_id IS NULL))
               OR (v_node IS NOT NULL AND (p_invocation IS NULL OR COALESCE(p_pool, '') = ''))
               OR (v_stop AND (p_stop_work IS NULL OR p_work_id IS NOT NULL OR p_close_kind <> 0 OR p_from_succeeded
                               OR COALESCE(p_stop_actor, '') = '' OR p_stop_reason IS NULL))
               OR (NOT v_stop AND p_stop_work IS NOT NULL)
               OR (v_lapsed AND (v_stop OR p_work_id IS NOT NULL OR p_close_kind <> 0 OR p_from_succeeded OR p_rb_id IS NOT NULL))
               OR (v_src AND (p_work_id IS NULL OR v_stop OR v_lapsed OR p_close_kind <> 0 OR p_from_succeeded))
               OR (p_carrier IS NOT NULL AND (v_node IS NULL OR p_retry_delay IS NOT NULL)) THEN
                RETURN QUERY SELECT 15::smallint, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            IF v_stop THEN
                SELECT g.generation INTO v_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_gscope
                FOR NO KEY UPDATE;
            ELSE
                SELECT g.generation INTO v_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_gscope
                FOR SHARE;
            END IF;

            SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at
            INTO v_tid, v_run_id, v_run_gen, v_run_rev, v_status, v_active, v_lease, v_expires
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope
            FOR NO KEY UPDATE;

            IF v_tid IS NULL THEN
                RETURN QUERY SELECT 10::smallint, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            IF p_close_kind = 7 THEN
                PERFORM 1 FROM bifrost_server.workflow_child_link AS l WHERE l.call_id = p_close_id FOR UPDATE;
            ELSIF p_close_kind = 8 THEN
                PERFORM 1 FROM bifrost_server.workflow_join_barrier AS b WHERE b.barrier_id = p_close_id FOR UPDATE;
            END IF;

            IF v_active IS NOT NULL THEN
                SELECT s.pool INTO v_slot_pool
                FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = v_active
                FOR UPDATE;
            END IF;

            IF v_lapsed THEN
                SELECT i.work_id, i.outcome_kind, i.generation, i.scope
                INTO v_lapsed_work, v_lapsed_outcome, v_lapsed_gen, v_lapsed_scope
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.invocation_id = p_lapsed_invocation
                FOR UPDATE;

                SELECT true, p.dispatch_deadline INTO v_lapsed_pending, v_lapsed_deadline
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.tenant = p_tenant AND p.invocation_id = p_lapsed_invocation
                FOR UPDATE;
            END IF;

            IF v_src THEN
                SELECT i.lease_id, i.lease_expires_at, i.scope, i.generation, i.pool
                INTO v_si_lease, v_si_expires, v_si_scope, v_si_gen, v_si_pool
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.outcome_kind IS NULL
                FOR NO KEY UPDATE;
            END IF;

            IF p_carrier IS NOT NULL THEN
                PERFORM 1
                FROM (
                    SELECT DISTINCT u.pool COLLATE "C" AS pool
                    FROM unnest(ARRAY[p_pool, v_slot_pool, v_si_pool]) AS u(pool)
                    WHERE u.pool IS NOT NULL
                    ORDER BY 1
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1 FROM bifrost_allocation.pool AS p WHERE p.pool = k.pool FOR NO KEY UPDATE
                ) AS held;
            END IF;

            v_now := clock_timestamp();

            IF v_gen IS DISTINCT FROM p_expected_gen OR v_run_gen <> p_expected_gen THEN
                RETURN QUERY SELECT 11::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_status IN ('Completed', 'Failed', 'Cancelled', 'TimedOut', 'Rejected') OR (v_status = 'Succeeded' AND NOT p_from_succeeded) THEN
                RETURN QUERY SELECT 12::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_run_rev <> p_expected_rev THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_stop THEN
                IF v_status NOT IN ('Running', 'Waiting') OR v_active IS DISTINCT FROM p_stop_work THEN
                    RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF v_src THEN
                IF v_status <> 'Running' OR v_lease IS NOT NULL OR (v_active IS NOT NULL AND v_active <> p_work_id)
                   OR v_si_lease IS DISTINCT FROM p_lease_id OR v_si_expires IS NULL OR v_si_expires <= v_now
                   OR v_si_scope IS DISTINCT FROM v_gscope OR v_si_gen IS DISTINCT FROM p_expected_gen THEN
                    RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF p_work_id IS NOT NULL THEN
                IF v_status <> 'Running' OR v_active IS DISTINCT FROM p_work_id OR v_lease IS DISTINCT FROM p_lease_id
                   OR v_expires IS NULL OR v_expires <= v_now THEN
                    RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF v_lease IS NOT NULL AND v_expires > v_now THEN
                RETURN QUERY SELECT 7::smallint, v_run_rev, v_now;
                RETURN;
            ELSIF v_status NOT IN ('Running', 'Waiting', 'Succeeded') THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_lapsed AND (v_status <> 'Running' OR v_active IS NOT NULL OR v_lease IS NOT NULL
                             OR v_lapsed_scope IS DISTINCT FROM v_gscope OR v_lapsed_gen IS DISTINCT FROM p_expected_gen
                             OR v_lapsed_work IS NOT NULL OR v_lapsed_outcome IS NOT NULL
                             OR NOT COALESCE(v_lapsed_pending, false) OR v_lapsed_deadline > v_now) THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF p_close_kind = 7 THEN
                v_close_ok := EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_child_link AS l
                    WHERE l.call_id = p_close_id AND l.parent_run_id = v_run_id
                      AND l.terminal_outcome IS NOT NULL AND l.consumed_by_wait_id IS NULL);
            ELSIF p_close_kind = 8 THEN
                v_close_ok := EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_join_barrier AS b
                    WHERE b.barrier_id = p_close_id AND b.parent_run_id = v_run_id AND NOT b.joined AND b.remaining_arms = 0);
            END IF;

            IF NOT v_close_ok THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF p_carrier IS NOT NULL THEN
                v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_gscope, p_pool, p_carrier);
                IF v_refusal IS NOT NULL AND NOT (v_refusal = 17 AND p_carrier ? 'hold') THEN
                    RETURN QUERY SELECT v_refusal, v_run_rev, v_now;
                    RETURN;
                END IF;
            END IF;

            IF p_close_kind IN (7, 8) THEN
                PERFORM bifrost_server.stamp_settlements_v1(v_run_id, p_expected_rev);
            END IF;

            IF p_close_kind = 7 THEN
                UPDATE bifrost_server.workflow_child_link AS l
                SET consumed_by_wait_id = l.call_id,
                    select_rev = p_expected_rev,
                    select_key = nextval('bifrost_server.workflow_history_key')
                WHERE l.call_id = p_close_id;
            ELSIF p_close_kind = 8 THEN
                UPDATE bifrost_server.workflow_join_barrier AS b
                SET joined = true, joined_at = v_now,
                    history_rev = p_expected_rev,
                    history_key = nextval('bifrost_server.workflow_history_key')
                WHERE b.barrier_id = p_close_id;
            END IF;

            IF v_lapsed THEN
                DELETE FROM bifrost_allocation.workflow_pending AS p
                WHERE p.tenant = p_tenant AND p.invocation_id = p_lapsed_invocation;
            END IF;

            IF v_slot_pool IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = v_active;
                PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
            END IF;

            IF v_src THEN
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN v_now ELSE i.completed_at END,
                    outcome_reason = NULL
                WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.lease_id = p_lease_id AND i.outcome_kind IS NULL
                RETURNING i.revision, (i.fast_claim AND i.fast_lease_id IS NOT NULL),
                          (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL)
                INTO v_i_rev, v_i_fast, v_i_counted;

                IF NOT (v_i_fast AND v_i_rev = 1) THEN
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    VALUES (p_tenant, p_work_id, v_i_rev, 1, NULL, NULL, p_lease_id, v_now);
                END IF;

                IF v_i_counted THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_si_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = p_expected_rev + 1,
                status = p_status,
                current_node = v_node,
                current_effect_scope = NULLIF(p_effect_scope, ''),
                staged_dispatch = NULLIF(p_staged, '')::jsonb,
                active_work_id = CASE WHEN v_stop AND v_node IS NULL THEN v_active END,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = CASE WHEN v_stop AND v_node IS NULL THEN COALESCE(p_stop_attempt, 0) ELSE 0 END,
                stop_decision_id = CASE WHEN v_stop THEN p_stop_decision ELSE wr.stop_decision_id END,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            IF v_stop THEN
                IF v_node IS NULL THEN
                    UPDATE bifrost_allocation.generation AS g
                    SET generation = p_expected_gen + 1
                    WHERE g.tenant = p_tenant AND g.scope = v_gscope;
                END IF;

                INSERT INTO bifrost_server.workflow_operator_event
                    (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision,
                     target_node, target_deployment_id, recorded_at)
                VALUES (p_tenant, p_wf_name, p_wf_ver, p_scope, 'WorkStop', p_stop_actor, p_stop_reason, p_expected_gen,
                        CASE WHEN v_node IS NULL THEN p_expected_gen + 1 ELSE p_expected_gen END, p_expected_rev,
                        replace(p_stop_work::text, '-', ''), p_stop_meta, v_now);
            END IF;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (v_run_id, p_expected_rev + 1, p_expected_gen, v_node, NULLIF(p_effect_scope, ''), p_state::jsonb,
                    CASE WHEN COALESCE(p_loops, '{}') = '{}' THEN '{}'::jsonb ELSE p_loops::jsonb END, NULLIF(p_staged, '')::jsonb, v_now);

            IF v_node IS NOT NULL AND p_carrier IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;
                IF v_refusal = 17 THEN
                    INSERT INTO bifrost_server.workflow_admission_hold
                        (tenant, invocation_id, scope, generation, run_id, revision, group_id, group_revision, pool, carrier, parked_at)
                    VALUES (p_tenant, p_invocation, v_gscope, p_expected_gen, v_run_id, p_expected_rev + 1,
                            v_run_id, p_expected_rev + 1, p_pool, p_carrier, v_now);
                ELSIF NOT bifrost_server.kernel_carrier_write_v1(p_tenant, v_gscope, p_expected_gen, p_pool, p_invocation, p_carrier, v_now) THEN
                    RAISE EXCEPTION 'The intent of the successor exists already.' USING ERRCODE = 'BFK03';
                END IF;
            ELSIF v_node IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_queue AS q
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES (p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope, p_invocation, v_now, v_now + p_retry_delay,
                        CASE WHEN p_expected_rev = 0 THEN 0 ELSE 3 END::smallint)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = EXCLUDED.queue_kind;
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;
            END IF;

            IF p_rb_id IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_rollback AS rb
                    (run_id, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                     rollback_id, actor, reason, final_outcome, quiescing_fork_id, active_step_ord,
                     active_comp_invocation_id, active_attempt, completed, started_at, completed_at)
                VALUES (v_run_id, p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen,
                        p_rb_id, p_rb_actor, COALESCE(p_rb_reason, ''), COALESCE(p_rb_final, 'Cancelled'), NULL, p_rb_step,
                        p_rb_invocation, COALESCE(p_rb_attempt, 0), COALESCE(p_rb_completed, false), v_now,
                        CASE WHEN p_rb_completed THEN v_now END)
                ON CONFLICT (run_id) DO UPDATE
                SET quiescing_fork_id = NULL,
                    active_step_ord = EXCLUDED.active_step_ord,
                    active_comp_invocation_id = EXCLUDED.active_comp_invocation_id,
                    active_attempt = EXCLUDED.active_attempt,
                    completed = EXCLUDED.completed,
                    completed_at = CASE WHEN EXCLUDED.completed THEN v_now ELSE rb.completed_at END;
            END IF;

            IF p_side_ord IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_now, ARRAY[0], ARRAY[v_run_id], ARRAY[0], ARRAY[p_tenant], ARRAY[p_wf_name], ARRAY[p_wf_ver], ARRAY[p_scope],
                    ARRAY[p_expected_gen], ARRAY[p_expected_rev],
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY SELECT 1::smallint, p_expected_rev + 1, v_now;
        END
        $kernel$;
        """;

    /// <summary>Starts the children of a subworkflow node or the arms of a fork: <c>start_children_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// One call commits the state of the parent, the child links or the join barrier, the new runs and their start queue
    /// rows. It takes the same claim, locks and clock sample as <c>register_wait_v1</c>. <c>p_wait_kind</c> is 7 for
    /// children and 8 for a fork. <c>p_wait_id</c> is the call id of one child, the id of a child set or the barrier id.
    /// The <c>p_child_*</c> arrays have one position for each new run. A child needs a call id and an arm needs an index.
    /// <c>p_child_loops</c> gives the loop counters of the first checkpoint of each new run. A child or an arm whose first
    /// position is not a dispatch has no staged dispatch: the pool that claims its start row plans that position under the
    /// lease and commits it as the first transition of that run. An arm that ends at its entry is not a run, and the
    /// barrier counts only the arms that are runs.
    /// </para>
    /// <para>
    /// <c>p_consume_call_id</c> makes the call the refill of an open child set (DR-8). The parent waits and holds no lease,
    /// so the claim is the expected revision alone. The call marks that settled member as consumed, resolves the wait row
    /// of the expected revision with it as the winner, moves the members that are not consumed to the new wait id and the
    /// new revision, and starts the new members, which can be none. Then it computes the queue row again, so a member that
    /// is settled already and can win wakes the parent again. <c>p_members</c> is the member list that the wait row keeps
    /// for inspection. Locks in this mode: the run, then the open links of the parent in call id order, then the wait row.
    /// A child that is not a settled member of the open set raises SQLSTATE <c>BFK04</c>, and nothing commits.
    /// </para>
    /// <para>
    /// Codes: those of <c>register_wait_v1</c>, and 8 Conflict when a run with the key of a child exists already. If such a
    /// run appears after the check, the function raises SQLSTATE <c>BFK03</c> and commits nothing. The new runs are not
    /// locked runs of the transition, so the transition locks one existing run.
    /// </para>
    /// <para>
    /// <c>p_child_carrier</c> (task 4.1, DR-8) gives, for a child or an arm whose first dispatch is in a pool that needs a
    /// carrier, the allocator intent of that dispatch (the descriptor of <c>kernel_carrier_refusal_v1</c>). Such a run gets
    /// the intent and its pending row in the commit, and no start queue row. The pools of those intents are locked before
    /// the sample (<c>kernel_leave_step_v1</c>). Each intent passes the admission of the allocator after the runs of the call
    /// are inserted, in the order of the children, so the pending rows of the siblings count. A refusal raises SQLSTATE
    /// <c>BFK05</c> and nothing commits.
    /// </para>
    /// </remarks>
    private const string StartChildren = """
        CREATE FUNCTION bifrost_server.start_children_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_work_id uuid,
            p_lease_id uuid,
            p_wait_kind smallint,
            p_wait_id uuid,
            p_node text,
            p_state text,
            p_loops text,
            p_staged text,
            p_pool text,
            p_join_node text,
            p_eligible_ids uuid[],
            p_child_call_id uuid[],
            p_child_index integer[],
            p_child_item_key text[],
            p_child_wf_name text[],
            p_child_wf_ver integer[],
            p_child_scope text[],
            p_child_run_id uuid[],
            p_child_deployment_id text[],
            p_child_digest text[],
            p_child_format smallint[],
            p_child_node text[],
            p_child_effect_scope text[],
            p_child_state text[],
            p_child_staged text[],
            p_child_origin text[],
            p_child_invocation_id uuid[],
            p_child_pool text[],
            p_child_state_schema text[],
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT true,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_child_loops text[] DEFAULT NULL,
            p_consume_call_id uuid DEFAULT NULL,
            p_members text DEFAULT NULL,
            p_child_carrier jsonb[] DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_revision integer, o_now timestamptz, o_started integer)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_code smallint;
            v_run_id uuid;
            v_rev integer;
            v_now timestamptz;
            v_count integer := COALESCE(cardinality(p_child_run_id), 0);
            v_started integer;
            v_set boolean;
            v_prev_wait uuid;
            v_win_seq bigint;
            v_win_outcome text;
            v_carrier_pools text[];
            v_c record;
            v_cscope text;
            v_refusal smallint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_wait_kind NOT IN (7, 8) OR p_wait_id IS NULL OR COALESCE(p_pool, '') = ''
               OR (v_count = 0 AND p_consume_call_id IS NULL)
               OR (p_consume_call_id IS NOT NULL AND (p_wait_kind <> 7 OR p_work_id IS NOT NULL OR p_lease_id IS NOT NULL))
               OR (p_members IS NOT NULL AND NOT pg_input_is_valid(p_members, 'jsonb'))
               OR (p_wait_kind = 8 AND COALESCE(p_join_node, '') = '')
               OR EXISTS (
                   SELECT 1
                   FROM unnest(p_child_run_id, p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_state, p_child_staged,
                               p_child_origin, p_child_invocation_id, p_child_pool, p_child_call_id, p_child_index, p_child_loops)
                        AS c(run_id, wf_name, wf_ver, scope, state, staged, origin, invocation_id, pool, call_id, idx, loops)
                   WHERE c.run_id IS NULL OR c.wf_name IS NULL OR c.wf_ver IS NULL OR c.scope IS NULL OR c.invocation_id IS NULL
                      OR COALESCE(c.pool, '') = ''
                      OR c.state IS NULL OR NOT pg_input_is_valid(c.state, 'jsonb')
                      OR (COALESCE(c.loops, '') <> '' AND NOT pg_input_is_valid(c.loops, 'jsonb'))
                      OR (COALESCE(c.staged, '') <> '' AND NOT pg_input_is_valid(c.staged, 'jsonb'))
                      OR (COALESCE(c.origin, '') <> '' AND NOT pg_input_is_valid(c.origin, 'jsonb'))
                      OR (p_wait_kind = 7 AND c.call_id IS NULL)
                      OR (p_wait_kind = 8 AND c.idx IS NULL))
               OR (p_child_carrier IS NOT NULL AND (
                       cardinality(p_child_carrier) <> v_count
                       OR EXISTS (
                           SELECT 1
                           FROM unnest(p_child_node, p_child_carrier) AS c(node, carrier)
                           WHERE c.carrier IS NOT NULL AND (COALESCE(c.node, '') = '' OR jsonb_typeof(c.carrier) <> 'object')))) THEN
                RETURN QUERY SELECT 15::smallint, NULL::integer, NULL::timestamptz, 0;
                RETURN;
            END IF;

            IF p_child_carrier IS NOT NULL THEN
                SELECT array_agg(c.pool)
                INTO v_carrier_pools
                FROM unnest(p_child_pool, p_child_carrier) AS c(pool, carrier)
                WHERE c.carrier IS NOT NULL;
            END IF;

            IF EXISTS (
                SELECT 1
                FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope) AS c(wf_name, wf_ver, scope)
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = p_tenant AND wr.workflow_name = c.wf_name AND wr.workflow_version = c.wf_ver AND wr.scope = c.scope) THEN
                RETURN QUERY SELECT 8::smallint, NULL::integer, NULL::timestamptz, 0;
                RETURN;
            END IF;

            SELECT k.o_code, k.o_run_id, k.o_revision, k.o_now
            INTO v_code, v_run_id, v_rev, v_now
            FROM bifrost_server.kernel_leave_step_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_work_id, p_lease_id,
                'Waiting', p_node, replace(p_wait_id::text, '-', ''), p_state, p_loops, p_staged, p_check_generation, p_wait,
                p_carrier_pools => v_carrier_pools) AS k;

            IF v_code <> 1 THEN
                RETURN QUERY SELECT v_code, v_rev, v_now, 0;
                RETURN;
            END IF;

            IF p_wait_kind = 8 THEN
                INSERT INTO bifrost_server.workflow_join_barrier
                    (barrier_id, service_schema, parent_run_id, tenant, workflow_name, workflow_version, scope, generation,
                     parent_revision, fork_node, join_node, seed_state, loop_iterations, total_arms, remaining_arms, arm_states,
                     opened_at, pool)
                VALUES (p_wait_id, p_service_schema, v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen,
                        v_rev, p_node, p_join_node, p_state::jsonb, p_loops::jsonb, v_count, v_count, '[]'::jsonb, v_now, p_pool);
            ELSE
                v_set := v_count > 1 OR p_eligible_ids IS NOT NULL OR p_consume_call_id IS NOT NULL;
                IF p_consume_call_id IS NOT NULL THEN
                    PERFORM 1
                    FROM bifrost_server.workflow_child_link AS l
                    WHERE l.parent_run_id = v_run_id
                      AND l.parent_generation = p_expected_gen
                      AND l.parent_revision = p_expected_rev
                      AND l.consumed_by_wait_id IS NULL
                    ORDER BY l.call_id
                    FOR UPDATE;

                    UPDATE bifrost_server.workflow_child_wait AS w
                    SET winner_call_id = p_consume_call_id,
                        successor_cursor_id = p_wait_id,
                        resolved_at = v_now
                    WHERE w.parent_run_id = v_run_id
                      AND w.parent_revision = p_expected_rev
                      AND w.parent_generation = p_expected_gen
                      AND w.resolved_at IS NULL
                      AND NOT w.draining AND p_consume_call_id = ANY(w.eligible_ids)
                    RETURNING w.wait_id INTO v_prev_wait;

                    PERFORM bifrost_server.stamp_settlements_v1(v_run_id, p_expected_rev);

                    IF v_prev_wait IS NOT NULL THEN
                        UPDATE bifrost_server.workflow_child_link AS l
                        SET consumed_by_wait_id = v_prev_wait,
                            select_rev = p_expected_rev,
                            select_key = nextval('bifrost_server.workflow_history_key')
                        WHERE l.call_id = p_consume_call_id
                          AND l.parent_run_id = v_run_id
                          AND l.wait_id = v_prev_wait
                          AND l.terminal_outcome IS NOT NULL
                          AND l.consumed_by_wait_id IS NULL
                        RETURNING l.terminal_sequence, l.terminal_outcome INTO v_win_seq, v_win_outcome;
                    END IF;

                    IF v_win_outcome IS NULL THEN
                        RAISE EXCEPTION 'The child that this transition consumes is not a settled member of the open set.' USING ERRCODE = 'BFK04';
                    END IF;

                    UPDATE bifrost_server.workflow_child_wait AS w
                    SET winner_sequence = v_win_seq,
                        winner_outcome = v_win_outcome
                    WHERE w.wait_id = v_prev_wait;

                    UPDATE bifrost_server.workflow_child_link AS l
                    SET wait_id = p_wait_id,
                        parent_revision = v_rev
                    WHERE l.parent_run_id = v_run_id
                      AND l.wait_id = v_prev_wait
                      AND l.consumed_by_wait_id IS NULL;
                END IF;

                IF v_set THEN
                    INSERT INTO bifrost_server.workflow_child_wait
                        (wait_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version,
                         parent_scope, parent_generation, parent_node, parent_revision, members_json, eligible_ids, opened_at, pool)
                    VALUES (p_wait_id, p_service_schema, v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_node,
                            v_rev, COALESCE(p_members::jsonb, '[]'::jsonb), COALESCE(p_eligible_ids, ARRAY[]::uuid[]), v_now, p_pool);
                END IF;

                INSERT INTO bifrost_server.workflow_child_link
                    (call_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version, parent_scope,
                     parent_generation, parent_revision, parent_node, wait_id, item_key, child_workflow_name, child_workflow_version,
                     child_scope, child_generation, child_state_schema, created_at, parent_pool)
                SELECT c.call_id, p_service_schema, v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, v_rev, p_node,
                       CASE WHEN v_set THEN p_wait_id END, c.item_key, c.wf_name, c.wf_ver, c.scope, 1, COALESCE(c.state_schema, ''),
                       v_now, p_pool
                FROM unnest(p_child_call_id, p_child_item_key, p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_state_schema)
                     AS c(call_id, item_key, wf_name, wf_ver, scope, state_schema)
                ORDER BY c.call_id;
            END IF;

            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT p_tenant, d.gscope, 1
            FROM (
                SELECT DISTINCT (CASE WHEN p_service_schema = '' THEN 'wf:' || c.wf_name || '@' || c.wf_ver::text || ':' || c.scope ELSE c.scope END) COLLATE "C" AS gscope
                FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope) AS c(wf_name, wf_ver, scope)
            ) AS d
            ORDER BY d.gscope
            ON CONFLICT (tenant, scope) DO NOTHING;

            WITH input AS MATERIALIZED (
                SELECT c.pos, c.wf_name COLLATE "C" AS wf_name, c.wf_ver, c.scope COLLATE "C" AS scope, c.run_id, c.deployment_id, c.digest,
                       COALESCE(c.format, 0::smallint) AS format, NULLIF(c.node, '') AS node, c.effect_scope, c.state,
                       NULLIF(c.staged, '')::jsonb AS staged, NULLIF(c.origin, '')::jsonb AS origin, c.invocation_id, c.pool,
                       COALESCE(NULLIF(c.loops, '')::jsonb, '{}'::jsonb) AS loops, c.carrier
                FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_run_id, p_child_deployment_id, p_child_digest,
                            p_child_format, p_child_node, p_child_effect_scope, p_child_state, p_child_staged, p_child_origin,
                            p_child_invocation_id, p_child_pool, p_child_loops, p_child_carrier)
                     WITH ORDINALITY AS c(wf_name, wf_ver, scope, run_id, deployment_id, digest, format, node, effect_scope, state,
                                          staged, origin, invocation_id, pool, loops, carrier, pos)
                WHERE c.run_id IS NOT NULL
            ),
            inserted AS MATERIALIZED (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status,
                    current_node, current_effect_scope, staged_dispatch, started_at, updated_at, service_schema, run_origin, format)
                SELECT p_tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id, COALESCE(inp.deployment_id, ''), COALESCE(inp.digest, ''),
                       1, 1, 'Running', inp.node, CASE WHEN inp.node IS NOT NULL THEN inp.effect_scope END, inp.staged,
                       v_now, v_now, p_service_schema, inp.origin, inp.format
                FROM input AS inp
                ORDER BY inp.wf_name, inp.wf_ver, inp.scope, inp.pos
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                RETURNING run_id
            ),
            checkpoints AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ins.run_id, 1, 1, inp.node, CASE WHEN inp.node IS NOT NULL THEN inp.effect_scope END, inp.state::jsonb,
                       inp.loops, inp.staged, v_now
                FROM inserted AS ins
                JOIN input AS inp ON inp.run_id = ins.run_id
            ),
            queued AS (
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT inp.pool, p_tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.invocation_id, v_now, NULL, 0
                FROM inserted AS ins
                JOIN input AS inp ON inp.run_id = ins.run_id
                WHERE inp.carrier IS NULL
                ORDER BY inp.wf_name, inp.wf_ver, inp.scope
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            )
            SELECT count(*)::integer INTO v_started FROM inserted;

            IF v_started <> v_count THEN
                RAISE EXCEPTION 'A child run of this transition exists already.' USING ERRCODE = 'BFK03';
            END IF;

            IF v_carrier_pools IS NOT NULL THEN
                BEGIN
                    FOR v_c IN
                        SELECT c.wf_name, c.wf_ver, c.scope, c.pool, c.invocation_id, c.carrier
                        FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_pool, p_child_invocation_id, p_child_carrier)
                             WITH ORDINALITY AS c(wf_name, wf_ver, scope, pool, invocation_id, carrier, pos)
                        WHERE c.carrier IS NOT NULL
                        ORDER BY c.pos
                    LOOP
                        v_cscope := CASE WHEN p_service_schema = '' THEN 'wf:' || v_c.wf_name || '@' || v_c.wf_ver::text || ':' || v_c.scope ELSE v_c.scope END;
                        v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_cscope, v_c.pool, v_c.carrier);
                        IF v_refusal = 17 AND v_c.carrier ? 'hold' THEN
                            RAISE EXCEPTION 'Pending capacity unavailable' USING ERRCODE = 'BFK17';
                        ELSIF v_refusal IS NOT NULL THEN
                            RAISE EXCEPTION 'The pool of a child refused its carrier with code %.', v_refusal USING ERRCODE = 'BFK05';
                        END IF;

                        IF NOT bifrost_server.kernel_carrier_write_v1(p_tenant, v_cscope, 1, v_c.pool, v_c.invocation_id, v_c.carrier, v_now) THEN
                            RAISE EXCEPTION 'The intent of a child exists already.' USING ERRCODE = 'BFK03';
                        END IF;
                    END LOOP;
                EXCEPTION WHEN SQLSTATE 'BFK17' THEN
                    INSERT INTO bifrost_server.workflow_admission_hold
                        (tenant, invocation_id, scope, generation, run_id, revision, group_id, group_revision, pool, carrier, parked_at)
                    SELECT p_tenant, c.invocation_id, c.scope, 1, c.run_id, 1, v_run_id, v_rev, c.pool, c.carrier, v_now
                    FROM unnest(p_child_run_id, p_child_scope, p_child_pool, p_child_invocation_id, p_child_carrier)
                         AS c(run_id, scope, pool, invocation_id, carrier)
                    WHERE c.carrier IS NOT NULL;
                END;
            END IF;

            IF p_work_id IS NULL AND p_expected_rev = 1 THEN
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver
                  AND q.scope = p_scope AND q.queue_kind = 0;
            END IF;

            IF p_consume_call_id IS NOT NULL THEN
                PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, v_rev, v_now);
            END IF;

            IF p_side_ord IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_now, ARRAY[0], ARRAY[v_run_id], ARRAY[0], ARRAY[p_tenant], ARRAY[p_wf_name], ARRAY[p_wf_ver], ARRAY[p_scope],
                    ARRAY[p_expected_gen], ARRAY[p_expected_rev],
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY SELECT 1::smallint, v_rev, v_now, v_started;
        END
        $kernel$;
        """;

    /// <summary>Moves a waiting run to its successor: <c>kernel_advance_waiting_v1</c>.</summary>
    /// <remarks>
    /// The apply function calls it with the run lock held and with its clock sample. A dispatch successor with a reserved
    /// place locks the pool row, counts the room and, with room, grants the lease in the same commit (the lease ends at the
    /// sample plus the lease duration); without room or without a reserved place it writes a continuation queue row. A wait
    /// successor opens its visit and computes the queue row. Any other successor removes the queue row. It returns
    /// <c>o_admitted</c> and the lease expiry. A dispatch successor with <c>p_carrier</c> (task 4.1, DR-8) locks its pool row,
    /// passes the admission of the allocator (<c>kernel_carrier_refusal_v1</c>) and gets the intent and its pending row with
    /// no queue row and no lease. A refusal raises SQLSTATE <c>BFK05</c>, so nothing of the call commits and the input stays.
    /// </remarks>
    private const string AdvanceWaiting = """
        CREATE FUNCTION bifrost_server.kernel_advance_waiting_v1(
            p_service_schema text,
            p_run_id uuid,
            p_tid tid,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_generation bigint,
            p_prev_rev integer,
            p_next_status text,
            p_next_node text,
            p_next_effect_scope text,
            p_state text,
            p_loops text,
            p_staged text,
            p_wait_kind smallint,
            p_wait_id uuid,
            p_wait_deadline timestamptz,
            p_wake_token uuid,
            p_wait_name text,
            p_wait_schema text,
            p_wait_grant text,
            p_wait_prompt text,
            p_pool text,
            p_next_invocation uuid,
            p_next_work uuid,
            p_next_lease uuid,
            p_reserved boolean,
            p_workflow_capacity integer,
            p_tenant_capacity integer,
            p_pool_limit integer,
            p_tenant_limit integer,
            p_lease interval,
            p_virtual_policy text,
            p_now timestamptz,
            p_carrier jsonb DEFAULT NULL)
        RETURNS TABLE (o_admitted boolean, o_lease_expires_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_admit boolean := false;
            v_expires timestamptz := NULL;
            v_room integer := 0;
            v_tenant_open integer := 0;
            v_dispatch boolean := p_next_status = 'Running' AND COALESCE(p_next_node, '') <> '';
            v_effect text;
            v_carried boolean := p_next_status = 'Running' AND COALESCE(p_next_node, '') <> '' AND p_carrier IS NOT NULL;
            v_gscope text;
            v_refusal smallint;
        BEGIN
            v_effect := CASE
                WHEN p_next_status = 'Waiting' AND p_wait_id IS NOT NULL THEN replace(p_wait_id::text, '-', '')
                WHEN COALESCE(p_next_node, '') <> '' THEN NULLIF(p_next_effect_scope, '') END;
            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            IF v_carried THEN
                PERFORM 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR NO KEY UPDATE;

                v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_gscope, p_pool, p_carrier);
                IF v_refusal IS NOT NULL AND NOT (v_refusal = 17 AND p_carrier ? 'hold') THEN
                    RAISE EXCEPTION 'The pool of the successor refused its carrier with code %.', v_refusal USING ERRCODE = 'BFK05';
                END IF;
            ELSIF v_dispatch AND COALESCE(p_reserved, false) THEN
                PERFORM 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR NO KEY UPDATE;

                SELECT greatest(0, p_pool_limit - (p.active_count + (
                    SELECT count(*)::int FROM (
                        SELECT 1 FROM bifrost_allocation.open_work AS oi
                        WHERE oi.pool = p_pool
                        LIMIT p_pool_limit
                    ) AS po
                )))
                INTO v_room
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                  AND p.workflow_capacity = p_workflow_capacity
                  AND p.workflow_tenant_capacity = p_tenant_capacity
                  AND COALESCE(p.virtual_policy, '') = COALESCE(p_virtual_policy, '')
                  AND p.relaxed_version = 0
                  AND coalesce(p.fairness_pending, 0) = 0
                  AND coalesce(p.fairness_concurrency, 0) = 0
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -2)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -1)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe >= 0)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = p_pool AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = p_pool AND wq.not_before IS NOT NULL AND wq.not_before <= p_now AND wq.queue_kind IN (0, 1, 3));

                IF COALESCE(v_room, 0) > 0 THEN
                    IF p_tenant_limit < p_pool_limit THEN
                        SELECT coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = p_pool AND pta.tenant = p_tenant), 0)
                               + (SELECT count(*)::int FROM (
                                   SELECT 1 FROM bifrost_allocation.open_work AS ti
                                   WHERE ti.pool = p_pool AND ti.tenant = p_tenant
                                     AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= p_now)
                                   LIMIT p_tenant_limit) AS trows)
                        INTO v_tenant_open;
                    END IF;

                    IF v_tenant_open < p_tenant_limit THEN
                        v_admit := true;
                        v_expires := p_now + p_lease;
                    END IF;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = p_prev_rev + 1,
                status = p_next_status,
                current_node = NULLIF(p_next_node, ''),
                current_effect_scope = v_effect,
                run_origin = CASE WHEN v_dispatch AND p_service_schema <> '' AND wr.operation_key IS NULL
                        AND wr.run_origin ? 'initial' AND NOT wr.run_origin ? 'i' AND NULLIF(p_staged, '')::jsonb ? 'i'
                    THEN wr.run_origin || jsonb_build_object('i', p_staged::jsonb->'i') ELSE wr.run_origin END,
                staged_dispatch = NULLIF(p_staged, '')::jsonb,
                active_work_id = CASE WHEN v_admit THEN p_next_work END,
                lease_id = CASE WHEN v_admit THEN p_next_lease END,
                lease_expires_at = v_expires,
                attempt = 0,
                updated_at = p_now
            WHERE wr.ctid = p_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (p_run_id, p_prev_rev + 1, p_generation, NULLIF(p_next_node, ''), v_effect, p_state::jsonb,
                    CASE WHEN COALESCE(p_loops, '{}') = '{}' THEN '{}'::jsonb ELSE p_loops::jsonb END,
                    NULLIF(p_staged, '')::jsonb, p_now);

            IF v_carried THEN
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = p_tenant AND wq.workflow_name = p_wf_name AND wq.workflow_version = p_wf_ver AND wq.scope = p_scope;
                IF v_refusal = 17 THEN
                    INSERT INTO bifrost_server.workflow_admission_hold
                        (tenant, invocation_id, scope, generation, run_id, revision, group_id, group_revision, pool, carrier, parked_at)
                    VALUES (p_tenant, p_next_invocation, v_gscope, p_generation, p_run_id, p_prev_rev + 1,
                            p_run_id, p_prev_rev + 1, p_pool, p_carrier, p_now);
                ELSIF NOT bifrost_server.kernel_carrier_write_v1(p_tenant, v_gscope, p_generation, p_pool, p_next_invocation, p_carrier, p_now) THEN
                    RAISE EXCEPTION 'The intent of the successor exists already.' USING ERRCODE = 'BFK03';
                END IF;
            ELSIF v_admit THEN
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = p_tenant AND wq.workflow_name = p_wf_name AND wq.workflow_version = p_wf_ver AND wq.scope = p_scope;

                INSERT INTO bifrost_server.workflow_slot
                    (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                VALUES (p_tenant, p_next_work, p_next_invocation, p_pool, p_wf_name, p_wf_ver, p_scope, p_now);

                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + 1
                WHERE p.pool = p_pool;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES (p_pool, p_tenant, 1)
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
            ELSIF v_dispatch THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES (p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope, p_next_invocation, p_now, NULL, 3)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = NULL,
                    queue_kind = 3;
            ELSIF p_next_status = 'Waiting' THEN
                PERFORM bifrost_server.open_visit_v1(
                    p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_generation, p_prev_rev + 1, p_next_node, p_pool,
                    p_wait_kind, p_wait_id, p_wait_deadline, p_wake_token, p_wait_name, p_wait_schema, p_wait_grant, p_wait_prompt, p_now);
                PERFORM bifrost_server.sync_wait_queue_v1(
                    p_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_generation, p_prev_rev + 1, p_now);
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = p_tenant AND wq.workflow_name = p_wf_name AND wq.workflow_version = p_wf_ver AND wq.scope = p_scope;
            END IF;

            RETURN QUERY SELECT v_admit, v_expires;
        END
        $kernel$;
        """;

    /// <summary>Applies approvals, signals, timers and parent wakes to waiting runs: <c>apply_wait_inputs_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// One call is one exchange for at most 128 items; a larger batch raises <c>BFK01</c>, and a batch over
    /// <c>p_byte_limit</c> raises <c>BFK02</c>. Each item gets one result row, and no item changes the result of another.
    /// </para>
    /// <para>
    /// Item arrays: <c>p_ord</c> (unique in the call), the run key, <c>p_expected_gen</c> (the expected claim, or null),
    /// <c>p_expected_rev</c> (null sends the input with no proposal), <c>p_kind</c> (1 approval decision, 2 signal, 3 timer,
    /// 4 parent wake, 5 discard a buffered signal), <c>p_visit_id</c>, <c>p_input_id</c> (decision id, signal delivery id,
    /// wake token, or the call id of one child), <c>p_input_name</c> (<c>Approved</c> or <c>Rejected</c>; the signal name;
    /// <c>Sleep</c>, <c>SignalTimeout</c> or <c>ApprovalTimeout</c>; <c>Child</c> or <c>Join</c>), the signal schema,
    /// fingerprint, payload and adapter digest, the actor, and <c>p_store</c> (store the signal after three lost races).
    /// <c>p_grant_ord</c> and <c>p_grant</c> pair an item with each grant of its actor. The proposal arrays give the
    /// successor: status, node, effect scope, state, loops, staged dispatch; for a wait its kind (2, 4, 5), visit id, signal
    /// name, schema, grant, prompt, delay or deadline and wake token; for a dispatch its invocation, work and lease ids, the
    /// reserved flag and the pool. The scalars give the pool limits, the lease duration, <c>p_check_generation</c>,
    /// <c>p_wait</c>, the digests that the host holds, the side arrays and the recovery epoch.
    /// </para>
    /// <para>
    /// Locks, by phase over the whole batch: generation rows by tenant and scope (shared, <c>SKIP LOCKED</c>), then run rows
    /// by run key (<c>SKIP LOCKED</c>), then the visit rows of the taken runs (timers, approvals, signal cursors, child links,
    /// join barriers, each kind in id order), then their signal rows. The function waits for a visit row or a signal row,
    /// but only for a run that it holds. Then the clock is sampled one time. Then, for each item in run key order, the
    /// successor takes the queue, slot, pool and tenant count rows. A later statement tells a locked row from a missing one,
    /// and it runs only for an item whose row was not taken.
    /// </para>
    /// <para>
    /// Codes. 1 Applied: the input and the successor are committed; a signal wait successor also returns the oldest eligible
    /// buffered signal. 2 Duplicate: the input is recorded and the run left the visit, or the same signal is stored already
    /// and not yet consumed. 3 DecidedNotAdvanced: a decision is
    /// saved and the run still waits; the saved outcome, decision id, actor and time come back with a snapshot, and a call
    /// with that decision id applies it with no deadline test. 4 Buffered: the signal is stored, with a run-ready row when a
    /// pending visit can take it. 5 WaitingForDecision: the run waits for this input; a snapshot comes back and nothing is
    /// stored. 6 Stale: the run moved; a snapshot comes back. 7 Busy. 8 Conflict: the same identity with other content, or
    /// another outcome for a decided approval. 9 Forbidden: the actor has not the required grant. 10 NotFound.
    /// 11 Superseded: the generation moved. 12 Terminal. 13 Expired: the deadline is at or before the sample.
    /// 14 NotDue: the timer or the parent input is not ready. 15 Invalid: a payload or a proposal that cannot be read.
    /// </para>
    /// <para>
    /// A signal item whose run row or generation row another session holds is Busy only when the stored signal row cannot
    /// answer it (U-17). After the clock sample, and with no lock and no write, the function reads the signal row with the
    /// same delivery id: other content is 8 Conflict, and a consumed signal is 2 Duplicate with its cursor. These are the
    /// first two answers of the locked path, and they depend only on that row, whose identity and content do not change. So
    /// a replay of a signal that a busy run consumed gets its receipt, and a changed replay conflicts. A signal that is
    /// stored and not consumed stays Busy, because its locked answer depends on the run.
    /// </para>
    /// <para>
    /// A proposal with the status <c>ReviewRequired</c> is a decision failure: the input is kept (the signal stays
    /// buffered, the decision stays saved), the run moves to review, and the reason is a side record of kind 5. A snapshot
    /// has the status, node, state, loops, staged dispatch, origin, deployment, digest and format of the run, the visit, and
    /// the program bytes when the digest is not in <c>p_held_digests</c>.
    /// </para>
    /// <para>
    /// <c>p_next_carrier</c> (task 4.1, DR-8) gives, for a dispatch successor whose pool needs a carrier, its allocator
    /// intent. Such an item has no reserved slot. <c>kernel_advance_waiting_v1</c> writes the intent in place of the queue
    /// row, and raises <c>BFK05</c> when the pool refuses it.
    /// </para>
    /// </remarks>
    private const string ApplyWaitInputs = """
        CREATE FUNCTION bifrost_server.apply_wait_inputs_v1(
            p_service_schema text,
            p_pool text,
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_kind smallint[],
            p_visit_id uuid[],
            p_input_id text[],
            p_input_name text[],
            p_input_schema text[] DEFAULT NULL,
            p_input_sha text[] DEFAULT NULL,
            p_input_payload text[] DEFAULT NULL,
            p_actor text[] DEFAULT NULL,
            p_adapter_digest text[] DEFAULT NULL,
            p_store boolean[] DEFAULT NULL,
            p_grant_ord integer[] DEFAULT NULL,
            p_grant text[] DEFAULT NULL,
            p_next_status text[] DEFAULT NULL,
            p_next_node text[] DEFAULT NULL,
            p_next_effect_scope text[] DEFAULT NULL,
            p_state text[] DEFAULT NULL,
            p_loops text[] DEFAULT NULL,
            p_staged text[] DEFAULT NULL,
            p_wait_kind smallint[] DEFAULT NULL,
            p_wait_id uuid[] DEFAULT NULL,
            p_wait_name text[] DEFAULT NULL,
            p_wait_schema text[] DEFAULT NULL,
            p_wait_grant text[] DEFAULT NULL,
            p_wait_prompt text[] DEFAULT NULL,
            p_wait_delay interval[] DEFAULT NULL,
            p_wait_deadline timestamptz[] DEFAULT NULL,
            p_wake_token uuid[] DEFAULT NULL,
            p_next_invocation uuid[] DEFAULT NULL,
            p_next_work uuid[] DEFAULT NULL,
            p_next_lease uuid[] DEFAULT NULL,
            p_reserved boolean[] DEFAULT NULL,
            p_next_pool text[] DEFAULT NULL,
            p_workflow_capacity integer DEFAULT 0,
            p_tenant_capacity integer DEFAULT 0,
            p_pool_limit integer DEFAULT 0,
            p_tenant_limit integer DEFAULT 0,
            p_lease interval DEFAULT NULL,
            p_virtual_policy text DEFAULT 'fifo:1',
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_held_digests text[] DEFAULT NULL,
            p_byte_limit integer DEFAULT 16777216,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_next_carrier jsonb[] DEFAULT NULL)
        RETURNS TABLE (
            o_ord integer,
            o_code smallint,
            o_generation bigint,
            o_revision integer,
            o_now timestamptz,
            o_admitted boolean,
            o_lease_expires_at timestamptz,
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
            o_input_id text,
            o_input_name text,
            o_input_payload text,
            o_input_actor text,
            o_input_at timestamptz,
            o_program bytea,
            o_visit_opened_at timestamptz)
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
            v_gscope text;
            v_gen bigint;
            v_tid tid;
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
            v_snap boolean;
            v_advance boolean;
            v_at_visit boolean;
            v_proposal boolean;
            v_review boolean;
            v_visit uuid;
            v_deadline timestamptz;
            v_token uuid;
            v_vschema text;
            v_vopened timestamptz;
            v_vname text;
            v_live boolean;
            v_older boolean;
            v_sig_exists boolean;
            v_sig_schema text;
            v_sig_sha text;
            v_sig_cursor uuid;
            v_sig_consumed boolean;
            v_sig_name text;
            v_sig_seq bigint;
            v_wa bifrost_server.workflow_approval%ROWTYPE;
            v_tm bifrost_server.workflow_timer%ROWTYPE;
            v_sc bifrost_server.workflow_signal_cursor%ROWTYPE;
            v_jb bifrost_server.workflow_join_barrier%ROWTYPE;
            v_ready integer;
            v_links integer;
            v_admit boolean;
            v_expires timestamptz;
            v_bytes bigint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            IF cardinality(p_ord) > 128 THEN
                RAISE EXCEPTION 'A wait-input batch has at most 128 items.' USING ERRCODE = 'BFK01';
            END IF;

            SELECT COALESCE(sum(octet_length(u.payload)), 0) + COALESCE(sum(octet_length(u.state)), 0)
            INTO v_bytes
            FROM unnest(p_input_payload, p_state) AS u(payload, state);
            IF v_bytes > p_byte_limit THEN
                RAISE EXCEPTION 'A wait-input batch is over its byte limit.' USING ERRCODE = 'BFK02';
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
                        SELECT 1 FROM bifrost_allocation.generation AS g0
                        WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                        FOR SHARE
                    ) AS g;
                END IF;

                PERFORM 1
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1 FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver AND wr0.scope = k.scope
                    FOR NO KEY UPDATE
                ) AS r;
            END IF;

            IF p_check_generation THEN
                SELECT array_agg(k.pos), array_agg(g.generation)
                INTO v_g_pos, v_g_gens
                FROM (
                    SELECT u.pos, u.tenant COLLATE "C" AS tenant,
                           (CASE WHEN p_service_schema = '' THEN 'wf:' || u.wf_name || '@' || u.wf_ver::text || ':' || u.scope ELSE u.scope END) COLLATE "C" AS gscope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
                    ORDER BY 2, 3, 1
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT g0.generation FROM bifrost_allocation.generation AS g0
                    WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                    FOR SHARE SKIP LOCKED
                ) AS g;
            END IF;

            SELECT array_agg(k.pos)
            INTO v_r_pos
            FROM (
                SELECT u.pos, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
                ORDER BY 2, 3, 4, 5, 1
                OFFSET 0
            ) AS k
            CROSS JOIN LATERAL (
                SELECT 1 FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver AND wr0.scope = k.scope
                FOR NO KEY UPDATE SKIP LOCKED
            ) AS r;

            IF 1 = ANY(p_kind) OR 3 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_timer AS t
                WHERE t.timer_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 3 AND u.name = 'Sleep')
                ORDER BY t.timer_id
                FOR UPDATE;

                PERFORM 1
                FROM bifrost_server.workflow_approval AS wa
                WHERE wa.approval_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND (u.kind = 1 OR (u.kind = 3 AND u.name = 'ApprovalTimeout')))
                ORDER BY wa.approval_id
                FOR UPDATE;
            END IF;

            IF 2 = ANY(p_kind) OR 3 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_signal_cursor AS sc
                WHERE sc.cursor_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 3 AND u.name = 'SignalTimeout'
                    UNION ALL
                    SELECT sc0.cursor_id
                    FROM unnest(p_kind, p_tenant, p_wf_name, p_wf_ver, p_scope, p_input_name)
                         WITH ORDINALITY AS u(kind, tenant, wf_name, wf_ver, scope, name, pos)
                    JOIN bifrost_server.workflow_run AS wr
                      ON wr.tenant = u.tenant AND wr.workflow_name = u.wf_name AND wr.workflow_version = u.wf_ver AND wr.scope = u.scope
                    JOIN bifrost_server.workflow_signal_cursor AS sc0
                      ON sc0.tenant = wr.tenant AND sc0.workflow_name = wr.workflow_name AND sc0.workflow_version = wr.workflow_version
                     AND sc0.scope = wr.scope AND sc0.generation = wr.generation AND sc0.revision = wr.revision
                     AND sc0.signal_name = u.name AND sc0.status = 'Pending'
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 2)
                ORDER BY sc.cursor_id
                FOR UPDATE;
            END IF;

            IF 4 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_child_link AS l
                WHERE l.call_id IN (
                    SELECT l0.call_id
                    FROM unnest(p_kind, p_input_name, p_visit_id, p_tenant, p_wf_name, p_wf_ver, p_scope)
                         WITH ORDINALITY AS u(kind, name, visit_id, tenant, wf_name, wf_ver, scope, pos)
                    JOIN bifrost_server.workflow_run AS wr
                      ON wr.tenant = u.tenant AND wr.workflow_name = u.wf_name AND wr.workflow_version = u.wf_ver AND wr.scope = u.scope
                    JOIN bifrost_server.workflow_child_link AS l0
                      ON l0.parent_run_id = wr.run_id AND (l0.wait_id = u.visit_id OR l0.call_id = u.visit_id)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 4 AND u.name = 'Child')
                ORDER BY l.call_id
                FOR UPDATE;

                PERFORM 1
                FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.barrier_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 4 AND u.name = 'Join')
                ORDER BY b.barrier_id
                FOR UPDATE;
            END IF;

            IF 2 = ANY(p_kind) OR 5 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_signal AS s
                WHERE (s.tenant, s.workflow_name, s.workflow_version, s.scope, s.deduplication_id) IN (
                    SELECT u.tenant, u.wf_name, u.wf_ver, u.scope, u.input_id
                    FROM unnest(p_kind, p_tenant, p_wf_name, p_wf_ver, p_scope, p_input_id)
                         WITH ORDINALITY AS u(kind, tenant, wf_name, wf_ver, scope, input_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind IN (2, 5))
                ORDER BY s.tenant, s.workflow_name, s.workflow_version, s.scope, s.deduplication_id
                FOR UPDATE;
            END IF;

            v_now := clock_timestamp();

            FOR it IN
                SELECT u.*
                FROM unnest(
                    p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_kind, p_visit_id, p_input_id,
                    p_input_name, p_input_schema, p_input_sha, p_input_payload, p_actor, p_adapter_digest, p_store,
                    p_next_status, p_next_node, p_next_effect_scope, p_state, p_loops, p_staged,
                    p_wait_kind, p_wait_id, p_wait_name, p_wait_schema, p_wait_grant, p_wait_prompt, p_wait_delay, p_wait_deadline,
                    p_wake_token, p_next_invocation, p_next_work, p_next_lease, p_reserved, p_next_pool)
                    WITH ORDINALITY AS u(
                        ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, kind, visit_id, input_id,
                        input_name, input_schema, input_sha, input_payload, actor, adapter_digest, store,
                        next_status, next_node, next_effect_scope, state, loops, staged,
                        wait_kind, wait_id, wait_name, wait_schema, wait_grant, wait_prompt, wait_delay, wait_deadline,
                        wake_token, next_invocation, next_work, next_lease, reserved, next_pool, pos)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.pos
            LOOP
                o_ord := it.ord; o_code := NULL; o_generation := NULL; o_revision := NULL; o_now := v_now;
                o_admitted := false; o_lease_expires_at := NULL; o_status := NULL; o_node := NULL; o_effect_scope := NULL;
                o_state := NULL; o_loops := NULL; o_staged := NULL; o_origin := NULL; o_deployment_id := NULL;
                o_graph_digest := NULL; o_format := NULL; o_visit_id := NULL; o_visit_deadline := NULL;
                o_visit_wake_token := NULL; o_input_id := NULL; o_input_name := NULL; o_input_payload := NULL;
                o_input_actor := NULL; o_input_at := NULL; o_program := NULL; o_visit_opened_at := NULL;
                v_snap := false; v_advance := false;
                v_proposal := it.expected_rev IS NOT NULL;
                v_review := v_proposal AND it.next_status = 'ReviewRequired';

                IF it.kind IS NULL OR it.kind NOT IN (1, 2, 3, 4, 5)
                   OR it.tenant IS NULL OR it.wf_name IS NULL OR it.wf_ver IS NULL OR it.scope IS NULL
                   OR (it.kind = 2 AND (COALESCE(it.input_id, '') = '' OR COALESCE(it.input_name, '') = ''
                                        OR it.input_payload IS NULL OR NOT pg_input_is_valid(it.input_payload, 'jsonb')))
                   OR (it.kind = 1 AND (it.visit_id IS NULL OR it.input_name IS NULL OR it.input_name NOT IN ('Approved', 'Rejected')
                                        OR it.input_id IS NULL OR NOT pg_input_is_valid(it.input_id, 'uuid')))
                   OR (it.kind IN (3, 4) AND (it.visit_id IS NULL OR it.input_name IS NULL))
                   OR (it.kind = 3 AND it.input_name NOT IN ('Sleep', 'SignalTimeout', 'ApprovalTimeout'))
                   OR (it.kind = 4 AND it.input_name NOT IN ('Child', 'Join'))
                   OR (it.kind = 4 AND it.input_id IS NOT NULL AND NOT pg_input_is_valid(it.input_id, 'uuid'))
                   OR (it.kind = 5 AND COALESCE(it.input_id, '') = '')
                   OR (v_proposal AND it.kind <> 5 AND (
                           it.next_status IS NULL
                           OR it.state IS NULL OR NOT pg_input_is_valid(it.state, 'jsonb')
                           OR NOT pg_input_is_valid(COALESCE(it.loops, '{}'), 'jsonb')
                           OR (COALESCE(it.staged, '') <> '' AND NOT pg_input_is_valid(it.staged, 'jsonb'))
                           OR (it.next_status = 'Waiting' AND (it.wait_kind IS NULL OR it.wait_kind NOT IN (2, 4, 5) OR it.wait_id IS NULL))
                           OR (it.next_status = 'Waiting' AND it.wait_kind = 2 AND it.wait_delay IS NULL AND it.wait_deadline IS NULL)
                           OR (it.next_status = 'Waiting' AND it.wait_kind = 4 AND COALESCE(it.wait_name, '') = '')
                           OR (it.next_status = 'Running' AND COALESCE(it.next_node, '') <> '' AND it.next_invocation IS NULL)))
                   OR (p_next_carrier IS NOT NULL AND p_next_carrier[it.pos::integer] IS NOT NULL
                       AND (NOT v_proposal OR it.next_status IS DISTINCT FROM 'Running' OR COALESCE(it.next_node, '') = ''
                            OR COALESCE(it.reserved, false))) THEN
                    o_code := 15;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || it.wf_name || '@' || it.wf_ver::text || ':' || it.scope ELSE it.scope END;
                IF p_check_generation THEN
                    v_at := array_position(v_g_pos, it.pos);
                    IF v_at IS NULL THEN
                        o_code := CASE WHEN EXISTS (
                            SELECT 1 FROM bifrost_allocation.generation AS g WHERE g.tenant = it.tenant AND g.scope = v_gscope)
                            THEN 7 ELSE 10 END;
                    ELSE
                        v_gen := v_g_gens[v_at];
                    END IF;
                END IF;

                IF o_code IS NULL AND array_position(v_r_pos, it.pos) IS NULL THEN
                    o_code := CASE WHEN EXISTS (
                        SELECT 1 FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver AND wr.scope = it.scope)
                        THEN 7 ELSE 10 END;
                END IF;

                IF o_code = 7 AND it.kind = 2 THEN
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
                        END IF;
                    END IF;
                END IF;

                IF o_code IS NOT NULL THEN
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.current_effect_scope,
                       wr.staged_dispatch::text, wr.run_origin::text, wr.deployment_id, wr.graph_digest, wr.format
                INTO v_tid, v_run_id, v_rgen, v_rrev, v_status, v_node, v_escope, v_staged, v_origin, v_dep, v_digest, v_format
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver AND wr.scope = it.scope;

                o_generation := v_rgen;
                o_revision := v_rrev;
                v_visit := NULL; v_deadline := NULL; v_token := NULL; v_vopened := NULL;

                IF it.kind = 2 THEN
                    SELECT s.payload_schema, s.payload_sha256, s.cursor_id, s.consumed, s.signal_name, s.signal_sequence
                    INTO v_sig_schema, v_sig_sha, v_sig_cursor, v_sig_consumed, v_sig_name, v_sig_seq
                    FROM bifrost_server.workflow_signal AS s
                    WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                      AND s.scope = it.scope AND s.deduplication_id = it.input_id
                    FOR UPDATE;
                    v_sig_exists := FOUND;

                    IF v_sig_exists AND (v_sig_name <> it.input_name
                        OR (v_sig_schema <> '' AND COALESCE(it.input_schema, '') <> '' AND v_sig_schema <> it.input_schema)
                        OR (v_sig_sha <> '' AND COALESCE(it.input_sha, '') <> '' AND v_sig_sha <> it.input_sha)) THEN
                        o_code := 8;
                    ELSIF v_sig_exists AND v_sig_consumed THEN
                        o_code := 2;
                        o_visit_id := v_sig_cursor;
                    ELSIF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled', 'TimedOut', 'Rejected') THEN
                        o_code := 12;
                    ELSIF it.expected_gen IS NOT NULL AND (v_rgen <> it.expected_gen OR (p_check_generation AND v_gen <> it.expected_gen)) THEN
                        o_code := 11;
                    ELSE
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
                        o_visit_id := v_visit; o_visit_deadline := v_deadline; o_visit_wake_token := v_token; o_visit_opened_at := v_vopened;

                        IF NOT v_proposal THEN
                            IF v_live AND NOT v_older AND NOT COALESCE(it.store, false) THEN
                                o_code := 5;
                                v_snap := true;
                            ELSE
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
                            END IF;
                        ELSIF v_rrev <> it.expected_rev OR v_status <> 'Waiting' OR v_visit IS NULL
                              OR (it.visit_id IS NOT NULL AND it.visit_id <> v_visit) OR v_older THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF NOT v_live THEN
                            o_code := 13;
                            v_snap := true;
                        ELSE
                            IF v_review THEN
                                IF NOT v_sig_exists THEN
                                    INSERT INTO bifrost_server.workflow_signal
                                        (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                                         awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                                         history_rev, history_key)
                                    VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload::jsonb,
                                            it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                                            it.actor, it.adapter_digest, v_rrev, nextval('bifrost_server.workflow_history_key'));
                                END IF;
                            ELSE
                                INSERT INTO bifrost_server.workflow_signal AS s
                                    (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                                     awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                                     consumed, consumed_revision, cursor_id, consumed_at)
                                VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload::jsonb,
                                        it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                                        it.actor, it.adapter_digest, true, v_rrev + 1, v_visit, v_now)
                                ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO UPDATE
                                SET consumed = true,
                                    consumed_revision = EXCLUDED.consumed_revision,
                                    cursor_id = EXCLUDED.cursor_id,
                                    consumed_at = EXCLUDED.consumed_at,
                                    adapter_digest = COALESCE(EXCLUDED.adapter_digest, s.adapter_digest);

                                UPDATE bifrost_server.workflow_signal_cursor AS sc
                                SET status = 'Signaled',
                                    delivery_id = it.input_id,
                                    actor = it.actor,
                                    resolved_at = v_now,
                                    successor_invocation = it.next_invocation,
                                    history_key = nextval('bifrost_server.workflow_history_key')
                                WHERE sc.cursor_id = v_visit;
                            END IF;

                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 1 THEN
                    SELECT wa.* INTO v_wa
                    FROM bifrost_server.workflow_approval AS wa
                    WHERE wa.approval_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND AND p_service_schema <> '' AND v_status = 'Waiting'
                       AND v_proposal AND it.expected_rev = v_rrev AND it.expected_gen = v_rgen
                       AND (NOT p_check_generation OR v_gen = v_rgen)
                       AND v_escope = replace(it.visit_id::text, '-', '')
                       AND v_staged::jsonb ? 'unboundedGrant' THEN
                        IF v_staged::jsonb->>'unboundedGrant' <> '' AND NOT EXISTS (
                            SELECT 1 FROM unnest(p_grant_ord, p_grant) AS g(ord, name)
                            WHERE g.ord = it.ord AND g.name = v_staged::jsonb->>'unboundedGrant') THEN
                            o_code := 9;
                            RETURN NEXT;
                            CONTINUE;
                        END IF;

                        INSERT INTO bifrost_server.workflow_approval
                            (approval_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                             node_key, required_grant, status, opened_at, pool)
                        SELECT it.visit_id, p_service_schema, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev,
                               v_node, v_staged::jsonb->>'unboundedGrant', 'Pending', r.updated_at, v_staged::jsonb->>'approvalPool'
                        FROM bifrost_server.workflow_run AS r
                        WHERE r.run_id = v_run_id AND r.service_schema = p_service_schema
                        RETURNING * INTO v_wa;
                    END IF;

                    IF NOT FOUND OR v_wa.tenant <> it.tenant OR v_wa.workflow_name <> it.wf_name
                       OR v_wa.workflow_version <> it.wf_ver OR v_wa.scope <> it.scope THEN
                        o_code := 10;
                    ELSIF v_wa.required_grant <> '' AND NOT EXISTS (
                        SELECT 1 FROM unnest(p_grant_ord, p_grant) AS g(ord, name) WHERE g.ord = it.ord AND g.name = v_wa.required_grant) THEN
                        o_code := 9;
                    ELSE
                        v_at_visit := v_rgen = v_wa.generation AND v_rrev = v_wa.revision AND v_status = 'Waiting';
                        o_visit_id := v_wa.approval_id; o_visit_deadline := v_wa.timeout_at; o_visit_wake_token := v_wa.wake_token;
                        IF v_wa.status <> 'Pending' THEN
                            o_input_id := v_wa.decision_id::text; o_input_name := v_wa.status;
                            o_input_actor := v_wa.actor; o_input_at := v_wa.decided_at;
                            IF v_wa.status = 'TimedOut' THEN
                                o_code := 13;
                            ELSIF v_wa.status NOT IN ('Approved', 'Rejected') THEN
                                o_code := 11;
                            ELSIF v_wa.status <> it.input_name THEN
                                o_code := 8;
                            ELSIF NOT v_at_visit THEN
                                o_code := 2;
                            ELSIF v_proposal AND it.expected_rev = v_rrev AND v_wa.decision_id = it.input_id::uuid THEN
                                v_advance := true;
                            ELSE
                                o_code := 3;
                                v_snap := true;
                            END IF;
                        ELSIF v_rgen <> v_wa.generation OR (it.expected_gen IS NOT NULL AND v_wa.generation <> it.expected_gen)
                              OR (p_check_generation AND v_gen <> v_wa.generation) THEN
                            o_code := 11;
                        ELSIF NOT v_at_visit THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_wa.timeout_at IS NOT NULL AND v_now >= v_wa.timeout_at THEN
                            o_code := 13;
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_approval AS wa
                            SET status = it.input_name,
                                decision_id = it.input_id::uuid,
                                actor = it.actor,
                                decided_at = v_now,
                                successor_invocation = it.next_invocation,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE wa.approval_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 3 AND it.input_name = 'Sleep' THEN
                    SELECT t.* INTO v_tm
                    FROM bifrost_server.workflow_timer AS t
                    WHERE t.timer_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_tm.tenant <> it.tenant OR v_tm.workflow_name <> it.wf_name
                       OR v_tm.workflow_version <> it.wf_ver OR v_tm.scope <> it.scope THEN
                        o_code := 10;
                    ELSE
                        o_visit_id := v_tm.timer_id; o_visit_deadline := v_tm.due_at;
                        o_visit_wake_token := v_tm.wake_token;
                        IF v_tm.status <> 'Pending' THEN
                            o_code := 2;
                        ELSIF NOT (v_rgen = v_tm.generation AND v_rrev = v_tm.revision AND v_status = 'Waiting') THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF it.input_id IS NOT NULL AND v_tm.wake_token::text IS DISTINCT FROM it.input_id THEN
                            o_code := 6;
                        ELSIF v_tm.due_at > v_now THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_timer AS t
                            SET status = 'Fired', resolved_at = v_now, successor_invocation = it.next_invocation,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE t.timer_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 3 AND it.input_name = 'SignalTimeout' THEN
                    SELECT sc.* INTO v_sc
                    FROM bifrost_server.workflow_signal_cursor AS sc
                    WHERE sc.cursor_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_sc.tenant <> it.tenant OR v_sc.workflow_name <> it.wf_name
                       OR v_sc.workflow_version <> it.wf_ver OR v_sc.scope <> it.scope THEN
                        o_code := 10;
                    ELSE
                        o_visit_id := v_sc.cursor_id; o_visit_deadline := v_sc.timeout_at; o_visit_wake_token := v_sc.wake_token;
                        IF v_sc.status <> 'Pending' THEN
                            o_code := 2;
                        ELSIF v_sc.timeout_at IS NULL THEN
                            o_code := 15;
                        ELSIF NOT (v_rgen = v_sc.generation AND v_rrev = v_sc.revision AND v_status = 'Waiting')
                              OR (it.input_id IS NOT NULL AND v_sc.wake_token::text IS DISTINCT FROM it.input_id) THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_sc.timeout_at > v_now THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_signal_cursor AS sc
                            SET status = 'TimedOut', resolved_at = v_now, successor_invocation = it.next_invocation,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE sc.cursor_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 3 THEN
                    SELECT wa.* INTO v_wa
                    FROM bifrost_server.workflow_approval AS wa
                    WHERE wa.approval_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_wa.tenant <> it.tenant OR v_wa.workflow_name <> it.wf_name
                       OR v_wa.workflow_version <> it.wf_ver OR v_wa.scope <> it.scope THEN
                        o_code := 10;
                    ELSE
                        v_at_visit := v_rgen = v_wa.generation AND v_rrev = v_wa.revision AND v_status = 'Waiting';
                        o_visit_id := v_wa.approval_id; o_visit_deadline := v_wa.timeout_at; o_visit_wake_token := v_wa.wake_token;
                        IF v_wa.status <> 'Pending' THEN
                            o_input_id := v_wa.decision_id::text; o_input_name := v_wa.status;
                            o_input_actor := v_wa.actor; o_input_at := v_wa.decided_at;
                            IF NOT v_at_visit THEN
                                o_code := 2;
                            ELSIF v_wa.status = 'TimedOut' AND v_proposal AND it.expected_rev = v_rrev THEN
                                v_advance := true;
                            ELSE
                                o_code := 3;
                                v_snap := true;
                            END IF;
                        ELSIF v_wa.timeout_at IS NULL THEN
                            o_code := 15;
                        ELSIF NOT v_at_visit OR (it.input_id IS NOT NULL AND v_wa.wake_token::text IS DISTINCT FROM it.input_id) THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_wa.timeout_at > v_now THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_approval AS wa
                            SET status = 'TimedOut',
                                decision_id = COALESCE(wa.wake_token, gen_random_uuid()),
                                decided_at = v_now,
                                successor_invocation = it.next_invocation,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE wa.approval_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 4 AND it.input_name = 'Join' THEN
                    SELECT b.* INTO v_jb
                    FROM bifrost_server.workflow_join_barrier AS b
                    WHERE b.barrier_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_jb.parent_run_id <> v_run_id THEN
                        o_code := 10;
                    ELSE
                        o_visit_id := v_jb.barrier_id;
                        IF v_jb.joined THEN
                            o_code := 2;
                        ELSIF NOT (v_rgen = v_jb.generation AND v_rrev = v_jb.parent_revision AND v_status = 'Waiting') THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_jb.remaining_arms > 0 THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            PERFORM bifrost_server.stamp_settlements_v1(v_run_id, v_rrev);
                            UPDATE bifrost_server.workflow_join_barrier AS b
                            SET joined = true, joined_at = v_now,
                                history_rev = v_rrev,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE b.barrier_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 4 THEN
                    SELECT count(*)::integer, (count(*) FILTER (WHERE l.terminal_outcome IS NOT NULL AND l.consumed_by_wait_id IS NULL))::integer
                    INTO v_links, v_ready
                    FROM (
                        SELECT l0.terminal_outcome, l0.consumed_by_wait_id
                        FROM bifrost_server.workflow_child_link AS l0
                        WHERE l0.parent_run_id = v_run_id
                          AND (l0.wait_id = it.visit_id OR l0.call_id = it.visit_id)
                          AND l0.parent_generation = v_rgen
                          AND l0.parent_revision = v_rrev
                          AND (it.input_id IS NULL OR l0.call_id = it.input_id::uuid)
                        ORDER BY l0.call_id
                        FOR UPDATE
                    ) AS l;

                    o_visit_id := it.visit_id;
                    IF v_links = 0 THEN
                        o_code := CASE WHEN EXISTS (
                            SELECT 1 FROM bifrost_server.workflow_child_link AS l0
                            WHERE l0.parent_run_id = v_run_id AND (l0.wait_id = it.visit_id OR l0.call_id = it.visit_id))
                            THEN 6 ELSE 10 END;
                        v_snap := o_code = 6;
                    ELSIF v_status <> 'Waiting' THEN
                        o_code := 6;
                        v_snap := true;
                    ELSIF EXISTS (SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                                      WHERE w.wait_id = it.visit_id AND w.draining) THEN
                        o_code := 6;
                        v_snap := true;
                    ELSIF v_ready = 0 THEN
                        o_code := 14;
                        PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                    ELSIF NOT v_proposal THEN
                        o_code := 5;
                        v_snap := true;
                    ELSIF it.expected_rev <> v_rrev THEN
                        o_code := 6;
                        v_snap := true;
                    ELSE
                        PERFORM bifrost_server.stamp_settlements_v1(v_run_id, v_rrev);
                        UPDATE bifrost_server.workflow_child_link AS l
                        SET consumed_by_wait_id = it.visit_id,
                            select_rev = v_rrev,
                            select_key = nextval('bifrost_server.workflow_history_key')
                        WHERE l.parent_run_id = v_run_id
                          AND (l.wait_id = it.visit_id OR l.call_id = it.visit_id)
                          AND l.parent_generation = v_rgen
                          AND l.parent_revision = v_rrev
                          AND (it.input_id IS NULL OR l.call_id = it.input_id::uuid)
                          AND l.terminal_outcome IS NOT NULL
                          AND l.consumed_by_wait_id IS NULL;

                        UPDATE bifrost_server.workflow_child_wait AS w
                        SET winner_call_id = COALESCE(it.input_id::uuid, w.winner_call_id),
                            resolved_at = v_now
                        WHERE w.wait_id = it.visit_id
                          AND w.resolved_at IS NULL;
                        v_advance := true;
                    END IF;
                ELSE
                    UPDATE bifrost_server.workflow_signal AS s
                    SET consumed = true,
                        disposition = 1,
                        consumed_at = v_now,
                        consumed_revision = v_rrev
                    WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                      AND s.scope = it.scope AND s.deduplication_id = it.input_id
                      AND NOT s.consumed;
                    IF FOUND THEN
                        o_code := 1;
                        IF v_status = 'Waiting' THEN
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        END IF;
                    ELSE
                        o_code := 2;
                    END IF;
                END IF;

                IF v_advance THEN
                    IF v_review THEN
                        PERFORM bifrost_server.close_visits_v1(it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_now);
                    END IF;

                    SELECT a.o_admitted, a.o_lease_expires_at
                    INTO v_admit, v_expires
                    FROM bifrost_server.kernel_advance_waiting_v1(
                        p_service_schema, v_run_id, v_tid, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev,
                        it.next_status, COALESCE(it.next_node, ''), it.next_effect_scope, it.state, COALESCE(it.loops, '{}'), it.staged,
                        it.wait_kind, it.wait_id, COALESCE(it.wait_deadline, v_now + it.wait_delay), it.wake_token,
                        it.wait_name, it.wait_schema, it.wait_grant, it.wait_prompt,
                        COALESCE(it.next_pool, p_pool), it.next_invocation, it.next_work, it.next_lease,
                        COALESCE(it.reserved, false) AND COALESCE(it.next_pool, p_pool) = p_pool AND it.next_work IS NOT NULL AND it.next_lease IS NOT NULL,
                        p_workflow_capacity, p_tenant_capacity, p_pool_limit, p_tenant_limit, p_lease, p_virtual_policy, v_now,
                        CASE WHEN p_next_carrier IS NULL OR v_review THEN NULL ELSE p_next_carrier[it.pos::integer] END) AS a;

                    IF p_side_ord IS NOT NULL THEN
                        PERFORM bifrost_server.kernel_side_records_v1(
                            v_now, ARRAY[it.ord], ARRAY[v_run_id], ARRAY[it.ord], ARRAY[it.tenant], ARRAY[it.wf_name], ARRAY[it.wf_ver],
                            ARRAY[it.scope], ARRAY[v_rgen], ARRAY[v_rrev],
                            p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                            p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                    END IF;

                    o_code := 1;
                    o_revision := v_rrev + 1;
                    o_admitted := v_admit;
                    o_lease_expires_at := v_expires;
                    o_input_id := NULL; o_input_name := NULL; o_input_actor := NULL; o_input_at := NULL;
                    IF it.next_status = 'Waiting' AND it.wait_kind = 4 THEN
                        o_visit_id := it.wait_id;
                        o_visit_deadline := COALESCE(it.wait_deadline, v_now + it.wait_delay);
                        SELECT s.deduplication_id, s.signal_name, s.payload::text, s.actor, s.recorded_at
                        INTO o_input_id, o_input_name, o_input_payload, o_input_actor, o_input_at
                        FROM bifrost_server.workflow_signal AS s
                        WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                          AND s.scope = it.scope AND s.signal_name = it.wait_name
                          AND NOT s.consumed
                          AND (s.payload_schema = '' OR COALESCE(it.wait_schema, '') = '' OR s.payload_schema = it.wait_schema)
                          AND (s.awakeable_generation IS NULL OR s.awakeable_generation = v_rgen)
                        ORDER BY s.signal_sequence ASC
                        LIMIT 1;
                    END IF;
                END IF;

                IF v_snap THEN
                    o_status := v_status; o_node := v_node; o_effect_scope := v_escope; o_staged := v_staged;
                    o_origin := v_origin; o_deployment_id := v_dep; o_graph_digest := v_digest; o_format := v_format;
                    SELECT wc.state_envelope::text, wc.loop_iterations::text
                    INTO o_state, o_loops
                    FROM bifrost_server.workflow_checkpoint AS wc
                    WHERE wc.run_id = v_run_id
                    ORDER BY wc.revision DESC
                    LIMIT 1;

                    IF it.kind = 2 AND v_visit IS NOT NULL THEN
                        SELECT s.deduplication_id, s.signal_name, s.payload::text, s.actor, s.recorded_at
                        INTO o_input_id, o_input_name, o_input_payload, o_input_actor, o_input_at
                        FROM bifrost_server.workflow_signal AS s
                        WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                          AND s.scope = it.scope AND s.signal_name = it.input_name
                          AND NOT s.consumed
                          AND (s.payload_schema = '' OR v_vschema = '' OR s.payload_schema = v_vschema)
                          AND (s.awakeable_generation IS NULL OR s.awakeable_generation = v_rgen)
                        ORDER BY s.signal_sequence ASC
                        LIMIT 1;
                    END IF;

                    IF NOT (v_digest = ANY(COALESCE(p_held_digests, ARRAY[]::text[]))) THEN
                        SELECT pp.program INTO o_program
                        FROM bifrost_server.portable_program AS pp
                        WHERE pp.tenant = it.tenant AND pp.graph_digest = v_digest;
                    END IF;
                END IF;

                RETURN NEXT;
            END LOOP;
        END
        $kernel$;
        """;

    /// <summary>Reads the snapshots of many runs with no lock: <c>read_workflow_snapshots_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// One call is one exchange and one statement snapshot. It takes no row lock, so it returns at once while another
    /// session holds a run. Arguments: the run keys as four arrays, the digests that the host holds, and the byte limit of
    /// the result.
    /// </para>
    /// <para>
    /// Rows, by <c>o_kind</c>. 1 is a run: key ordinal (the position in the input, from 1), run id, generation, revision,
    /// status, node, effect scope, origin, deployment, digest, format, newest checkpoint, its visit (kind 2, 4, 5, 7 or 8, id,
    /// status, deadline, wake token, name), the next eligible signal or the saved decision, and <c>o_updated_at</c>, the time of
    /// the last transition of the run. 2 is a program: digest,
    /// format and bytes, one row for each distinct digest that the host does not hold. 3 is a child that the parent did not
    /// consume: index, call id in <c>o_visit_id</c>, item key in <c>o_visit_name</c>, outcome and last state, and in
    /// <c>o_status</c> <c>Eligible</c> for a child that can win its wait or <c>Owned</c> for a member of a child set that
    /// cannot. The settled children come first, in settlement order. A member of a child set that still runs follows with
    /// no outcome and no state. 4 is a
    /// settled arm: arm index, barrier id, outcome and last state. The visit of a barrier is <c>Pending</c> while an arm
    /// runs, then <c>Quiescing</c> when a rollback waits for it, <c>Failed</c> when an arm did not complete, or
    /// <c>Ready</c>. 5 is a ledger entry of a parent that waits for children, a join or a rollback: run id, step
    /// ordinal in <c>o_generation</c>, outcome revision, node, effect id in <c>o_effect_scope</c>, invocation in
    /// <c>o_visit_id</c>, work in <c>o_visit_wake_token</c>, fork in <c>o_input_id</c>, arm index, time and
    /// <c>Recorded</c> or <c>RolledBack</c>. The entries of the parent come with the entries of each fork arm run that
    /// settled on a barrier of the parent, at any depth, because an arm writes its entries on its own run. A run that
    /// does not exist has no row.
    /// </para>
    /// <para>
    /// <c>o_now</c> is the database time. When the states, payloads and programs pass the byte limit, the later rows come
    /// without them and with <c>o_truncated</c> true; read those runs again. It returns no code and writes nothing.
    /// </para>
    /// </remarks>
    private const string ReadSnapshots = """
        CREATE FUNCTION bifrost_server.read_workflow_snapshots_v1(
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_held_digests text[] DEFAULT NULL,
            p_byte_limit integer DEFAULT 16777216)
        RETURNS TABLE (
            o_kind smallint,
            o_ord integer,
            o_index integer,
            o_run_id uuid,
            o_generation bigint,
            o_revision integer,
            o_status text,
            o_node text,
            o_effect_scope text,
            o_origin text,
            o_deployment_id text,
            o_graph_digest text,
            o_format smallint,
            o_state text,
            o_loops text,
            o_staged text,
            o_visit_kind smallint,
            o_visit_id uuid,
            o_visit_status text,
            o_visit_deadline timestamptz,
            o_visit_wake_token uuid,
            o_visit_name text,
            o_input_id text,
            o_input_name text,
            o_input_payload text,
            o_input_actor text,
            o_input_at timestamptz,
            o_outcome text,
            o_program bytea,
            o_now timestamptz,
            o_truncated boolean,
            o_updated_at timestamptz)
        LANGUAGE plpgsql
        STABLE
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz := clock_timestamp();
        BEGIN
            RETURN QUERY
            WITH RECURSIVE input AS MATERIALIZED (
                SELECT u.pos::integer AS ord,
                       u.tenant COLLATE "C" AS tenant,
                       u.wf_name COLLATE "C" AS wf_name,
                       u.wf_ver,
                       u.scope COLLATE "C" AS scope
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
            ),
            runs AS MATERIALIZED (
                SELECT inp.ord, inp.tenant, inp.wf_name, inp.wf_ver, inp.scope,
                       wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.current_effect_scope,
                       wr.run_origin::text AS origin, wr.deployment_id, wr.graph_digest, wr.format,
                       wr.staged_dispatch::text AS staged, wr.updated_at,
                       cp.state, cp.loops
                FROM input AS inp
                CROSS JOIN LATERAL (
                    SELECT wr0.*
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = inp.tenant
                      AND wr0.workflow_name = inp.wf_name
                      AND wr0.workflow_version = inp.wf_ver
                      AND wr0.scope >= inp.scope
                      AND wr0.scope <= inp.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                ) AS wr
                LEFT JOIN LATERAL (
                    SELECT wc.state_envelope::text AS state, wc.loop_iterations::text AS loops
                    FROM bifrost_server.workflow_checkpoint AS wc
                    WHERE wc.run_id = wr.run_id
                    ORDER BY wc.revision DESC
                    LIMIT 1
                ) AS cp ON TRUE
            ),
            visits AS MATERIALIZED (
                SELECT r.ord, v.*
                FROM runs AS r
                CROSS JOIN LATERAL (
                    SELECT every.* FROM (
                    (SELECT 4::smallint AS visit_kind, sc.cursor_id AS visit_id, sc.status AS visit_status, sc.timeout_at AS deadline,
                            sc.wake_token, sc.signal_name AS visit_name, sc.payload_schema AS visit_schema,
                            NULL::text AS saved_id, NULL::text AS saved_actor, NULL::timestamptz AS saved_at
                     FROM bifrost_server.workflow_signal_cursor AS sc
                     WHERE r.status = 'Waiting'
                       AND sc.tenant = r.tenant AND sc.workflow_name = r.wf_name AND sc.workflow_version = r.wf_ver
                       AND sc.scope = r.scope AND sc.generation = r.generation AND sc.revision = r.revision
                       AND sc.status = 'Pending'
                     ORDER BY sc.opened_at DESC
                     LIMIT 1)
                    UNION ALL
                    (SELECT 5::smallint, wa.approval_id, wa.status, wa.timeout_at, wa.wake_token, wa.required_grant, ''::text,
                            wa.decision_id::text, wa.actor, wa.decided_at
                     FROM bifrost_server.workflow_approval AS wa
                     WHERE r.status = 'Waiting'
                       AND wa.tenant = r.tenant AND wa.workflow_name = r.wf_name AND wa.workflow_version = r.wf_ver
                       AND wa.scope = r.scope AND wa.generation = r.generation AND wa.revision = r.revision)
                    UNION ALL
                    (SELECT 2::smallint, t.timer_id, t.status, t.due_at, t.wake_token, ''::text, ''::text,
                            NULL::text, NULL::text, NULL::timestamptz
                     FROM bifrost_server.workflow_timer AS t
                     WHERE r.status = 'Waiting'
                       AND t.tenant = r.tenant AND t.workflow_name = r.wf_name AND t.workflow_version = r.wf_ver
                       AND t.scope = r.scope AND t.generation = r.generation AND t.revision = r.revision
                       AND t.status = 'Pending'
                     LIMIT 1)
                    UNION ALL
                    (SELECT 8::smallint, b.barrier_id,
                            CASE WHEN b.remaining_arms > 0 THEN 'Pending' WHEN b.quiescing THEN 'Quiescing'
                                 WHEN b.failed_reason IS NOT NULL THEN 'Failed' ELSE 'Ready' END,
                            NULL::timestamptz, NULL::uuid, b.join_node, ''::text, NULL::text, NULL::text, NULL::timestamptz
                     FROM bifrost_server.workflow_join_barrier AS b
                     WHERE r.status = 'Waiting'
                       AND b.parent_run_id = r.run_id AND b.parent_revision = r.revision AND b.generation = r.generation
                       AND NOT b.joined
                     LIMIT 1)
                    UNION ALL
                    (SELECT 7::smallint, COALESCE(l.wait_id, l.call_id),
                            CASE WHEN EXISTS (SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                                              WHERE w.wait_id = l.wait_id AND w.draining)
                                 THEN 'Quiescing' ELSE 'Pending' END,
                            NULL::timestamptz, NULL::uuid, l.parent_node, ''::text, NULL::text, NULL::text, NULL::timestamptz
                     FROM bifrost_server.workflow_child_link AS l
                     WHERE r.status = 'Waiting'
                       AND l.parent_run_id = r.run_id AND l.parent_generation = r.generation AND l.parent_revision = r.revision
                     ORDER BY l.call_id
                     LIMIT 1)
                    UNION ALL
                    (SELECT 5::smallint, (r.staged::jsonb->>'unboundedVisit')::uuid, 'Pending'::text, NULL::timestamptz,
                            NULL::uuid, r.staged::jsonb->>'unboundedGrant', ''::text, NULL::text, NULL::text, NULL::timestamptz
                     WHERE r.status = 'Waiting' AND r.staged::jsonb ? 'unboundedGrant'
                       AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_approval AS a
                                       WHERE a.approval_id = (r.staged::jsonb->>'unboundedVisit')::uuid))
                    ) AS every
                    LIMIT 1
                ) AS v
            ),
            signals AS MATERIALIZED (
                SELECT v.ord, s.*
                FROM visits AS v
                JOIN runs AS r ON r.ord = v.ord
                CROSS JOIN LATERAL (
                    SELECT s0.deduplication_id, s0.signal_name, s0.payload::text AS payload, s0.actor, s0.recorded_at
                    FROM bifrost_server.workflow_signal AS s0
                    WHERE v.visit_kind = 4
                      AND s0.tenant = r.tenant AND s0.workflow_name = r.wf_name AND s0.workflow_version = r.wf_ver
                      AND s0.scope = r.scope AND s0.signal_name = v.visit_name
                      AND NOT s0.consumed
                      AND (s0.payload_schema = '' OR v.visit_schema = '' OR s0.payload_schema = v.visit_schema)
                      AND (s0.awakeable_generation IS NULL OR s0.awakeable_generation = r.generation)
                    ORDER BY s0.signal_sequence ASC
                    LIMIT 1
                ) AS s
            ),
            children AS MATERIALIZED (
                SELECT v.ord, (row_number() OVER (PARTITION BY v.ord ORDER BY (l.terminal_outcome IS NULL), l.terminal_sequence, l.call_id))::integer AS idx,
                       l.call_id, l.terminal_outcome, l.item_key, l.final_revision,
                       CASE WHEN l.terminal_outcome IS NOT NULL THEN COALESCE(l.terminal_state::text, cc.state) END AS state,
                       cr.run_id AS child_run_id,
                       CASE WHEN l.wait_id IS NULL OR EXISTS (
                               SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                               WHERE w.wait_id = l.wait_id AND (w.draining OR l.call_id = ANY(w.eligible_ids)))
                            THEN 'Eligible' ELSE 'Owned' END AS member
                FROM visits AS v
                JOIN runs AS r ON r.ord = v.ord
                JOIN bifrost_server.workflow_child_link AS l
                  ON l.parent_run_id = r.run_id
                 AND l.parent_generation = r.generation
                 AND l.parent_revision = r.revision
                 AND (l.terminal_outcome IS NOT NULL OR l.wait_id IS NOT NULL)
                 AND l.consumed_by_wait_id IS NULL
                LEFT JOIN LATERAL (
                    SELECT cr0.run_id
                    FROM bifrost_server.workflow_run AS cr0
                    WHERE cr0.tenant = l.parent_tenant
                      AND cr0.workflow_name = l.child_workflow_name
                      AND cr0.workflow_version = l.child_workflow_version
                      AND cr0.scope = l.child_scope
                ) AS cr ON TRUE
                LEFT JOIN LATERAL (
                    SELECT wc.state_envelope::text AS state
                    FROM bifrost_server.workflow_checkpoint AS wc
                    WHERE wc.run_id = cr.run_id
                      AND (l.final_revision IS NULL OR wc.revision = l.final_revision)
                    ORDER BY wc.revision DESC
                    LIMIT 1
                ) AS cc ON TRUE
                WHERE v.visit_kind = 7
            ),
            arms AS MATERIALIZED (
                SELECT v.ord, a.arm_index, a.run_id, a.outcome, wc.state_envelope::text AS state, v.visit_id AS barrier_id
                FROM visits AS v
                JOIN bifrost_server.workflow_arm_outcome AS a ON a.barrier_id = v.visit_id
                LEFT JOIN bifrost_server.workflow_checkpoint AS wc ON wc.run_id = a.run_id AND wc.revision = a.final_revision
                WHERE v.visit_kind = 8
            ),
            owners (ord, run_id) AS (
                SELECT r.ord, r.run_id
                FROM runs AS r
                WHERE EXISTS (SELECT 1 FROM visits AS v WHERE v.ord = r.ord AND v.visit_kind IN (7, 8))
                   OR EXISTS (SELECT 1 FROM bifrost_server.workflow_rollback AS rb WHERE rb.run_id = r.run_id AND NOT rb.completed)
                UNION
                SELECT o.ord, a.run_id
                FROM owners AS o
                JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = o.run_id
                JOIN bifrost_server.workflow_arm_outcome AS a ON a.barrier_id = b.barrier_id
            ),
            ledger AS MATERIALIZED (
                SELECT src.ord, l.run_id, l.step_ord, l.node_key, l.invocation_id, l.work_id, l.outcome_revision, l.effect_id,
                       l.fork_id, l.arm_index, l.recorded_at, l.rolled_back
                FROM owners AS src
                JOIN bifrost_server.workflow_compensation_ledger AS l ON l.run_id = src.run_id
            ),
            programs AS MATERIALIZED (
                SELECT d.ord, pp.graph_digest, pp.program, pp.format
                FROM (
                    SELECT min(r.ord) AS ord, r.tenant, r.graph_digest
                    FROM runs AS r
                    WHERE NOT (r.graph_digest = ANY(COALESCE(p_held_digests, ARRAY[]::text[])))
                    GROUP BY r.tenant, r.graph_digest
                ) AS d
                JOIN bifrost_server.portable_program AS pp ON pp.tenant = d.tenant AND pp.graph_digest = d.graph_digest
            ),
            rows AS (
                SELECT 1::smallint AS kind, r.ord, 0 AS idx, r.run_id, r.generation, r.revision, r.status, r.current_node AS node,
                       r.current_effect_scope AS effect_scope, r.origin, r.deployment_id, r.graph_digest, r.format,
                       r.state, r.loops, r.staged,
                       v.visit_kind, v.visit_id, v.visit_status, v.deadline, v.wake_token, v.visit_name,
                       COALESCE(s.deduplication_id, v.saved_id) AS input_id, s.signal_name AS input_name, s.payload AS input_payload,
                       COALESCE(s.actor, v.saved_actor) AS input_actor, COALESCE(s.recorded_at, v.saved_at) AS input_at,
                       NULL::text AS outcome, NULL::bytea AS program, r.updated_at
                FROM runs AS r
                LEFT JOIN visits AS v ON v.ord = r.ord
                LEFT JOIN signals AS s ON s.ord = r.ord
                UNION ALL
                SELECT 2::smallint, p.ord, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, p.graph_digest, p.format,
                       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, p.program, NULL
                FROM programs AS p
                UNION ALL
                SELECT 3::smallint, c.ord, c.idx, c.child_run_id, NULL, c.final_revision, c.member, NULL, NULL, NULL, NULL, NULL, NULL,
                       c.state, NULL, NULL, NULL, c.call_id, NULL, NULL, NULL, c.item_key, NULL, NULL, NULL, NULL, NULL,
                       c.terminal_outcome, NULL, NULL
                FROM children AS c
                UNION ALL
                SELECT 4::smallint, a.ord, a.arm_index, a.run_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                       a.state, NULL, NULL, NULL, a.barrier_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, a.outcome, NULL, NULL
                FROM arms AS a
                UNION ALL
                SELECT 5::smallint, l.ord, l.arm_index, l.run_id, l.step_ord, l.outcome_revision::integer, NULL, l.node_key, l.effect_id,
                       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, l.invocation_id, NULL, NULL, l.work_id, NULL,
                       l.fork_id::text, NULL, NULL, NULL, l.recorded_at,
                       CASE WHEN l.rolled_back THEN 'RolledBack' ELSE 'Recorded' END, NULL, NULL
                FROM ledger AS l
            ),
            sized AS (
                SELECT x.*,
                       row_number() OVER w AS rn,
                       sum(COALESCE(octet_length(x.state), 0) + COALESCE(octet_length(x.program), 0)
                           + COALESCE(octet_length(x.input_payload), 0)) OVER w AS total
                FROM rows AS x
                WINDOW w AS (ORDER BY x.ord, x.kind, x.idx, x.run_id, x.generation ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
            )
            SELECT z.kind, z.ord, z.idx, z.run_id, z.generation, z.revision, z.status, z.node, z.effect_scope, z.origin,
                   z.deployment_id, z.graph_digest, z.format,
                   CASE WHEN z.rn = 1 OR z.total <= p_byte_limit THEN z.state END,
                   z.loops, z.staged, z.visit_kind, z.visit_id, z.visit_status, z.deadline, z.wake_token, z.visit_name,
                   z.input_id, z.input_name,
                   CASE WHEN z.rn = 1 OR z.total <= p_byte_limit THEN z.input_payload END,
                   z.input_actor, z.input_at, z.outcome,
                   CASE WHEN z.rn = 1 OR z.total <= p_byte_limit THEN z.program END,
                   v_now,
                   NOT (z.rn = 1 OR z.total <= p_byte_limit),
                   z.updated_at
            FROM sized AS z
            ORDER BY z.ord, z.kind, z.idx;
        END
        $kernel$;
        """;

    /// <summary>The second versions of the released lane functions. The first versions are dropped.</summary>
    /// <remarks>
    /// <para>
    /// <c>hand_off_lease_v2</c> is one step-lane flush of kernel leases, one exchange. Arguments 1 to 17 are those of the
    /// first version (ordinal, tenant, name, version, scope, generation, revision, work, lease, next node, state, loops,
    /// effect scope, staged dispatch, next lease, lease duration, generation check by plain scope), then <c>p_wait</c>, the
    /// side arrays and the recovery epoch. Locks: runs in key order with <c>SKIP LOCKED</c>. The clock is sampled one time
    /// after the locks; the lease must end after the sample, and the new lease ends at the sample plus the duration. Codes
    /// for each item: 1 Applied with the sample, 6 Stale, 7 Busy.
    /// </para>
    /// <para>
    /// <c>hand_off_v2</c> and <c>finish_carriers_v2</c> are the flushes of carrier leases. They lock the runs, then the
    /// intent rows in run key order, then sample the clock one time. They return a row for each applied item only. They
    /// take the side arrays and the recovery epoch. A null deadline of a <c>hand_off_v2</c> item stores the sample plus
    /// one hour, so a step whose plan has no deadline takes no time of the host (U-16).
    /// </para>
    /// <para>
    /// <c>release_slot_v2</c> gives back pool places and returns their number. <c>claim_expired_leases_v2</c> takes over
    /// leases that ended: it skips locked runs, samples the clock after its locks, takes a lease only when its expiry is at
    /// or before the sample, and starts the new lease at the sample. Both take the recovery epoch.
    /// </para>
    /// <para>
    /// <c>materialize_carrier_v2(tenant, invocation, generation, work, lease)</c> changes a kernel lease into a carrier
    /// lease for an effect permit (defect B-15). It reads the slot, locks the run by key, samples the clock one time, and
    /// returns false with no write when the lease is not the given one or ends at or before the sample.
    /// </para>
    /// </remarks>
    private const string Lanes = """
        DROP FUNCTION bifrost_server.hand_off_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], timestamptz[], interval);
        DROP FUNCTION bifrost_server.finish_carriers_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[]);
        DROP FUNCTION bifrost_server.hand_off_lease_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], interval, boolean);
        DROP FUNCTION bifrost_server.release_slot_v1(text[], uuid[], uuid[], boolean);
        DROP FUNCTION bifrost_server.claim_expired_leases_v1(text, interval, integer, text, text, integer, text, boolean, text);
        DROP FUNCTION bifrost_server.claim_queued_leases_v1(text, integer, integer, integer, integer, interval, integer, text, boolean, text);
        DROP FUNCTION bifrost_server.materialize_carrier_v1(text, uuid, bigint, uuid, uuid);


        CREATE FUNCTION bifrost_server.hand_off_lease_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], interval, boolean DEFAULT false, p_wait boolean DEFAULT false, p_side_ord integer[] DEFAULT NULL, p_side_kind smallint[] DEFAULT NULL, p_side_uuid1 uuid[] DEFAULT NULL, p_side_uuid2 uuid[] DEFAULT NULL, p_side_uuid3 uuid[] DEFAULT NULL, p_side_int integer[] DEFAULT NULL, p_side_big bigint[] DEFAULT NULL, p_side_text1 text[] DEFAULT NULL, p_side_text2 text[] DEFAULT NULL, p_side_text3 text[] DEFAULT NULL, p_side_text4 text[] DEFAULT NULL, p_side_text5 text[] DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_code smallint, o_rotated_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_run_ids uuid[];
            v_times timestamptz[];
            v_busy_ords integer[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_wait AND cardinality($1) > 0 THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest($2::text[], $3::text[], $4::int[], $5::text[]) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant
                      AND wr0.workflow_name = k.wf_name
                      AND wr0.workflow_version = k.wf_ver
                      AND wr0.scope >= k.scope
                      AND wr0.scope <= k.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            IF NOT $17 THEN
                WITH input AS MATERIALIZED (
                    SELECT ord,
                           tenant COLLATE "C" AS tenant,
                           wf_name COLLATE "C" AS wf_name,
                           wf_ver,
                           scope COLLATE "C" AS scope,
                           expected_gen, expected_rev, work_id, prev_lease_id,
                           next_node, state_json, loops_json, next_effect_scope,
                           staged_json::jsonb AS staged, next_lease_id
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[],
                        $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                        $15::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                             next_node, state_json, loops_json, next_effect_scope, staged_json, next_lease_id)
                ),
                locked_runs AS MATERIALIZED (
                    SELECT inp.ord, t.tid
                    FROM (
                        SELECT *
                        FROM input
                        ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = inp.tenant
                          AND wr0.workflow_name = inp.wf_name
                          AND wr0.workflow_version = inp.wf_ver
                          AND wr0.scope >= inp.scope
                          AND wr0.scope <= inp.scope
                          AND wr0.generation = inp.expected_gen
                          AND wr0.revision = inp.expected_rev
                          AND wr0.status = 'Running'
                          AND wr0.active_work_id = inp.work_id
                          AND wr0.lease_id = inp.prev_lease_id
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE SKIP LOCKED
                    ) AS t
                ),
                timing AS MATERIALIZED (
                    SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                    FROM (SELECT count(*) AS held FROM locked_runs) AS locks
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        current_node = inp.next_node,
                        current_effect_scope = inp.next_effect_scope,
                        staged_dispatch = inp.staged,
                        lease_id = inp.next_lease_id,
                        lease_expires_at = t.now + $16::interval,
                        attempt = 0,
                        updated_at = t.now
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE wr.ctid = lr.tid
                      AND wr.generation = inp.expected_gen
                      AND wr.revision = inp.expected_rev
                      AND wr.status = 'Running'
                      AND wr.active_work_id = inp.work_id
                      AND wr.lease_id = inp.prev_lease_id
                      AND wr.lease_expires_at > t.now
                    RETURNING inp.ord, wr.run_id, t.now AS rotated_at
                ),
                handoff_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                           inp.next_effect_scope,
                           inp.state_json::jsonb,
                           CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                           inp.staged, ur.rotated_at
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                )
                SELECT array_agg(ur.ord), array_agg(ur.run_id), array_agg(ur.rotated_at)
                INTO v_ords, v_run_ids, v_times
                FROM updated_runs AS ur;
            ELSE
                WITH input AS MATERIALIZED (
                    SELECT ord,
                           tenant COLLATE "C" AS tenant,
                           wf_name COLLATE "C" AS wf_name,
                           wf_ver,
                           scope COLLATE "C" AS scope,
                           expected_gen, expected_rev, work_id, prev_lease_id,
                           next_node, state_json, loops_json, next_effect_scope,
                           staged_json::jsonb AS staged, next_lease_id
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[],
                        $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                        $15::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                             next_node, state_json, loops_json, next_effect_scope, staged_json, next_lease_id)
                ),
                locked_runs AS MATERIALIZED (
                    SELECT inp.ord, t.tid
                    FROM (
                        SELECT *
                        FROM input
                        ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = inp.tenant
                          AND wr0.workflow_name = inp.wf_name
                          AND wr0.workflow_version = inp.wf_ver
                          AND wr0.scope >= inp.scope
                          AND wr0.scope <= inp.scope
                          AND wr0.generation = inp.expected_gen
                          AND wr0.revision = inp.expected_rev
                          AND wr0.status = 'Running'
                          AND wr0.active_work_id = inp.work_id
                          AND wr0.lease_id = inp.prev_lease_id
                          AND (
                              SELECT g.generation
                              FROM bifrost_allocation.generation AS g
                              WHERE g.tenant = wr0.tenant
                                AND g.scope = wr0.scope) = inp.expected_gen
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE SKIP LOCKED
                    ) AS t
                ),
                timing AS MATERIALIZED (
                    SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                    FROM (SELECT count(*) AS held FROM locked_runs) AS locks
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        current_node = inp.next_node,
                        current_effect_scope = inp.next_effect_scope,
                        staged_dispatch = inp.staged,
                        lease_id = inp.next_lease_id,
                        lease_expires_at = t.now + $16::interval,
                        attempt = 0,
                        updated_at = t.now
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE wr.ctid = lr.tid
                      AND wr.generation = inp.expected_gen
                      AND wr.revision = inp.expected_rev
                      AND wr.status = 'Running'
                      AND wr.active_work_id = inp.work_id
                      AND wr.lease_id = inp.prev_lease_id
                      AND wr.lease_expires_at > t.now
                    RETURNING inp.ord, wr.run_id, t.now AS rotated_at
                ),
                handoff_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                           inp.next_effect_scope,
                           inp.state_json::jsonb,
                           CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                           inp.staged, ur.rotated_at
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                )
                SELECT array_agg(ur.ord), array_agg(ur.run_id), array_agg(ur.rotated_at)
                INTO v_ords, v_run_ids, v_times
                FROM updated_runs AS ur;
            END IF;

            IF NOT p_wait AND COALESCE(cardinality(v_ords), 0) < cardinality($1) THEN
                SELECT array_agg(u.ord)
                INTO v_busy_ords
                FROM unnest($1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[], $8::uuid[], $9::uuid[])
                    AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id)
                WHERE NOT (u.ord = ANY(COALESCE(v_ords, ARRAY[]::integer[])))
                  AND EXISTS (
                      SELECT 1
                      FROM bifrost_server.workflow_run AS wr0
                      WHERE wr0.tenant = u.tenant COLLATE "C"
                        AND wr0.workflow_name = u.wf_name COLLATE "C"
                        AND wr0.workflow_version = u.wf_ver
                        AND wr0.scope = u.scope COLLATE "C"
                        AND wr0.generation = u.expected_gen
                        AND wr0.revision = u.expected_rev
                        AND wr0.status = 'Running'
                        AND wr0.active_work_id = u.work_id
                        AND wr0.lease_id = u.prev_lease_id
                        AND wr0.lease_expires_at > clock_timestamp()
                        AND (NOT $17 OR (
                            SELECT g.generation
                            FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = wr0.tenant
                              AND g.scope = wr0.scope) = u.expected_gen));
            END IF;

            IF p_side_ord IS NOT NULL AND v_ords IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_times[1], v_ords, v_run_ids, $1, $2, $3, $4, $5, $6, $7,
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY
            SELECT r.ord, 1::smallint, r.rotated_at
            FROM unnest(v_ords, v_times) AS r(ord, rotated_at)
            ORDER BY r.ord;

            RETURN QUERY
            SELECT busy.ord, 7::smallint, NULL::timestamptz
            FROM unnest(v_busy_ords) AS busy(ord);

            RETURN QUERY
            SELECT stale.ord, 6::smallint, NULL::timestamptz
            FROM unnest($1::int[]) AS stale(ord)
            WHERE NOT (stale.ord = ANY(COALESCE(v_ords, ARRAY[]::integer[])))
              AND NOT (stale.ord = ANY(COALESCE(v_busy_ords, ARRAY[]::integer[])));
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.hand_off_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], timestamptz[], interval, p_side_ord integer[] DEFAULT NULL, p_side_kind smallint[] DEFAULT NULL, p_side_uuid1 uuid[] DEFAULT NULL, p_side_uuid2 uuid[] DEFAULT NULL, p_side_uuid3 uuid[] DEFAULT NULL, p_side_int integer[] DEFAULT NULL, p_side_big bigint[] DEFAULT NULL, p_side_text1 text[] DEFAULT NULL, p_side_text2 text[] DEFAULT NULL, p_side_text3 text[] DEFAULT NULL, p_side_text4 text[] DEFAULT NULL, p_side_text5 text[] DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_rotated_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_run_ids uuid[];
            v_times timestamptz[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            WITH input AS MATERIALIZED (
                SELECT ord,
                       tenant COLLATE "C" AS tenant,
                       wf_name COLLATE "C" AS wf_name,
                       wf_ver,
                       scope COLLATE "C" AS scope,
                       expected_gen, expected_rev,
                       carrier_work_id, prev_lease_id,
                       next_node, state_json, loops_json, next_effect_scope, staged_json::jsonb AS staged,
                       next_lease_id, next_deadline
                FROM unnest(
                    $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                    $8::uuid[], $9::uuid[],
                    $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                    $15::uuid[], $16::timestamptz[])
                    AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                         carrier_work_id, prev_lease_id,
                         next_node, state_json, loops_json, next_effect_scope, staged_json,
                         next_lease_id, next_deadline)
            ),
            locked_runs AS MATERIALIZED (
                SELECT inp.ord, t.tid
                FROM (
                    SELECT *
                    FROM input
                    ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT wr0.ctid AS tid
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = inp.tenant
                      AND wr0.workflow_name = inp.wf_name
                      AND wr0.workflow_version = inp.wf_ver
                      AND wr0.scope >= inp.scope
                      AND wr0.scope <= inp.scope
                      AND wr0.generation = inp.expected_gen
                      AND wr0.revision = inp.expected_rev
                      AND wr0.status IN ('Running', 'Waiting')
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS t
            ),
            locked_intents AS MATERIALIZED (
                SELECT inp.ord
                FROM (
                    SELECT i0.ord, i0.tenant, i0.carrier_work_id, i0.wf_name, i0.wf_ver, i0.scope
                    FROM input AS i0
                    JOIN locked_runs AS lr0 ON lr0.ord = i0.ord
                    ORDER BY i0.tenant COLLATE "C", i0.wf_name COLLATE "C", i0.wf_ver, i0.scope COLLATE "C"
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_allocation.intent AS ai
                    WHERE ai.tenant = inp.tenant
                      AND ai.work_id = inp.carrier_work_id
                      AND ai.outcome_kind IS NULL
                    FOR NO KEY UPDATE
                ) AS held
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT (SELECT count(*) FROM locked_runs) + (SELECT count(*) FROM locked_intents) AS held) AS locks
            ),
            rotated_intent AS MATERIALIZED (
                UPDATE bifrost_allocation.intent AS i
                SET lease_id = inp.next_lease_id,
                    fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN inp.next_lease_id ELSE i.fast_lease_id END,
                    lease_expires_at = t.now + $17::interval,
                    deadline = COALESCE(inp.next_deadline, t.now + interval '1 hour'),
                    external_recheck_at = NULL,
                    first_grant_after = NULL
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE i.tenant = inp.tenant
                  AND i.work_id = inp.carrier_work_id
                  AND i.outcome_kind IS NULL
                  AND i.lease_id = inp.prev_lease_id
                  AND i.lease_expires_at > t.now
                  AND (
                      SELECT g.generation
                      FROM bifrost_allocation.generation AS g
                      WHERE g.tenant = i.tenant
                        AND g.scope = i.scope) = inp.expected_gen
                RETURNING inp.ord, t.now AS rotated_at
            ),
            updated_runs AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = inp.expected_rev + 1,
                    status = 'Running',
                    current_node = inp.next_node,
                    current_effect_scope = inp.next_effect_scope,
                    staged_dispatch = inp.staged,
                    active_work_id = inp.carrier_work_id,
                    attempt = 0,
                    updated_at = t.now
                FROM input AS inp
                JOIN rotated_intent AS ri ON ri.ord = inp.ord
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND wr.generation = inp.expected_gen
                  AND wr.revision = inp.expected_rev
                  AND wr.status IN ('Running', 'Waiting')
                RETURNING inp.ord, wr.run_id
            ),
            handoff_checkpoints AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                       inp.next_effect_scope,
                       inp.state_json::jsonb,
                       CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                       inp.staged, t.now
                FROM input AS inp
                JOIN updated_runs AS ur ON ur.ord = inp.ord
                CROSS JOIN timing AS t
            )
            SELECT array_agg(ur.ord), array_agg(ur.run_id), array_agg(ri.rotated_at)
            INTO v_ords, v_run_ids, v_times
            FROM updated_runs AS ur
            JOIN rotated_intent AS ri ON ri.ord = ur.ord;

            IF p_side_ord IS NOT NULL AND v_ords IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_times[1], v_ords, v_run_ids, $1, $2, $3, $4, $5, $6, $7,
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY
            SELECT r.ord, r.rotated_at
            FROM unnest(v_ords, v_times) AS r(ord, rotated_at)
            ORDER BY r.ord;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.finish_carriers_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], p_side_ord integer[] DEFAULT NULL, p_side_kind smallint[] DEFAULT NULL, p_side_uuid1 uuid[] DEFAULT NULL, p_side_uuid2 uuid[] DEFAULT NULL, p_side_uuid3 uuid[] DEFAULT NULL, p_side_int integer[] DEFAULT NULL, p_side_big bigint[] DEFAULT NULL, p_side_text1 text[] DEFAULT NULL, p_side_text2 text[] DEFAULT NULL, p_side_text3 text[] DEFAULT NULL, p_side_text4 text[] DEFAULT NULL, p_side_text5 text[] DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_fin_ords integer[];
            v_fin_pools text[];
            v_fin_tenants text[];
            v_fin_run_ids uuid[];
            v_fin_at timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF cardinality($1) > 0 THEN
                WITH input AS MATERIALIZED (
                    SELECT ord,
                           tenant COLLATE "C" AS tenant,
                           wf_name COLLATE "C" AS wf_name,
                           wf_ver,
                           scope COLLATE "C" AS scope,
                           expected_gen, expected_rev,
                           carrier_work_id, prev_lease_id, prev_result_ref,
                           status, state_json, loops_json, COALESCE(o.kind, 1)::smallint AS disposition, o.reason
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[], $10::text[],
                        $11::text[], $12::text[], $13::text[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                             carrier_work_id, prev_lease_id, prev_result_ref,
                             status, state_json, loops_json)
                    LEFT JOIN unnest(p_side_ord, p_side_kind, p_side_uuid1, p_side_int, p_side_text1)
                        AS o(item, tag, work_id, kind, reason)
                        ON o.tag = 10 AND o.item = u.ord AND o.work_id = u.carrier_work_id
                ),
                locked_runs AS MATERIALIZED (
                    SELECT inp.ord, t.tid
                    FROM (
                        SELECT *
                        FROM input
                        ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = inp.tenant
                          AND wr0.workflow_name = inp.wf_name
                          AND wr0.workflow_version = inp.wf_ver
                          AND wr0.scope >= inp.scope
                          AND wr0.scope <= inp.scope
                          AND wr0.generation = inp.expected_gen
                          AND wr0.revision = inp.expected_rev
                          AND wr0.status IN ('Running', 'Waiting')
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE
                    ) AS t
                ),
                locked_intents AS MATERIALIZED (
                    SELECT inp.ord
                    FROM (
                        SELECT i0.ord, i0.tenant, i0.carrier_work_id, i0.wf_name, i0.wf_ver, i0.scope
                        FROM input AS i0
                        JOIN locked_runs AS lr0 ON lr0.ord = i0.ord
                        ORDER BY i0.tenant COLLATE "C", i0.wf_name COLLATE "C", i0.wf_ver, i0.scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT 1
                        FROM bifrost_allocation.intent AS ai
                        WHERE ai.tenant = inp.tenant
                          AND ai.work_id = inp.carrier_work_id
                          AND ai.outcome_kind IS NULL
                        FOR NO KEY UPDATE
                    ) AS held
                ),
                timing AS MATERIALIZED (
                    SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                    FROM (SELECT (SELECT count(*) FROM locked_runs) + (SELECT count(*) FROM locked_intents) AS held) AS locks
                ),
                completed_intent AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = inp.disposition,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN t.now ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(inp.prev_result_ref, '') ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN inp.reason ELSE i.outcome_reason END
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE i.tenant = inp.tenant
                      AND i.work_id = inp.carrier_work_id
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = inp.prev_lease_id
                      AND i.lease_expires_at > t.now
                      AND (
                          SELECT g.generation
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = i.tenant
                            AND g.scope = i.scope) = inp.expected_gen
                    RETURNING inp.ord, inp.disposition, inp.reason, i.tenant, i.work_id, i.revision, inp.prev_lease_id AS lid, inp.prev_result_ref AS res, i.fast_claim, i.fast_lease_id,
                              i.pool,
                              (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL) AS counted
                ),
                fallback_outcomes AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT ci.tenant, ci.work_id, ci.revision, ci.disposition, NULLIF(ci.res, ''), ci.reason, ci.lid, t.now
                    FROM completed_intent AS ci
                    CROSS JOIN timing AS t
                    WHERE NOT (ci.fast_claim AND ci.fast_lease_id IS NOT NULL AND ci.revision = 1)
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        status = inp.status,
                        current_node = NULL,
                        current_effect_scope = NULL,
                        staged_dispatch = NULL,
                        active_work_id = NULL,
                        attempt = 0,
                        updated_at = t.now
                    FROM input AS inp
                    JOIN completed_intent AS ci ON ci.ord = inp.ord
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE wr.ctid = lr.tid
                      AND wr.generation = inp.expected_gen
                      AND wr.revision = inp.expected_rev
                      AND wr.status IN ('Running', 'Waiting')
                    RETURNING inp.ord, wr.run_id, t.now AS finished_at
                ),
                finish_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, NULL, NULL,
                           inp.state_json::jsonb,
                           CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                           NULL, t.now
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                    CROSS JOIN timing AS t
                )
                SELECT array_agg(ur.ord) FILTER (WHERE ur.ord IS NOT NULL),
                       array_agg(ur.run_id) FILTER (WHERE ur.ord IS NOT NULL),
                       min(ur.finished_at),
                       array_agg(ci.pool) FILTER (WHERE ci.counted AND ur.ord IS NOT NULL),
                       array_agg(ci.tenant) FILTER (WHERE ci.counted AND ur.ord IS NOT NULL)
                INTO v_fin_ords, v_fin_run_ids, v_fin_at, v_fin_pools, v_fin_tenants
                FROM completed_intent AS ci
                LEFT JOIN updated_runs AS ur ON ur.ord = ci.ord;

                IF p_side_ord IS NOT NULL AND v_fin_ords IS NOT NULL THEN
                    PERFORM bifrost_server.kernel_side_records_v1(
                        v_fin_at, v_fin_ords, v_fin_run_ids, $1, $2, $3, $4, $5, $6, $7,
                        p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                END IF;

                IF v_fin_pools IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(v_fin_pools, v_fin_tenants);
                END IF;
            END IF;

            RETURN QUERY
            SELECT f.ord
            FROM unnest(v_fin_ords) AS f(ord);
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.release_slot_v2(text[], uuid[], uuid[], boolean, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS integer
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_pools text[];
            v_tenants text[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0
            FROM unnest($1::text[], $2::uuid[], $3::uuid[]) AS u(tenant, work_id, lease_id)
            JOIN bifrost_server.workflow_slot AS s
              ON s.tenant = u.tenant
             AND s.work_id = u.work_id
            WHERE wr.tenant = s.tenant
              AND wr.workflow_name = s.workflow_name
              AND wr.workflow_version = s.workflow_version
              AND wr.scope = s.scope
              AND wr.active_work_id = s.work_id
              AND ($4 OR wr.lease_id = u.lease_id);

            WITH gone AS (
                DELETE FROM bifrost_server.workflow_slot AS s
                USING unnest($1::text[], $2::uuid[]) AS u(tenant, work_id)
                WHERE s.tenant = u.tenant
                  AND s.work_id = u.work_id
                  AND NOT EXISTS (
                      SELECT 1
                      FROM bifrost_server.workflow_run AS wr
                      WHERE wr.tenant = s.tenant
                        AND wr.workflow_name = s.workflow_name
                        AND wr.workflow_version = s.workflow_version
                        AND wr.scope = s.scope
                        AND wr.active_work_id = s.work_id
                        AND wr.status = 'Running'
                        AND wr.lease_expires_at IS NOT NULL)
                RETURNING s.pool, s.tenant
            )
            SELECT array_agg(g.pool), array_agg(g.tenant)
            INTO v_pools, v_tenants
            FROM gone AS g;

            IF v_pools IS NULL THEN
                RETURN 0;
            END IF;

            PERFORM bifrost_server.lower_pool_counts_v1(v_pools, v_tenants);
            RETURN cardinality(v_pools);
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.claim_expired_leases_v2(text, interval, integer, text DEFAULT NULL, text DEFAULT NULL, integer DEFAULT NULL, text DEFAULT NULL, boolean DEFAULT false, p_service_schema text DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_tenant text, o_workflow_name text, o_workflow_version integer, o_scope text,
            o_work_id uuid, o_invocation_id uuid, o_taken_at timestamptz,
            o_lease_id uuid, o_lease_expires_at timestamptz, o_attempt integer,
            o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer,
            o_current_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_run_origin text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_pools text[];
            v_tenants text[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            -- A row lock can follow an update beyond the statement snapshot.
            -- Match by logical key so both updates can find the visible version.
            IF $4 IS NULL THEN
                IF $8 THEN
                    WITH stale_targets AS MATERIALIZED (
                        SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id
                        FROM (
                            SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id
                            FROM bifrost_server.workflow_slot AS s
                            WHERE s.pool = $1
                            ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C"
                            OFFSET 0
                        ) AS s
                        CROSS JOIN LATERAL (
                            SELECT 1
                            FROM bifrost_server.workflow_run AS wr0
                            WHERE wr0.tenant = s.tenant
                              AND wr0.workflow_name = s.workflow_name
                              AND wr0.workflow_version = s.workflow_version
                              AND wr0.scope >= s.scope
                              AND wr0.scope <= s.scope
                              AND wr0.active_work_id = s.work_id
                              AND wr0.status = 'Running'
                              AND wr0.lease_expires_at <= clock_timestamp()
                              AND ($9 IS NULL OR wr0.service_schema = $9)
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM bifrost_allocation.generation AS g
                                  WHERE g.tenant = wr0.tenant
                                    AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                                    AND g.generation = wr0.generation)
                            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                            LIMIT 1
                            FOR NO KEY UPDATE
                        ) AS t
                    )
                    UPDATE bifrost_server.workflow_run AS wr
                    SET lease_id = NULL,
                        lease_expires_at = NULL,
                        active_work_id = NULL
                    FROM stale_targets AS st
                    WHERE wr.tenant = st.tenant
                      AND wr.workflow_name = st.workflow_name
                      AND wr.workflow_version = st.workflow_version
                      AND wr.scope = st.scope
                      AND wr.active_work_id = st.work_id;
                END IF;

                WITH gone AS (
                    DELETE FROM bifrost_server.workflow_slot AS s
                    WHERE s.pool = $1
                      AND NOT EXISTS (
                          SELECT 1
                          FROM (
                              SELECT 1
                              FROM bifrost_server.workflow_run AS wr
                              WHERE wr.tenant = s.tenant
                                AND wr.workflow_name = s.workflow_name
                                AND wr.workflow_version = s.workflow_version
                                AND wr.scope >= s.scope
                                AND wr.scope <= s.scope
                                AND wr.active_work_id = s.work_id
                                AND wr.status = 'Running'
                                AND wr.lease_expires_at IS NOT NULL
                              ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                              LIMIT 1
                          ) AS live_run)
                    RETURNING s.pool, s.tenant
                )
                SELECT array_agg(g.pool), array_agg(g.tenant)
                INTO v_pools, v_tenants
                FROM gone AS g;

                IF v_pools IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(v_pools, v_tenants);
                END IF;
            END IF;

            RETURN QUERY
            WITH due AS MATERIALIZED (
                SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id, s.invocation_id, s.taken_at
                FROM (
                    SELECT s0.tenant, s0.workflow_name, s0.workflow_version, s0.scope, s0.work_id, s0.invocation_id, s0.taken_at
                    FROM bifrost_server.workflow_slot AS s0
                    WHERE s0.pool = $1
                      AND ($4 IS NULL OR (s0.tenant COLLATE "C", s0.workflow_name COLLATE "C", s0.workflow_version, s0.scope COLLATE "C") > ($4 COLLATE "C", $5 COLLATE "C", $6, $7 COLLATE "C"))
                    ORDER BY s0.tenant COLLATE "C", s0.workflow_name COLLATE "C", s0.workflow_version, s0.scope COLLATE "C"
                    OFFSET 0
                ) AS s
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = s.tenant
                      AND wr.workflow_name = s.workflow_name
                      AND wr.workflow_version = s.workflow_version
                      AND wr.scope >= s.scope
                      AND wr.scope <= s.scope
                      AND wr.active_work_id = s.work_id
                      AND wr.status = 'Running'
                      AND wr.lease_expires_at <= clock_timestamp()
                      AND ($9 IS NULL OR wr.service_schema = $9)
                      AND (NOT $8 OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr.tenant
                            AND g.scope = CASE WHEN wr.service_schema = '' THEN ('wf:' || wr.workflow_name || '@' || wr.workflow_version::text || ':' || wr.scope) COLLATE "C" ELSE wr.scope END
                            AND g.generation = wr.generation))
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE OF wr SKIP LOCKED
                ) AS t
                LIMIT $3
            ),
            decided AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS held FROM due) AS locks
            ),
            claimed AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET lease_id = gen_random_uuid(),
                    lease_expires_at = t.now + $2,
                    attempt = wr.attempt + 1
                FROM due AS d
                CROSS JOIN decided AS t
                WHERE wr.tenant = d.tenant
                  AND wr.workflow_name = d.workflow_name
                  AND wr.workflow_version = d.workflow_version
                  AND wr.scope = d.scope
                  AND wr.active_work_id = d.work_id
                  AND wr.lease_expires_at <= t.now
                RETURNING d.tenant, d.workflow_name, d.workflow_version, d.scope,
                          d.work_id, d.invocation_id, d.taken_at, wr.run_id,
                          wr.lease_id, wr.lease_expires_at, wr.attempt,
                          wr.deployment_id, wr.graph_digest, wr.generation, wr.revision,
                          wr.current_node, wr.current_effect_scope, wr.staged_dispatch::text AS staged_text, wr.run_origin::text AS origin_text
            )
            SELECT c.tenant, c.workflow_name, c.workflow_version, c.scope,
                   c.work_id, c.invocation_id, c.taken_at,
                   c.lease_id, c.lease_expires_at, c.attempt,
                   c.deployment_id, c.graph_digest, c.generation, c.revision,
                   c.current_node, c.current_effect_scope,
                   COALESCE(cp.state_envelope::text, '{}'),
                   COALESCE(cp.loop_iterations::text, '{}'),
                   c.staged_text, c.origin_text
            FROM claimed AS c
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = c.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.materialize_carrier_v2(text, uuid, bigint, uuid, uuid, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS boolean
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_run bifrost_server.workflow_run%ROWTYPE;
            v_pool text;
            v_taken_at timestamptz;
            v_wf_name text;
            v_wf_ver integer;
            v_scope text;
            v_now timestamptz;
            v_operation_key text;
            v_deadline_text text;
            v_deadline timestamptz;
            v_rows integer;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            SELECT s.pool, s.taken_at, s.workflow_name, s.workflow_version, s.scope
            INTO v_pool, v_taken_at, v_wf_name, v_wf_ver, v_scope
            FROM bifrost_server.workflow_slot AS s
            WHERE s.tenant = $1
              AND s.work_id = $4
              AND s.invocation_id = $2;
            IF NOT FOUND THEN
                RETURN false;
            END IF;

            SELECT wr.*
            INTO v_run
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = v_wf_name
              AND wr.workflow_version = v_wf_ver
              AND wr.scope = v_scope
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN false;
            END IF;

            v_now := clock_timestamp();
            IF v_run.active_work_id IS DISTINCT FROM $4
               OR v_run.generation <> $3
               OR v_run.status <> 'Running'
               OR v_run.lease_id IS DISTINCT FROM $5
               OR v_run.lease_expires_at IS NULL
               OR v_run.lease_expires_at <= v_now THEN
                RETURN false;
            END IF;

            v_operation_key := coalesce(v_run.staged_dispatch->>'k', v_run.staged_dispatch->>'operationKey', replace(v_run.staged_dispatch->>'i', '-', ''), $2::text)
                || CASE WHEN v_run.generation > 1 THEN ':g' || v_run.generation::text ELSE '' END;
            v_deadline_text := coalesce(v_run.staged_dispatch->>'u', v_run.staged_dispatch->>'deadlineUtc');
            v_deadline := CASE
                WHEN v_deadline_text IS NOT NULL AND pg_input_is_valid(v_deadline_text, 'timestamptz') THEN v_deadline_text::timestamptz
                ELSE v_now + interval '1 hour' END;

            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id, foreign_leased)
            VALUES (
                v_run.tenant, $2, 'wf:' || v_run.workflow_name || '@' || v_run.workflow_version::text || ':' || v_run.scope,
                v_run.generation, v_pool, v_operation_key,
                sha256(''::bytea), '',
                v_deadline, $4, v_taken_at, $5, v_run.lease_expires_at, TRUE, TRUE, $5, TRUE)
            ON CONFLICT DO NOTHING;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
            IF v_rows = 0 THEN
                RETURN false;
            END IF;

            DELETE FROM bifrost_server.workflow_slot AS s
            WHERE s.tenant = $1
              AND s.work_id = $4;

            UPDATE bifrost_server.workflow_run AS wr
            SET lease_id = NULL,
                lease_expires_at = NULL
            WHERE wr.tenant = v_run.tenant
              AND wr.workflow_name = v_run.workflow_name
              AND wr.workflow_version = v_run.workflow_version
              AND wr.scope = v_run.scope;

            RETURN true;
        END
        $kernel$;
        """;

    /// <summary>Lease renewal and the cross-pool hand-off: <c>renew_leases_v1</c> and <c>hand_off_cross_pool_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// <c>renew_leases_v1(tenants, names, versions, scopes, work ids, lease ids, duration, p_check_generation, p_wait,
    /// recovery epoch)</c> is one exchange. Locks: runs in key order with <c>SKIP LOCKED</c>. The clock is sampled one time
    /// after the locks. A lease that ends after the sample gets the later of its expiry and the sample plus the duration.
    /// Codes, with the position of the item from 1: 1 Applied with the expiry, 6 Stale, 7 Busy.
    /// </para>
    /// <para>
    /// <c>hand_off_cross_pool_v1</c> moves the step of a run to another pool, one exchange for a batch. Item arrays:
    /// ordinal, run key, generation, revision, work, lease, next node, state, loops, effect scope, staged dispatch, source
    /// pool, target pool, reserved flag, next work, lease and invocation ids, and the limits of the target pool (workflow
    /// capacity, tenant capacity, pool limit, tenant limit). Scalars: lease duration, <c>p_check_generation</c>,
    /// <c>p_wait</c>, the side arrays, the recovery epoch, and two optional item arrays by name: <c>p_source_carrier</c>
    /// and <c>p_carrier</c>. Locks: the generation rows of the carrier targets in key order (<c>FOR KEY SHARE</c>, with
    /// <c>SKIP LOCKED</c>), runs in key order with <c>SKIP LOCKED</c>, slot rows, the open intent rows of the carrier
    /// sources, then the source and target pool rows in pool order. The clock is sampled one time after the locks. Each
    /// applied item frees its place in the source pool. With a reserved place and room in the target pool it gets the
    /// lease in the same commit; if not, it gets a continuation queue row in the target pool. Codes: 1 Applied (with
    /// <c>o_admitted</c>, the sample, the lease expiry and <c>o_carried</c>), 6 Stale, 7 Busy, 8 Conflict, 10 NotFound,
    /// 11 Superseded, 15 Invalid, 16 PoolMismatch, 17 PendingOverloaded.
    /// </para>
    /// <para>
    /// The carrier route of DR-8. <c>p_source_carrier</c> marks an item whose expected claim is the lease of an open
    /// allocator intent row, not a kernel lease: the intent must belong to the generation scope of the run, hold that lease
    /// after the sample, and be in the source pool, and the run must hold no kernel lease. Such an item completes its intent
    /// (the outcome, and the pool count of a fast claim) in place of the slot release. <c>p_carrier</c> holds, for an item
    /// whose target pool needs a carrier (supervised, isolated, quota, fairness, FIFO, share, batch or external work, or a
    /// step with retry), the allocator intent of its successor as JSON: <c>s</c> the generation scope, <c>o</c> the
    /// operation key, <c>f</c> the request fingerprint in hex, <c>p</c> the payload, <c>d</c> the admission window in
    /// microseconds (more than 0), <c>r</c> the priority, <c>k</c> the dispatch key, <c>t</c> the first stripe, <c>v</c>
    /// the virtual-time offset (absent when the pool has no virtual rank), <c>c</c> true for a capacity pool, <c>q</c> the
    /// fairness key, <c>a</c> the delay of the first grant in microseconds (0 or more, absent for none), <c>n</c> the
    /// continuation mark, and the pool policy that the allocator checks at its reservation: <c>cp</c> and <c>ct</c> the
    /// pending ceilings of the pool and the tenant for the work class, <c>fp</c> and <c>fc</c> the fairness pending and
    /// concurrency limits (0 for none), <c>vp</c> the ordering identity, and <c>rv</c>, <c>rs</c>, <c>re</c>, <c>rn</c> the
    /// relaxed topology. The function adds <c>d</c> and <c>a</c> to its own sample, so the deadline is always after the
    /// sample and no host time is stored (U-16). Such an item writes the intent row and its pending row in the target pool
    /// and never a queue row or a kernel lease: the allocator grants the carrier lease after the commit. The item passes
    /// the admission of the allocator first, after the locks: a target pool row whose configuration (the capacities of
    /// the item, the ordering identity, the relaxed topology and the fairness limits) differs gives 16, and a pool, tenant
    /// or fairness-key pending count at its ceiling gives 17. Both write nothing. A pending row is in one of three dispatch
    /// forms (stripe -2, -1, or 0 and more), so each count is the sum over the three partial indexes of those forms. An intent that already holds the
    /// operation key of the successor gives 8 and writes nothing. A generation row that an operator holds gives 7.
    /// </para>
    /// </remarks>
    private const string RenewAndCrossPool = """
        CREATE FUNCTION bifrost_server.renew_leases_v1(
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_work_id uuid[],
            p_lease_id uuid[],
            p_lease interval,
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_code smallint, o_lease_expires_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_expires timestamptz[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_tenant), 0) = 0 THEN
                RETURN;
            END IF;

            IF p_wait THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver AND wr0.scope = k.scope
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            WITH input AS MATERIALIZED (
                SELECT u.pos::integer AS ord,
                       u.tenant COLLATE "C" AS tenant,
                       u.wf_name COLLATE "C" AS wf_name,
                       u.wf_ver,
                       u.scope COLLATE "C" AS scope,
                       u.work_id, u.lease_id
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id, p_lease_id)
                    WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id, pos)
            ),
            locked_runs AS MATERIALIZED (
                SELECT inp.ord, t.tid
                FROM (
                    SELECT *
                    FROM input
                    ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT wr0.ctid AS tid
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = inp.tenant
                      AND wr0.workflow_name = inp.wf_name
                      AND wr0.workflow_version = inp.wf_ver
                      AND wr0.scope >= inp.scope
                      AND wr0.scope <= inp.scope
                      AND wr0.status = 'Running'
                      AND wr0.active_work_id = inp.work_id
                      AND wr0.lease_id = inp.lease_id
                      AND (NOT p_check_generation OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr0.tenant
                            AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                            AND g.generation = wr0.generation))
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS t
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS held FROM locked_runs) AS locks
            ),
            renewed AS (
                UPDATE bifrost_server.workflow_run AS wr
                SET lease_expires_at = greatest(wr.lease_expires_at, t.now + p_lease)
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND wr.status = 'Running'
                  AND wr.active_work_id = inp.work_id
                  AND wr.lease_id = inp.lease_id
                  AND wr.lease_expires_at > t.now
                RETURNING inp.ord, wr.lease_expires_at
            )
            SELECT array_agg(r.ord), array_agg(r.lease_expires_at)
            INTO v_ords, v_expires
            FROM renewed AS r;

            RETURN QUERY
            SELECT r.ord, 1::smallint, r.expires
            FROM unnest(v_ords, v_expires) AS r(ord, expires);

            RETURN QUERY
            SELECT u.pos::integer,
                   CASE WHEN NOT p_wait AND EXISTS (
                       SELECT 1
                       FROM bifrost_server.workflow_run AS wr0
                       WHERE wr0.tenant = u.tenant COLLATE "C"
                         AND wr0.workflow_name = u.wf_name COLLATE "C"
                         AND wr0.workflow_version = u.wf_ver
                         AND wr0.scope = u.scope COLLATE "C"
                         AND wr0.status = 'Running'
                         AND wr0.active_work_id = u.work_id
                         AND wr0.lease_id = u.lease_id
                         AND wr0.lease_expires_at > clock_timestamp()) THEN 7::smallint ELSE 6::smallint END,
                   NULL::timestamptz
            FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id, p_lease_id)
                WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id, pos)
            WHERE NOT (u.pos::integer = ANY(COALESCE(v_ords, ARRAY[]::integer[])));
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.hand_off_cross_pool_v1(
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_work_id uuid[],
            p_prev_lease_id uuid[],
            p_next_node text[],
            p_state text[],
            p_loops text[],
            p_next_effect_scope text[],
            p_staged text[],
            p_source_pool text[],
            p_target_pool text[],
            p_reserved boolean[],
            p_next_work_id uuid[],
            p_next_lease_id uuid[],
            p_next_invocation_id uuid[],
            p_workflow_capacity integer[],
            p_tenant_capacity integer[],
            p_pool_limit integer[],
            p_tenant_limit integer[],
            p_lease interval,
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_source_carrier boolean[] DEFAULT NULL,
            p_carrier jsonb[] DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_code smallint, o_admitted boolean, o_committed_at timestamptz, o_lease_expires_at timestamptz, o_carried boolean)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            it record;
            v_now timestamptz;
            v_r_pos bigint[];
            v_tid tid;
            v_run_id uuid;
            v_rgen bigint;
            v_rrev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_schema text;
            v_freed text;
            v_admit boolean;
            v_room integer;
            v_tenant_open integer;
            v_next_expires timestamptz;
            v_g_pos bigint[];
            v_gscope text;
            v_src_carrier boolean;
            v_carrier jsonb;
            v_i_lease uuid;
            v_i_expires timestamptz;
            v_i_scope text;
            v_i_gen bigint;
            v_i_pool text;
            v_i_rev bigint;
            v_i_fast boolean;
            v_i_counted boolean;
            v_rows integer;
            v_vt bigint;
            v_deadline timestamptz;
            v_refusal smallint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            IF p_carrier IS NOT NULL THEN
                IF p_wait THEN
                    SELECT array_agg(k.pos)
                    INTO v_g_pos
                    FROM (
                        SELECT u.pos, u.tenant COLLATE "C" AS tenant, (u.carrier->>'s') COLLATE "C" AS gscope
                        FROM unnest(p_tenant, p_carrier) WITH ORDINALITY AS u(tenant, carrier, pos)
                        WHERE u.carrier IS NOT NULL
                        ORDER BY 2, 3, 1
                        OFFSET 0
                    ) AS k
                    CROSS JOIN LATERAL (
                        SELECT 1
                        FROM bifrost_allocation.generation AS g0
                        WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                        FOR KEY SHARE
                    ) AS g;
                ELSE
                    SELECT array_agg(k.pos)
                    INTO v_g_pos
                    FROM (
                        SELECT u.pos, u.tenant COLLATE "C" AS tenant, (u.carrier->>'s') COLLATE "C" AS gscope
                        FROM unnest(p_tenant, p_carrier) WITH ORDINALITY AS u(tenant, carrier, pos)
                        WHERE u.carrier IS NOT NULL
                        ORDER BY 2, 3, 1
                        OFFSET 0
                    ) AS k
                    CROSS JOIN LATERAL (
                        SELECT 1
                        FROM bifrost_allocation.generation AS g0
                        WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                        FOR KEY SHARE SKIP LOCKED
                    ) AS g;
                END IF;
            END IF;

            IF p_wait THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver AND wr0.scope = k.scope
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            SELECT array_agg(k.pos)
            INTO v_r_pos
            FROM (
                SELECT u.pos, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
                ORDER BY 2, 3, 4, 5, 1
                OFFSET 0
            ) AS k
            CROSS JOIN LATERAL (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver AND wr0.scope = k.scope
                FOR NO KEY UPDATE SKIP LOCKED
            ) AS r;

            PERFORM 1
            FROM bifrost_server.workflow_slot AS s
            WHERE (s.tenant, s.work_id) IN (
                SELECT u.tenant, u.work_id
                FROM unnest(p_tenant, p_work_id) WITH ORDINALITY AS u(tenant, work_id, pos)
                WHERE u.pos = ANY(v_r_pos))
            ORDER BY s.tenant, s.work_id
            FOR UPDATE;

            IF p_source_carrier IS NOT NULL THEN
                PERFORM 1
                FROM bifrost_allocation.intent AS i
                WHERE (i.tenant, i.work_id) IN (
                    SELECT u.tenant, u.work_id
                    FROM unnest(p_tenant, p_work_id, p_source_carrier) WITH ORDINALITY AS u(tenant, work_id, src, pos)
                    WHERE u.src AND u.pos = ANY(v_r_pos))
                  AND i.outcome_kind IS NULL
                ORDER BY i.tenant, i.work_id
                FOR NO KEY UPDATE;
            END IF;

            PERFORM 1
            FROM bifrost_allocation.pool AS p
            WHERE p.pool IN (
                SELECT x.pool
                FROM unnest(p_source_pool, p_target_pool) WITH ORDINALITY AS u(source_pool, target_pool, pos)
                CROSS JOIN LATERAL (VALUES (u.source_pool), (u.target_pool)) AS x(pool)
                WHERE u.pos = ANY(v_r_pos))
            ORDER BY p.pool COLLATE "C"
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            FOR it IN
                SELECT u.*, COALESCE(o.kind, 1)::smallint AS disposition, o.reason
                FROM unnest(
                    p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_work_id, p_prev_lease_id,
                    p_next_node, p_state, p_loops, p_next_effect_scope, p_staged, p_source_pool, p_target_pool, p_reserved,
                    p_next_work_id, p_next_lease_id, p_next_invocation_id, p_workflow_capacity, p_tenant_capacity, p_pool_limit, p_tenant_limit)
                    WITH ORDINALITY AS u(
                        ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                        next_node, state, loops, next_effect_scope, staged, source_pool, target_pool, reserved,
                        next_work_id, next_lease_id, next_invocation_id, workflow_capacity, tenant_capacity, pool_limit, tenant_limit, pos)
                LEFT JOIN unnest(p_side_ord, p_side_kind, p_side_uuid1, p_side_int, p_side_text1)
                    AS o(item, tag, work_id, kind, reason)
                    ON o.tag = 10 AND o.item = u.ord AND o.work_id = u.work_id
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.pos
            LOOP
                o_ord := it.ord; o_code := NULL; o_admitted := false; o_committed_at := NULL; o_lease_expires_at := NULL; o_carried := false;
                v_src_carrier := COALESCE(p_source_carrier[it.pos::integer], false);
                v_carrier := CASE WHEN p_carrier IS NULL THEN NULL ELSE p_carrier[it.pos::integer] END;

                IF it.state IS NULL OR NOT pg_input_is_valid(it.state, 'jsonb')
                   OR NOT pg_input_is_valid(COALESCE(it.loops, '{}'), 'jsonb')
                   OR (COALESCE(it.staged, '') <> '' AND NOT pg_input_is_valid(it.staged, 'jsonb'))
                   OR COALESCE(it.next_node, '') = '' OR COALESCE(it.target_pool, '') = '' OR it.next_invocation_id IS NULL
                   OR (v_carrier IS NOT NULL AND (
                       jsonb_typeof(v_carrier) <> 'object'
                       OR COALESCE(v_carrier->>'s', '') = '' OR COALESCE(v_carrier->>'o', '') = '' OR v_carrier->>'p' IS NULL
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'d', ''), 'bigint')
                       OR NOT COALESCE(v_carrier->>'f', '') ~ '^[0-9a-f]{64}$'
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'r', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'t', ''), 'integer')
                       OR (v_carrier ? 'v' AND NOT pg_input_is_valid(COALESCE(v_carrier->>'v', ''), 'bigint'))
                       OR (v_carrier ? 'a' AND NOT pg_input_is_valid(COALESCE(v_carrier->>'a', ''), 'bigint'))
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'cp', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'ct', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'fp', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'fc', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'rv', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'rs', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'re', ''), 'boolean')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'rn', ''), 'integer')
                       OR (v_carrier->>'vp') IS NULL
                       OR (v_carrier->>'d')::bigint <= 0
                       OR (v_carrier ? 'a' AND (v_carrier->>'a')::bigint < 0)
                       OR (v_carrier->>'cp')::integer <= 0 OR (v_carrier->>'ct')::integer <= 0)) THEN
                    o_code := 15;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF array_position(v_r_pos, it.pos) IS NULL THEN
                    o_code := CASE WHEN EXISTS (
                        SELECT 1 FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver AND wr.scope = it.scope)
                        THEN 7 ELSE 10 END;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at, wr.service_schema
                INTO v_tid, v_run_id, v_rgen, v_rrev, v_status, v_active, v_lease, v_expires, v_schema
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver AND wr.scope = it.scope;

                IF v_rgen <> it.expected_gen OR (p_check_generation AND NOT EXISTS (
                        SELECT 1
                        FROM bifrost_allocation.generation AS g
                        WHERE g.tenant = it.tenant
                          AND g.scope = CASE WHEN v_schema = '' THEN 'wf:' || it.wf_name || '@' || it.wf_ver::text || ':' || it.scope ELSE it.scope END
                          AND g.generation = it.expected_gen)) THEN
                    o_code := 11;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                v_gscope := CASE WHEN v_schema = '' THEN 'wf:' || it.wf_name || '@' || it.wf_ver::text || ':' || it.scope ELSE it.scope END;
                IF v_carrier IS NOT NULL THEN
                    IF v_carrier->>'s' IS DISTINCT FROM v_gscope THEN
                        o_code := 15;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    IF array_position(v_g_pos, it.pos) IS NULL THEN
                        o_code := CASE WHEN EXISTS (
                            SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = it.tenant AND g.scope = v_gscope) THEN 7 ELSE 11 END;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;
                END IF;

                IF v_src_carrier THEN
                    v_i_lease := NULL; v_i_expires := NULL; v_i_scope := NULL; v_i_gen := NULL; v_i_pool := NULL;
                    SELECT i.lease_id, i.lease_expires_at, i.scope, i.generation, i.pool
                    INTO v_i_lease, v_i_expires, v_i_scope, v_i_gen, v_i_pool
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = it.tenant AND i.work_id = it.work_id AND i.outcome_kind IS NULL;

                    IF v_rrev <> it.expected_rev OR v_status <> 'Running' OR v_lease IS NOT NULL
                       OR (v_active IS NOT NULL AND v_active <> it.work_id)
                       OR v_i_lease IS DISTINCT FROM it.prev_lease_id OR v_i_expires IS NULL OR v_i_expires <= v_now
                       OR v_i_scope IS DISTINCT FROM v_gscope OR v_i_gen IS DISTINCT FROM it.expected_gen THEN
                        o_code := 6;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    IF v_i_pool IS DISTINCT FROM it.source_pool THEN
                        o_code := 15;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;
                ELSIF v_rrev <> it.expected_rev OR v_status <> 'Running' OR v_active IS DISTINCT FROM it.work_id
                   OR v_lease IS DISTINCT FROM it.prev_lease_id OR v_expires IS NULL OR v_expires <= v_now THEN
                    o_code := 6;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF v_carrier IS NOT NULL THEN
                    v_refusal := CASE
                        WHEN NOT EXISTS (
                            SELECT 1
                            FROM bifrost_allocation.pool AS cp
                            WHERE cp.pool = it.target_pool
                              AND cp.workflow_capacity = it.workflow_capacity
                              AND cp.workflow_tenant_capacity = it.tenant_capacity
                              AND COALESCE(cp.virtual_policy, '') = v_carrier->>'vp'
                              AND (cp.relaxed_version, cp.relaxed_sizing_input, cp.relaxed_explicit, cp.relaxed_stripes)
                                  = ((v_carrier->>'rv')::integer, (v_carrier->>'rs')::integer, (v_carrier->>'re')::boolean, (v_carrier->>'rn')::integer)
                              AND COALESCE(cp.fairness_pending, 0) = (v_carrier->>'fp')::integer
                              AND COALESCE(cp.fairness_concurrency, 0) = (v_carrier->>'fc')::integer) THEN 16::smallint
                        WHEN (SELECT count(*) FROM (
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -2 LIMIT (v_carrier->>'cp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -1 LIMIT (v_carrier->>'cp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe >= 0 LIMIT (v_carrier->>'cp')::integer)) AS c1) >= (v_carrier->>'cp')::integer
                          OR (SELECT count(*) FROM (
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_stripe = -2 LIMIT (v_carrier->>'ct')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_stripe = -1 LIMIT (v_carrier->>'ct')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_stripe >= 0 LIMIT (v_carrier->>'ct')::integer)) AS c2) >= (v_carrier->>'ct')::integer
                          OR (v_carrier ? 'q' AND (SELECT count(*) FROM (
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_key = COALESCE(v_carrier->>'k', '') AND wp.dispatch_stripe = -2 LIMIT (v_carrier->>'fp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_key = COALESCE(v_carrier->>'k', '') AND wp.dispatch_stripe = -1 LIMIT (v_carrier->>'fp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_key = COALESCE(v_carrier->>'k', '') AND wp.dispatch_stripe >= 0 LIMIT (v_carrier->>'fp')::integer)) AS c3) >= (v_carrier->>'fp')::integer) THEN 17::smallint
                    END;
                    IF v_refusal IS NOT NULL THEN
                        o_code := v_refusal;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    v_deadline := v_now + (v_carrier->>'d')::bigint * interval '1 microsecond';
                    INSERT INTO bifrost_allocation.intent
                        (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                         fairness_key, first_grant_after, is_continuation)
                    VALUES (it.tenant, it.next_invocation_id, v_gscope, it.expected_gen, it.target_pool, v_carrier->>'o',
                            decode(v_carrier->>'f', 'hex'), v_carrier->>'p', v_deadline,
                            NULLIF(v_carrier->>'q', ''),
                            CASE WHEN v_carrier ? 'a' THEN v_now + (v_carrier->>'a')::bigint * interval '1 microsecond' END,
                            COALESCE((v_carrier->>'n')::boolean, false))
                    ON CONFLICT DO NOTHING;
                    GET DIAGNOSTICS v_rows = ROW_COUNT;
                    IF v_rows = 0 THEN
                        o_code := 8;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    v_vt := CASE WHEN v_carrier ? 'v' THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint + (v_carrier->>'v')::bigint END;
                    INSERT INTO bifrost_allocation.workflow_pending
                        (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank,
                         dispatch_scope, dispatch_generation, dispatch_deadline)
                    VALUES (it.tenant, it.next_invocation_id, it.target_pool, (v_carrier->>'r')::integer,
                            CASE WHEN COALESCE((v_carrier->>'c')::boolean, false) THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint ELSE v_vt END,
                            COALESCE(v_carrier->>'k', ''), (v_carrier->>'t')::integer, COALESCE(v_vt, -((v_carrier->>'r')::bigint)),
                            v_gscope, it.expected_gen, v_deadline);
                END IF;

                IF v_src_carrier THEN
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = it.disposition,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN v_now ELSE i.completed_at END,
                        outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN it.reason ELSE i.outcome_reason END
                    WHERE i.tenant = it.tenant AND i.work_id = it.work_id AND i.lease_id = it.prev_lease_id AND i.outcome_kind IS NULL
                    RETURNING i.revision, (i.fast_claim AND i.fast_lease_id IS NOT NULL),
                              (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL)
                    INTO v_i_rev, v_i_fast, v_i_counted;

                    IF NOT (v_i_fast AND v_i_rev = 1) THEN
                        INSERT INTO bifrost_allocation.outcome
                            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                        VALUES (it.tenant, it.work_id, v_i_rev, it.disposition, NULL, it.reason, it.prev_lease_id, v_now);
                    END IF;

                    IF v_i_counted THEN
                        PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_i_pool], ARRAY[it.tenant]);
                    END IF;
                ELSE
                    DELETE FROM bifrost_server.workflow_slot AS s
                    WHERE s.tenant = it.tenant AND s.work_id = it.work_id
                    RETURNING s.pool INTO v_freed;
                    IF v_freed IS NOT NULL THEN
                        PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_freed], ARRAY[it.tenant]);
                    END IF;
                END IF;

                v_admit := false;
                v_next_expires := NULL;
                IF v_carrier IS NULL AND COALESCE(it.reserved, false) AND it.next_work_id IS NOT NULL AND it.next_lease_id IS NOT NULL THEN
                    SELECT greatest(0, it.pool_limit - (p.active_count + (
                        SELECT count(*)::int FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS oi
                            WHERE oi.pool = it.target_pool
                            LIMIT it.pool_limit
                        ) AS po
                    )))
                    INTO v_room
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = it.target_pool
                      AND p.workflow_capacity = it.workflow_capacity
                      AND p.workflow_tenant_capacity = it.tenant_capacity
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -2)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -1)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe >= 0)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = it.target_pool AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                      AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = it.target_pool AND wq.not_before IS NOT NULL AND wq.not_before <= v_now AND wq.queue_kind IN (0, 1, 3));

                    IF COALESCE(v_room, 0) > 0 THEN
                        v_tenant_open := 0;
                        IF it.tenant_limit < it.pool_limit THEN
                            SELECT coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = it.target_pool AND pta.tenant = it.tenant), 0)
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_allocation.open_work AS ti
                                       WHERE ti.pool = it.target_pool AND ti.tenant = it.tenant
                                         AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= v_now)
                                       LIMIT it.tenant_limit) AS trows)
                            INTO v_tenant_open;
                        END IF;

                        IF v_tenant_open < it.tenant_limit THEN
                            v_admit := true;
                            v_next_expires := v_now + p_lease;
                        END IF;
                    END IF;
                END IF;

                UPDATE bifrost_server.workflow_run AS wr
                SET revision = it.expected_rev + 1,
                    status = 'Running',
                    current_node = it.next_node,
                    current_effect_scope = it.next_effect_scope,
                    staged_dispatch = NULLIF(it.staged, '')::jsonb,
                    active_work_id = CASE WHEN v_admit THEN it.next_work_id END,
                    lease_id = CASE WHEN v_admit THEN it.next_lease_id END,
                    lease_expires_at = v_next_expires,
                    attempt = 0,
                    updated_at = v_now
                WHERE wr.ctid = v_tid;

                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                VALUES (v_run_id, it.expected_rev + 1, it.expected_gen, it.next_node, it.next_effect_scope, it.state::jsonb,
                        CASE WHEN COALESCE(it.loops, '{}') = '{}' THEN '{}'::jsonb ELSE it.loops::jsonb END,
                        NULLIF(it.staged, '')::jsonb, v_now);

                IF v_admit THEN
                    INSERT INTO bifrost_server.workflow_slot
                        (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                    VALUES (it.tenant, it.next_work_id, it.next_invocation_id, it.target_pool, it.wf_name, it.wf_ver, it.scope, v_now);

                    UPDATE bifrost_allocation.pool AS p
                    SET active_count = p.active_count + 1
                    WHERE p.pool = it.target_pool;

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    VALUES (it.target_pool, it.tenant, 1)
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
                ELSIF v_carrier IS NULL THEN
                    INSERT INTO bifrost_server.workflow_queue
                        (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                    VALUES (it.target_pool, it.tenant, it.wf_name, it.wf_ver, it.scope, it.next_invocation_id, v_now, NULL, 3)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                    SET pool = EXCLUDED.pool,
                        invocation_id = EXCLUDED.invocation_id,
                        queued_at = EXCLUDED.queued_at,
                        not_before = NULL,
                        queue_kind = 3;
                END IF;

                IF p_side_ord IS NOT NULL THEN
                    PERFORM bifrost_server.kernel_side_records_v1(
                        v_now, ARRAY[it.ord], ARRAY[v_run_id], ARRAY[it.ord], ARRAY[it.tenant], ARRAY[it.wf_name], ARRAY[it.wf_ver],
                        ARRAY[it.scope], ARRAY[it.expected_gen], ARRAY[it.expected_rev],
                        p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                        p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                END IF;

                o_code := 1;
                o_admitted := v_admit;
                o_committed_at := v_now;
                o_lease_expires_at := v_next_expires;
                o_carried := v_carrier IS NOT NULL;
                RETURN NEXT;
            END LOOP;
        END
        $kernel$;
        """;

    /// <summary>The two ways out of review: <c>migrate_run_v1</c> and <c>abandon_run_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// Both are one exchange for one run. Locks, through <c>kernel_lock_for_operator_v1</c>: the generation row (exclusive),
    /// the run, then the slot and the intent of a remaining lease. The clock is sampled one time after the locks. The run
    /// must be in <c>ReviewRequired</c> at the expected generation and revision, and no lease of it can end after the
    /// sample.
    /// </para>
    /// <para>
    /// <c>migrate_run_v1</c> arguments: service schema, run key, expected generation and revision, the target digest,
    /// deployment, format and node, the state that the host made with the adapter, the loops, the adapter digest, the actor,
    /// the reason, the pool and the invocation id of the continuation, the recovery epoch, and the staged dispatch of the
    /// target step that a host that does not plan at claim needs (null for none). It raises the generation, pins the target program,
    /// writes the checkpoint, closes the old visits, moves buffered signals to the new generation, resolves the decision
    /// failures, records an operator event and queues the run. A format 4 target must be published and not retired.
    /// </para>
    /// <para>
    /// <c>abandon_run_v1</c> arguments: service schema, run key, expected generation and revision, actor, reason, and the
    /// parent to release (<c>p_settle_kind</c> 0 finds a child link, 2 names a link, 3 names a barrier and an arm index). It
    /// refuses while an effect permit of the generation is open. It raises the generation, sets <c>Cancelled</c>, closes the
    /// visits and the queue row, records the actor and the reason, and settles the link or the arm in the same commit.
    /// </para>
    /// <para>
    /// Codes of both: 1 Applied, 6 Stale (revision), 7 Busy (a lease is live), 8 Conflict (the run is not in review, the
    /// target program is retired, or a permit is open), 10 NotFound (the run or the target program), 11 Superseded,
    /// 12 Terminal, 15 Invalid. Only Applied writes.
    /// </para>
    /// </remarks>
    private const string MigrateAndAbandon = """
        CREATE FUNCTION bifrost_server.kernel_lock_for_operator_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer)
        RETURNS TABLE (
            o_code smallint,
            o_tid tid,
            o_run_id uuid,
            o_now timestamptz,
            o_gscope text,
            o_work_id uuid,
            o_digest text,
            o_state jsonb,
            o_loops jsonb)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_gscope text;
            v_gen bigint;
            v_tid tid;
            v_run_id uuid;
            v_rgen bigint;
            v_rrev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_digest text;
            v_now timestamptz;
            v_code smallint := 1;
            v_state jsonb;
            v_loops jsonb;
            v_intent_expires timestamptz;
        BEGIN
            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            SELECT g.generation INTO v_gen
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = p_tenant AND g.scope = v_gscope
            FOR UPDATE;

            SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at, wr.graph_digest
            INTO v_tid, v_run_id, v_rgen, v_rrev, v_status, v_active, v_lease, v_expires, v_digest
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope
            FOR NO KEY UPDATE;

            IF v_tid IS NOT NULL AND v_active IS NOT NULL THEN
                PERFORM 1
                FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = v_active
                FOR UPDATE;

                SELECT i.lease_expires_at INTO v_intent_expires
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.work_id = v_active AND i.outcome_kind IS NULL
                FOR NO KEY UPDATE;
            END IF;

            v_now := clock_timestamp();

            IF v_tid IS NULL THEN
                v_code := 10;
            ELSIF v_gen IS DISTINCT FROM p_expected_gen OR v_rgen <> p_expected_gen THEN
                v_code := 11;
            ELSIF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled', 'TimedOut', 'Rejected') THEN
                v_code := 12;
            ELSIF v_rrev <> p_expected_rev THEN
                v_code := 6;
            ELSIF v_status <> 'ReviewRequired' THEN
                v_code := 8;
            ELSIF (v_lease IS NOT NULL AND v_expires > v_now) OR (v_intent_expires IS NOT NULL AND v_intent_expires > v_now) THEN
                v_code := 7;
            ELSE
                SELECT wc.state_envelope, wc.loop_iterations
                INTO v_state, v_loops
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = v_run_id
                ORDER BY wc.revision DESC
                LIMIT 1;
            END IF;

            RETURN QUERY SELECT v_code, v_tid, v_run_id, v_now, v_gscope, v_active, v_digest,
                COALESCE(v_state, '{}'::jsonb), COALESCE(v_loops, '{}'::jsonb);
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.migrate_run_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_target_digest text,
            p_target_deployment_id text,
            p_target_format smallint,
            p_target_node text,
            p_state text,
            p_loops text,
            p_adapter_digest text,
            p_actor text,
            p_reason text,
            p_pool text,
            p_invocation_id uuid,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_staged text DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_generation bigint, o_revision integer, o_now timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            k record;
            v_retired boolean;
            v_slot_pool text;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_state IS NULL OR NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(COALESCE(p_loops, '{}'), 'jsonb')
               OR (p_staged IS NOT NULL AND NOT pg_input_is_valid(p_staged, 'jsonb'))
               OR COALESCE(p_target_node, '') = '' OR COALESCE(p_target_digest, '') = ''
               OR COALESCE(p_pool, '') = '' OR p_invocation_id IS NULL OR COALESCE(p_actor, '') = '' THEN
                RETURN QUERY SELECT 15::smallint, NULL::bigint, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT * INTO k
            FROM bifrost_server.kernel_lock_for_operator_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev);

            IF k.o_code <> 1 THEN
                RETURN QUERY SELECT k.o_code, NULL::bigint, NULL::integer, k.o_now;
                RETURN;
            END IF;

            IF p_target_format = 4 THEN
                SELECT pp.retired INTO v_retired
                FROM bifrost_server.portable_program AS pp
                WHERE pp.tenant = p_tenant AND pp.graph_digest = p_target_digest
                FOR KEY SHARE;
                IF NOT FOUND THEN
                    RETURN QUERY SELECT 10::smallint, NULL::bigint, NULL::integer, k.o_now;
                    RETURN;
                ELSIF v_retired THEN
                    RETURN QUERY SELECT 8::smallint, NULL::bigint, NULL::integer, k.o_now;
                    RETURN;
                END IF;
            END IF;

            UPDATE bifrost_allocation.generation AS g
            SET generation = p_expected_gen + 1
            WHERE g.tenant = p_tenant AND g.scope = k.o_gscope;

            PERFORM bifrost_server.close_visits_v1(p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, k.o_now);

            UPDATE bifrost_server.workflow_signal AS s
            SET awakeable_generation = p_expected_gen + 1
            WHERE s.tenant = p_tenant AND s.workflow_name = p_wf_name AND s.workflow_version = p_wf_ver AND s.scope = p_scope
              AND NOT s.consumed
              AND s.awakeable_generation = p_expected_gen;

            IF k.o_work_id IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = k.o_work_id
                RETURNING s.pool INTO v_slot_pool;
                IF v_slot_pool IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET generation = p_expected_gen + 1,
                revision = p_expected_rev + 1,
                status = 'Running',
                current_node = p_target_node,
                current_effect_scope = replace(p_invocation_id::text, '-', ''),
                staged_dispatch = p_staged::jsonb,
                graph_digest = p_target_digest,
                deployment_id = COALESCE(NULLIF(p_target_deployment_id, ''), wr.deployment_id),
                format = p_target_format,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = k.o_now
            WHERE wr.ctid = k.o_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (k.o_run_id, p_expected_rev + 1, p_expected_gen + 1, p_target_node, replace(p_invocation_id::text, '-', ''),
                    p_state::jsonb, COALESCE(p_loops, '{}')::jsonb, p_staged::jsonb, k.o_now);

            UPDATE bifrost_server.workflow_decision_failure AS f
            SET resolved_at = k.o_now, resolution = 'Migrated'
            WHERE f.run_id = k.o_run_id AND f.resolved_at IS NULL;

            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision,
                 target_node, target_deployment_id, recorded_at, detail, history_rev)
            VALUES (p_tenant, p_wf_name, p_wf_ver, p_scope, 'migrate', p_actor, p_reason, p_expected_gen, p_expected_gen + 1,
                    p_expected_rev + 1, p_target_node, NULLIF(p_target_deployment_id, ''), k.o_now,
                    jsonb_build_object('fromDigest', k.o_digest, 'toDigest', p_target_digest, 'adapterDigest', p_adapter_digest,
                                       'format', p_target_format), p_expected_rev);

            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            VALUES (p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope, p_invocation_id, k.o_now, NULL, 3)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = NULL,
                queue_kind = 3;

            RETURN QUERY SELECT 1::smallint, p_expected_gen + 1, p_expected_rev + 1, k.o_now;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.abandon_run_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_actor text,
            p_reason text,
            p_settle_kind smallint DEFAULT 0,
            p_settle_id uuid DEFAULT NULL,
            p_settle_index integer DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_generation bigint, o_revision integer, o_now timestamptz, o_parent_released boolean)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            k record;
            v_open boolean := false;
            v_slot_pool text;
            v_settle_kind smallint := COALESCE(p_settle_kind, 0);
            v_settle_id uuid := p_settle_id;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(p_actor, '') = '' OR v_settle_kind NOT IN (0, 2, 3)
               OR (v_settle_kind = 3 AND (p_settle_id IS NULL OR p_settle_index IS NULL)) THEN
                RETURN QUERY SELECT 15::smallint, NULL::bigint, NULL::integer, NULL::timestamptz, false;
                RETURN;
            END IF;

            SELECT * INTO k
            FROM bifrost_server.kernel_lock_for_operator_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev);

            IF k.o_code <> 1 THEN
                RETURN QUERY SELECT k.o_code, NULL::bigint, NULL::integer, k.o_now, false;
                RETURN;
            END IF;

            IF to_regclass('bifrost_effects.review_case') IS NOT NULL THEN
                EXECUTE 'SELECT EXISTS (
                             SELECT 1 FROM bifrost_effects.review_case AS r
                             WHERE r.tenant = $1 AND r.scope = $2 AND r.generation = $3
                               AND r.kind = 1 AND (r.observation IS NULL OR r.observation = 1))'
                INTO v_open
                USING p_tenant, k.o_gscope, p_expected_gen;
            END IF;

            IF v_open THEN
                RETURN QUERY SELECT 8::smallint, NULL::bigint, NULL::integer, k.o_now, false;
                RETURN;
            END IF;

            IF v_settle_kind = 0 THEN
                SELECT l.call_id INTO v_settle_id
                FROM bifrost_server.workflow_child_link AS l
                WHERE l.parent_tenant = p_tenant
                  AND l.child_workflow_name = p_wf_name
                  AND l.child_workflow_version = p_wf_ver
                  AND l.child_scope = p_scope
                  AND l.terminal_outcome IS NULL
                ORDER BY l.child_generation DESC
                LIMIT 1;
                IF FOUND THEN
                    v_settle_kind := 2;
                END IF;
            END IF;

            UPDATE bifrost_allocation.generation AS g
            SET generation = p_expected_gen + 1
            WHERE g.tenant = p_tenant AND g.scope = k.o_gscope;

            PERFORM bifrost_server.close_visits_v1(p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, k.o_now);

            DELETE FROM bifrost_server.workflow_queue AS q
            WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;

            IF k.o_work_id IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = k.o_work_id
                RETURNING s.pool INTO v_slot_pool;
                IF v_slot_pool IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET generation = p_expected_gen + 1,
                revision = p_expected_rev + 1,
                status = 'Cancelled',
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = k.o_now
            WHERE wr.ctid = k.o_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (k.o_run_id, p_expected_rev + 1, p_expected_gen + 1, NULL, NULL, k.o_state, k.o_loops, NULL, k.o_now);

            UPDATE bifrost_server.workflow_decision_failure AS f
            SET resolved_at = k.o_now, resolution = 'Abandoned'
            WHERE f.run_id = k.o_run_id AND f.resolved_at IS NULL;

            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision,
                 target_node, target_deployment_id, recorded_at, history_rev)
            VALUES (p_tenant, p_wf_name, p_wf_ver, p_scope, 'abandon', p_actor, p_reason, p_expected_gen, p_expected_gen + 1,
                    p_expected_rev + 1, NULL, NULL, k.o_now, p_expected_rev);

            IF v_settle_kind IN (2, 3) THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    k.o_now, ARRAY[0], ARRAY[k.o_run_id], ARRAY[0], ARRAY[p_tenant], ARRAY[p_wf_name], ARRAY[p_wf_ver], ARRAY[p_scope],
                    ARRAY[p_expected_gen + 1], ARRAY[p_expected_rev],
                    ARRAY[0], ARRAY[v_settle_kind], ARRAY[v_settle_id], ARRAY[NULL::uuid], ARRAY[NULL::uuid], ARRAY[p_settle_index],
                    ARRAY[NULL::bigint], ARRAY['Cancelled'], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text]);
            END IF;

            RETURN QUERY SELECT 1::smallint, p_expected_gen + 1, p_expected_rev + 1, k.o_now, v_settle_kind IN (2, 3);
        END
        $kernel$;
        """;

    /// <summary>The relay of terminal messages: <c>claim_emission_relays_v1</c> and <c>settle_emission_relays_v1</c>.</summary>
    /// <remarks>
    /// <para>
    /// <c>claim_emission_relays_v1(service schema, owner, lease, limit, recovery epoch)</c> locks the oldest unsent
    /// receipts with <c>SKIP LOCKED</c>, samples the clock one time, and claims those with no claim or with a claim that
    /// ended at or before the sample. It returns the receipt JSON, the attempt number and the end of the claim. The message
    /// identity is the emission id, so a second send has the same identity.
    /// </para>
    /// <para>
    /// <c>settle_emission_relays_v1(service schema, emission ids, owner, recovery epoch)</c> locks the receipts in id order,
    /// samples the clock one time, and marks a receipt as sent when the owner holds a claim that ends after the sample.
    /// Codes, with the position of the id from 1: 1 Applied, 2 Duplicate (sent already), 6 Stale (the claim ended or another
    /// owner has it), 10 NotFound. Each function is one exchange, and a host calls them only when its counter says that a
    /// message waits.
    /// </para>
    /// </remarks>
    private const string EmissionRelay = """
        CREATE FUNCTION bifrost_server.claim_emission_relays_v1(
            p_service_schema text,
            p_owner uuid,
            p_lease interval,
            p_limit integer,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_emission_id uuid,
            o_tenant text,
            o_scope text,
            o_generation bigint,
            o_revision bigint,
            o_payload text,
            o_attempt integer,
            o_claimed_until timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            RETURN QUERY
            WITH locked AS MATERIALIZED (
                SELECT e.emission_id, e.relay_claimed_until
                FROM bifrost_server.workflow_emission_receipt AS e
                WHERE e.service_schema = p_service_schema
                  AND e.relay_state = 0
                ORDER BY e.recorded_at, e.emission_id
                LIMIT p_limit
                FOR UPDATE SKIP LOCKED
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS held FROM locked) AS locks
            ),
            claimed AS (
                UPDATE bifrost_server.workflow_emission_receipt AS e
                SET relay_owner = p_owner,
                    relay_claimed_until = t.now + p_lease,
                    relay_attempts = e.relay_attempts + 1
                FROM locked AS l
                CROSS JOIN timing AS t
                WHERE e.service_schema = p_service_schema
                  AND e.emission_id = l.emission_id
                  AND e.relay_state = 0
                  AND (l.relay_claimed_until IS NULL OR l.relay_claimed_until <= t.now)
                RETURNING e.emission_id, e.tenant, e.scope, e.generation, e.revision, e.payload::text, e.relay_attempts,
                          e.relay_claimed_until, e.recorded_at
            )
            SELECT c.emission_id, c.tenant, c.scope, c.generation, c.revision, c.payload, c.relay_attempts, c.relay_claimed_until
            FROM claimed AS c
            ORDER BY c.recorded_at, c.emission_id;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.settle_emission_relays_v1(
            p_service_schema text,
            p_emission_ids uuid[],
            p_owner uuid,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_code smallint)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            WITH input AS MATERIALIZED (
                SELECT u.pos::integer AS ord, u.emission_id
                FROM unnest(p_emission_ids) WITH ORDINALITY AS u(emission_id, pos)
            ),
            locked AS MATERIALIZED (
                SELECT inp.ord, e.emission_id, e.relay_state, e.relay_owner, e.relay_claimed_until
                FROM (SELECT * FROM input ORDER BY emission_id OFFSET 0) AS inp
                CROSS JOIN LATERAL (
                    SELECT e0.emission_id, e0.relay_state, e0.relay_owner, e0.relay_claimed_until
                    FROM bifrost_server.workflow_emission_receipt AS e0
                    WHERE e0.service_schema = p_service_schema
                      AND e0.emission_id = inp.emission_id
                    FOR UPDATE
                ) AS e
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS held FROM locked) AS locks
            ),
            settled AS (
                UPDATE bifrost_server.workflow_emission_receipt AS e
                SET relay_state = 1,
                    relayed_at = t.now,
                    relay_owner = NULL,
                    relay_claimed_until = NULL
                FROM locked AS l
                CROSS JOIN timing AS t
                WHERE e.service_schema = p_service_schema
                  AND e.emission_id = l.emission_id
                  AND l.relay_state = 0
                  AND l.relay_owner = p_owner
                  AND l.relay_claimed_until > t.now
                RETURNING l.ord
            )
            SELECT array_agg(s.ord) INTO v_ords FROM settled AS s;

            RETURN QUERY
            SELECT u.pos::integer,
                   CASE WHEN u.pos::integer = ANY(COALESCE(v_ords, ARRAY[]::integer[])) THEN 1::smallint
                        WHEN EXISTS (
                            SELECT 1 FROM bifrost_server.workflow_emission_receipt AS e
                            WHERE e.service_schema = p_service_schema AND e.emission_id = u.emission_id AND e.relay_state = 1) THEN 2::smallint
                        WHEN EXISTS (
                            SELECT 1 FROM bifrost_server.workflow_emission_receipt AS e
                            WHERE e.service_schema = p_service_schema AND e.emission_id = u.emission_id) THEN 6::smallint
                        ELSE 10::smallint END
            FROM unnest(p_emission_ids) WITH ORDINALITY AS u(emission_id, pos);
        END
        $kernel$;
        """;

    /// <summary>The program registry functions.</summary>
    /// <remarks>
    /// <para>
    /// Each function locks the catalog epoch row of the tenant first, so two writers of one tenant run in turn. Each is one
    /// exchange. They check no lease.
    /// </para>
    /// <para>
    /// <c>publish_program_v1(tenant, digest, bytes, format, semantics version, publisher, unproved actions, maximum stored
    /// bytes, maximum publications, rate window)</c>. Codes: 1 Published, 2 Duplicate, 3 DigestMismatch (the bytes do not
    /// hash to the key; nothing is stored), 4 OverByteLimit, 5 OverRateLimit. It returns the epoch, the stored bytes of the
    /// tenant, the proof status and the unproved action references. The rate test samples the clock after the lock.
    /// </para>
    /// <para>
    /// <c>activate_program_v1(tenant, service schema, service key, digest, activation id, expected digest, actor, workflow
    /// names)</c> moves the pointer by compare-and-set and takes the names for the service. Codes: 1 Activated,
    /// 2 Duplicate, 3 Conflict (the pointer is not at the expected digest), 4 NotFound, 5 Retired, 6 NameOwned (with the name
    /// and its owner). <c>claim_workflow_names_v1</c> takes names for a compiled service; when another service owns one, it
    /// takes none and returns the owner of each name.
    /// </para>
    /// <para>
    /// <c>retire_program_v1</c>. Codes: 1 Retired, 2 Duplicate, 4 NotFound, 7 Active (a pointer names the program).
    /// <c>publish_adapter_v1</c>. Codes: 1 Published, 2 Duplicate, 3 DigestMismatch, 8 Conflict (other bytes for the pair).
    /// <c>read_program_catalog_v1</c> returns the epoch, the active program of a service and the named programs, with bytes
    /// only for digests that the host does not hold.
    /// </para>
    /// </remarks>
    private const string Registry = """
        CREATE FUNCTION bifrost_server.publish_program_v1(
            p_tenant text,
            p_graph_digest text,
            p_program bytea,
            p_format smallint,
            p_semantics_version integer,
            p_publisher text,
            p_unproved_actions text[],
            p_max_stored_bytes bigint,
            p_max_publications integer,
            p_rate_window interval)
        RETURNS TABLE (o_code smallint, o_epoch bigint, o_stored_bytes bigint, o_proof_status smallint, o_unproved_actions text[])
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz;
            v_epoch bigint;
            v_bytes bigint;
            v_recent integer;
            v_existing bytea;
            v_proof smallint;
            v_unproved text[];
        BEGIN
            IF p_program IS NULL OR p_graph_digest IS DISTINCT FROM encode(sha256(p_program), 'hex') THEN
                RETURN QUERY SELECT 3::smallint, NULL::bigint, NULL::bigint, NULL::smallint, NULL::text[];
                RETURN;
            END IF;

            INSERT INTO bifrost_server.catalog_epoch (tenant) VALUES (p_tenant) ON CONFLICT (tenant) DO NOTHING;
            SELECT e.epoch INTO v_epoch
            FROM bifrost_server.catalog_epoch AS e
            WHERE e.tenant = p_tenant
            FOR UPDATE;

            v_now := clock_timestamp();

            SELECT pp.program, pp.proof_status, pp.unproved_actions
            INTO v_existing, v_proof, v_unproved
            FROM bifrost_server.portable_program AS pp
            WHERE pp.tenant = p_tenant AND pp.graph_digest = p_graph_digest;
            IF FOUND THEN
                SELECT COALESCE(sum(octet_length(pp.program)), 0) INTO v_bytes
                FROM bifrost_server.portable_program AS pp WHERE pp.tenant = p_tenant;
                RETURN QUERY SELECT 2::smallint, v_epoch, v_bytes, v_proof, v_unproved;
                RETURN;
            END IF;

            SELECT COALESCE(sum(octet_length(pp.program)), 0),
                   (count(*) FILTER (WHERE pp.published_at > v_now - p_rate_window))::integer
            INTO v_bytes, v_recent
            FROM bifrost_server.portable_program AS pp
            WHERE pp.tenant = p_tenant;

            IF p_max_stored_bytes IS NOT NULL AND v_bytes + octet_length(p_program) > p_max_stored_bytes THEN
                RETURN QUERY SELECT 4::smallint, v_epoch, v_bytes, NULL::smallint, NULL::text[];
                RETURN;
            END IF;

            IF p_max_publications IS NOT NULL AND v_recent >= p_max_publications THEN
                RETURN QUERY SELECT 5::smallint, v_epoch, v_bytes, NULL::smallint, NULL::text[];
                RETURN;
            END IF;

            v_unproved := COALESCE(p_unproved_actions, ARRAY[]::text[]);
            v_proof := CASE WHEN cardinality(v_unproved) = 0 THEN 0 ELSE 1 END;
            INSERT INTO bifrost_server.portable_program
                (tenant, graph_digest, program, format, semantics_version, publisher, published_at, proof_status, unproved_actions)
            VALUES (p_tenant, p_graph_digest, p_program, p_format, p_semantics_version, p_publisher, v_now, v_proof, v_unproved);

            SELECT e.epoch INTO v_epoch FROM bifrost_server.catalog_epoch AS e WHERE e.tenant = p_tenant;
            RETURN QUERY SELECT 1::smallint, v_epoch, v_bytes + octet_length(p_program), v_proof, v_unproved;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.claim_workflow_names_v1(
            p_tenant text,
            p_service_schema text,
            p_service_key text,
            p_workflow_names text[])
        RETURNS TABLE (o_workflow_name text, o_owned boolean, o_owner_schema text, o_owner_key text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            INSERT INTO bifrost_server.catalog_epoch (tenant) VALUES (p_tenant) ON CONFLICT (tenant) DO NOTHING;
            PERFORM 1 FROM bifrost_server.catalog_epoch AS e WHERE e.tenant = p_tenant FOR UPDATE;

            IF EXISTS (
                SELECT 1
                FROM bifrost_server.portable_workflow_owner AS o
                WHERE o.tenant = p_tenant
                  AND o.workflow_name = ANY(p_workflow_names)
                  AND (o.service_schema, o.service_key) IS DISTINCT FROM (p_service_schema, p_service_key)) THEN
                RETURN QUERY
                SELECT n.name, COALESCE((o.service_schema, o.service_key) IS NOT DISTINCT FROM (p_service_schema, p_service_key), false),
                       o.service_schema, o.service_key
                FROM unnest(p_workflow_names) AS n(name)
                LEFT JOIN bifrost_server.portable_workflow_owner AS o ON o.tenant = p_tenant AND o.workflow_name = n.name
                ORDER BY n.name COLLATE "C";
                RETURN;
            END IF;

            INSERT INTO bifrost_server.portable_workflow_owner (tenant, workflow_name, service_schema, service_key)
            SELECT p_tenant, n.name, p_service_schema, p_service_key
            FROM (SELECT DISTINCT u.name FROM unnest(p_workflow_names) AS u(name)) AS n
            ORDER BY n.name COLLATE "C"
            ON CONFLICT (tenant, workflow_name) DO NOTHING;

            RETURN QUERY
            SELECT n.name, true, p_service_schema, p_service_key
            FROM unnest(p_workflow_names) AS n(name)
            ORDER BY n.name COLLATE "C";
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.activate_program_v1(
            p_tenant text,
            p_service_schema text,
            p_service_key text,
            p_graph_digest text,
            p_activation_id text,
            p_expected_digest text,
            p_actor text,
            p_workflow_names text[])
        RETURNS TABLE (o_code smallint, o_epoch bigint, o_active_digest text, o_activation_id text, o_conflict_name text, o_owner_schema text, o_owner_key text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_epoch bigint;
            v_retired boolean;
            v_current text;
            v_activation text;
            v_name text;
            v_owner_schema text;
            v_owner_key text;
        BEGIN
            INSERT INTO bifrost_server.catalog_epoch (tenant) VALUES (p_tenant) ON CONFLICT (tenant) DO NOTHING;
            SELECT e.epoch INTO v_epoch
            FROM bifrost_server.catalog_epoch AS e
            WHERE e.tenant = p_tenant
            FOR UPDATE;

            SELECT pp.retired INTO v_retired
            FROM bifrost_server.portable_program AS pp
            WHERE pp.tenant = p_tenant AND pp.graph_digest = p_graph_digest
            FOR KEY SHARE;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 4::smallint, v_epoch, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text;
                RETURN;
            ELSIF v_retired THEN
                RETURN QUERY SELECT 5::smallint, v_epoch, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text;
                RETURN;
            END IF;

            SELECT p.graph_digest, p.activation_id INTO v_current, v_activation
            FROM bifrost_server.portable_program_pointer AS p
            WHERE p.tenant = p_tenant AND p.service_schema = p_service_schema AND p.service_key = p_service_key
            FOR UPDATE;

            IF v_current = p_graph_digest AND v_activation = p_activation_id THEN
                RETURN QUERY SELECT 2::smallint, v_epoch, v_current, v_activation, NULL::text, NULL::text, NULL::text;
                RETURN;
            END IF;

            IF v_current IS DISTINCT FROM p_expected_digest THEN
                RETURN QUERY SELECT 3::smallint, v_epoch, v_current, v_activation, NULL::text, NULL::text, NULL::text;
                RETURN;
            END IF;

            SELECT o.workflow_name, o.service_schema, o.service_key
            INTO v_name, v_owner_schema, v_owner_key
            FROM bifrost_server.portable_workflow_owner AS o
            WHERE o.tenant = p_tenant
              AND o.workflow_name = ANY(COALESCE(p_workflow_names, ARRAY[]::text[]))
              AND (o.service_schema, o.service_key) IS DISTINCT FROM (p_service_schema, p_service_key)
            ORDER BY o.workflow_name
            LIMIT 1;
            IF FOUND THEN
                RETURN QUERY SELECT 6::smallint, v_epoch, v_current, v_activation, v_name, v_owner_schema, v_owner_key;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.portable_workflow_owner (tenant, workflow_name, service_schema, service_key)
            SELECT p_tenant, n.name, p_service_schema, p_service_key
            FROM (SELECT DISTINCT u.name FROM unnest(COALESCE(p_workflow_names, ARRAY[]::text[])) AS u(name)) AS n
            ORDER BY n.name COLLATE "C"
            ON CONFLICT (tenant, workflow_name) DO NOTHING;

            INSERT INTO bifrost_server.portable_program_pointer AS p
                (tenant, service_schema, service_key, graph_digest, activation_id, activated_by, activated_at)
            VALUES (p_tenant, p_service_schema, p_service_key, p_graph_digest, p_activation_id, p_actor, clock_timestamp())
            ON CONFLICT (tenant, service_schema, service_key) DO UPDATE
            SET graph_digest = EXCLUDED.graph_digest,
                activation_id = EXCLUDED.activation_id,
                activated_by = EXCLUDED.activated_by,
                activated_at = EXCLUDED.activated_at;

            SELECT e.epoch INTO v_epoch FROM bifrost_server.catalog_epoch AS e WHERE e.tenant = p_tenant;
            RETURN QUERY SELECT 1::smallint, v_epoch, p_graph_digest, p_activation_id, NULL::text, NULL::text, NULL::text;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.retire_program_v1(p_tenant text, p_graph_digest text)
        RETURNS TABLE (o_code smallint, o_epoch bigint)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_epoch bigint;
            v_retired boolean;
        BEGIN
            INSERT INTO bifrost_server.catalog_epoch (tenant) VALUES (p_tenant) ON CONFLICT (tenant) DO NOTHING;
            SELECT e.epoch INTO v_epoch
            FROM bifrost_server.catalog_epoch AS e
            WHERE e.tenant = p_tenant
            FOR UPDATE;

            SELECT pp.retired INTO v_retired
            FROM bifrost_server.portable_program AS pp
            WHERE pp.tenant = p_tenant AND pp.graph_digest = p_graph_digest
            FOR UPDATE;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 4::smallint, v_epoch;
                RETURN;
            ELSIF v_retired THEN
                RETURN QUERY SELECT 2::smallint, v_epoch;
                RETURN;
            ELSIF EXISTS (
                SELECT 1 FROM bifrost_server.portable_program_pointer AS p
                WHERE p.tenant = p_tenant AND p.graph_digest = p_graph_digest) THEN
                RETURN QUERY SELECT 7::smallint, v_epoch;
                RETURN;
            END IF;

            UPDATE bifrost_server.portable_program AS pp
            SET retired = true, retired_at = clock_timestamp()
            WHERE pp.tenant = p_tenant AND pp.graph_digest = p_graph_digest;

            SELECT e.epoch INTO v_epoch FROM bifrost_server.catalog_epoch AS e WHERE e.tenant = p_tenant;
            RETURN QUERY SELECT 1::smallint, v_epoch;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.publish_adapter_v1(
            p_tenant text,
            p_source_digest text,
            p_target_digest text,
            p_adapter bytea,
            p_adapter_digest text,
            p_publisher text)
        RETURNS TABLE (o_code smallint, o_epoch bigint)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_epoch bigint;
            v_existing text;
        BEGIN
            IF p_adapter IS NULL OR p_adapter_digest IS DISTINCT FROM encode(sha256(p_adapter), 'hex') THEN
                RETURN QUERY SELECT 3::smallint, NULL::bigint;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.catalog_epoch (tenant) VALUES (p_tenant) ON CONFLICT (tenant) DO NOTHING;
            SELECT e.epoch INTO v_epoch
            FROM bifrost_server.catalog_epoch AS e
            WHERE e.tenant = p_tenant
            FOR UPDATE;

            SELECT a.adapter_digest INTO v_existing
            FROM bifrost_server.portable_schema_adapter AS a
            WHERE a.tenant = p_tenant AND a.source_digest = p_source_digest AND a.target_digest = p_target_digest;
            IF FOUND THEN
                RETURN QUERY SELECT CASE WHEN v_existing = p_adapter_digest THEN 2::smallint ELSE 8::smallint END, v_epoch;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.portable_schema_adapter (tenant, source_digest, target_digest, adapter, adapter_digest, publisher)
            VALUES (p_tenant, p_source_digest, p_target_digest, p_adapter, p_adapter_digest, p_publisher);

            SELECT e.epoch INTO v_epoch FROM bifrost_server.catalog_epoch AS e WHERE e.tenant = p_tenant;
            RETURN QUERY SELECT 1::smallint, v_epoch;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.read_program_catalog_v1(
            p_tenant text,
            p_service_schema text,
            p_service_key text,
            p_digests text[] DEFAULT NULL,
            p_held_digests text[] DEFAULT NULL)
        RETURNS TABLE (
            o_epoch bigint,
            o_active boolean,
            o_graph_digest text,
            o_activation_id text,
            o_format smallint,
            o_semantics_version integer,
            o_retired boolean,
            o_proof_status smallint,
            o_program bytea)
        LANGUAGE plpgsql
        STABLE
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            RETURN QUERY
            SELECT COALESCE((SELECT e.epoch FROM bifrost_server.catalog_epoch AS e WHERE e.tenant = p_tenant), 0),
                   ptr.graph_digest IS NOT NULL,
                   pp.graph_digest,
                   ptr.activation_id,
                   pp.format,
                   pp.semantics_version,
                   pp.retired,
                   pp.proof_status,
                   CASE WHEN pp.graph_digest = ANY(COALESCE(p_held_digests, ARRAY[]::text[])) THEN NULL ELSE pp.program END
            FROM bifrost_server.portable_program AS pp
            LEFT JOIN bifrost_server.portable_program_pointer AS ptr
              ON ptr.tenant = pp.tenant
             AND ptr.graph_digest = pp.graph_digest
             AND ptr.service_schema = p_service_schema
             AND ptr.service_key = p_service_key
            WHERE pp.tenant = p_tenant
              AND (ptr.graph_digest IS NOT NULL OR pp.graph_digest = ANY(COALESCE(p_digests, ARRAY[]::text[])))
            ORDER BY (ptr.graph_digest IS NOT NULL) DESC, pp.graph_digest;
        END
        $kernel$;
        """;

    /// <summary>
    /// The carrier forms of the lease operations of a granted kernel step (DR-8, U-10): <c>rotate_carrier_v1</c>,
    /// <c>park_carrier_v1</c>, <c>yield_carrier_v1</c> and <c>release_carriers_v1</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A step of a kernel run in a pool that needs a carrier holds the lease of its allocator intent row, not a kernel
    /// lease. The expected claim of the first three functions is the run key, the generation and revision of the run, the
    /// carrier work and the carrier lease. Each one locks the run row first (running, at that generation and revision, with
    /// no kernel lease, and with no active work or the carrier as its active work), then the open intent row of the carrier
    /// at that generation with that lease, in the one lock order of the kernel. Then it samples <c>clock_timestamp()</c>
    /// one time. A lease whose expiry is not after the sample is stale, and the generation row of the intent scope must
    /// still hold the generation. A stale claim writes nothing and returns 6. Each new instant derives from the sample.
    /// </para>
    /// <para>
    /// <c>rotate_carrier_v1</c> gives the carrier a new lease for the next attempt of the same step and adds one to the
    /// attempt of the run. Result: the code, the new expiry and the new attempt. <c>park_carrier_v1</c> parks the carrier for
    /// a delayed retry: no lease, and the due time (the sample plus the delay) in <c>supervisor_retry_at</c> and
    /// <c>external_recheck_at</c>. It writes <c>supervisor_waiting = false</c>, because the fast path leaves that column null
    /// and the check <c>intent_check4</c> refuses a due retry on such a row (defect B-17). It also adds one to the attempt
    /// of the run, so the attempt of the retry survives a restart. Result: the code, the sample and the due time. Both write
    /// the next attempt into <c>workflow_attempt_event</c> under the run lock (at the sample, or at the due time of a park),
    /// so the derived history has one entry for each retry attempt.
    /// <c>yield_carrier_v1</c> gives the carrier back until the sample plus the given time: no lease, and that instant in
    /// <c>external_recheck_at</c>. Result: the code and the recheck instant.
    /// </para>
    /// <para>
    /// <c>release_carriers_v1(tenants, carrier works, generations, leases)</c> lets the carriers of a host lapse, as a lost
    /// host leaves them, so the next intake of the pool takes them back (U-12). The host calls it when it gives up a carried
    /// step and at drain. It locks the open intent rows in key order, samples the clock one time, and sets the expiry of each
    /// live lease that matches its claim to the sample. Result: the number of carriers that lapsed.
    /// </para>
    /// <para>
    /// <c>start_carried_v1</c> starts a kernel run whose first step needs a carrier, in one exchange. It locks the pool row
    /// first, as a start of the slot lane does, then samples the clock one time. It checks the descriptor of the carrier
    /// (15 when invalid, or when its scope is not the generation scope of the run), the pool configuration (16) and the
    /// pending ceilings of the pool, the tenant and the fairness key (17), as <c>hand_off_cross_pool_v1</c> does. A run or
    /// an intent that already exists gives 8. Each refusal writes nothing. Then it inserts the generation, the run (revision
    /// 1, <c>Running</c>, no lease and no active work), its checkpoint, the intent of the first step and its pending row,
    /// so the allocator grants the carrier after the commit. No queue row, slot or kernel lease is written. The deadline
    /// and the first-grant time derive from the sample. Result: the code and the sample.
    /// </para>
    /// </remarks>
    private const string CarrierLeases = """
        CREATE FUNCTION bifrost_server.rotate_carrier_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer,
            p_carrier_work_id uuid, p_lease_id uuid, p_next_lease_id uuid, p_duration interval,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_lease_expires_at timestamptz, o_attempt integer)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_run_id uuid;
            v_attempt integer;
            v_expires timestamptz;
            v_intent_scope text;
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            SELECT wr.run_id, wr.attempt
            INTO v_run_id, v_attempt
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope
              AND wr.generation = p_generation AND wr.revision = p_revision AND wr.status = 'Running' AND wr.lease_id IS NULL
              AND (wr.active_work_id IS NULL OR wr.active_work_id = p_carrier_work_id)
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::integer;
                RETURN;
            END IF;

            SELECT i.lease_expires_at, i.scope
            INTO v_expires, v_intent_scope
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id AND i.generation = p_generation
              AND i.outcome_kind IS NULL AND i.lease_id = p_lease_id
            FOR NO KEY UPDATE OF i;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::integer;
                RETURN;
            END IF;

            v_now := clock_timestamp();
            IF v_expires IS NULL OR v_expires <= v_now OR NOT EXISTS (
                SELECT 1 FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_intent_scope AND g.generation = p_generation) THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::integer;
                RETURN;
            END IF;

            UPDATE bifrost_allocation.intent AS i
            SET lease_id = p_next_lease_id,
                fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN p_next_lease_id ELSE i.fast_lease_id END,
                lease_expires_at = v_now + p_duration
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id;

            UPDATE bifrost_server.workflow_run AS wr
            SET attempt = v_attempt + 1,
                updated_at = v_now
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope;

            INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
            VALUES (p_tenant, p_carrier_work_id, v_attempt + 2, v_now, v_run_id, p_revision)
            ON CONFLICT (tenant, work_id, attempt) DO NOTHING;

            RETURN QUERY SELECT 1, v_now + p_duration, v_attempt + 1;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.park_carrier_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer,
            p_carrier_work_id uuid, p_lease_id uuid, p_delay interval,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_parked_at timestamptz, o_due_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_run_id uuid;
            v_attempt integer;
            v_expires timestamptz;
            v_intent_scope text;
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_delay IS NULL OR p_delay <= interval '0' THEN
                RETURN QUERY SELECT 15, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT wr.run_id, wr.attempt
            INTO v_run_id, v_attempt
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope
              AND wr.generation = p_generation AND wr.revision = p_revision AND wr.status = 'Running' AND wr.lease_id IS NULL
              AND (wr.active_work_id IS NULL OR wr.active_work_id = p_carrier_work_id)
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT i.lease_expires_at, i.scope
            INTO v_expires, v_intent_scope
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id AND i.generation = p_generation
              AND i.outcome_kind IS NULL AND i.lease_id = p_lease_id
            FOR NO KEY UPDATE OF i;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            v_now := clock_timestamp();
            IF v_expires IS NULL OR v_expires <= v_now OR NOT EXISTS (
                SELECT 1 FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_intent_scope AND g.generation = p_generation) THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            UPDATE bifrost_allocation.intent AS i
            SET lease_id = NULL,
                lease_expires_at = NULL,
                external_recheck_at = v_now + p_delay,
                supervisor_retry_at = v_now + p_delay,
                supervisor_waiting = false
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id;

            UPDATE bifrost_server.workflow_run AS wr
            SET attempt = v_attempt + 1,
                updated_at = v_now
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope;

            INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
            VALUES (p_tenant, p_carrier_work_id, v_attempt + 2, v_now + p_delay, v_run_id, p_revision)
            ON CONFLICT (tenant, work_id, attempt) DO NOTHING;

            RETURN QUERY SELECT 1, v_now, v_now + p_delay;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.yield_carrier_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer,
            p_carrier_work_id uuid, p_lease_id uuid, p_recheck_after interval,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_recheck_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_expires timestamptz;
            v_intent_scope text;
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            PERFORM 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope
              AND wr.generation = p_generation AND wr.revision = p_revision AND wr.status = 'Running' AND wr.lease_id IS NULL
              AND (wr.active_work_id IS NULL OR wr.active_work_id = p_carrier_work_id)
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT i.lease_expires_at, i.scope
            INTO v_expires, v_intent_scope
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id AND i.generation = p_generation
              AND i.outcome_kind IS NULL AND i.lease_id = p_lease_id
            FOR NO KEY UPDATE OF i;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz;
                RETURN;
            END IF;

            v_now := clock_timestamp();
            IF v_expires IS NULL OR v_expires <= v_now OR NOT EXISTS (
                SELECT 1 FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_intent_scope AND g.generation = p_generation) THEN
                RETURN QUERY SELECT 6, NULL::timestamptz;
                RETURN;
            END IF;

            UPDATE bifrost_allocation.intent AS i
            SET lease_id = NULL,
                lease_expires_at = NULL,
                external_recheck_at = v_now + GREATEST(p_recheck_after, interval '0')
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id;

            RETURN QUERY SELECT 1, v_now + GREATEST(p_recheck_after, interval '0');
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.release_carriers_v1(
            p_tenant text[], p_carrier_work_id uuid[], p_generation bigint[], p_lease_id uuid[],
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS integer
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz;
            v_rows integer;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            PERFORM 1
            FROM (
                SELECT u.tenant COLLATE "C" AS tenant, u.work_id
                FROM unnest(p_tenant, p_carrier_work_id) AS u(tenant, work_id)
                ORDER BY u.tenant COLLATE "C", u.work_id
                OFFSET 0
            ) AS inp
            CROSS JOIN LATERAL (
                SELECT 1
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = inp.tenant
                  AND i.work_id = inp.work_id
                  AND i.outcome_kind IS NULL
                FOR NO KEY UPDATE OF i
            ) AS held;

            v_now := clock_timestamp();
            UPDATE bifrost_allocation.intent AS i
            SET lease_expires_at = v_now
            FROM unnest(p_tenant, p_carrier_work_id, p_generation, p_lease_id) AS u(tenant, work_id, generation, lease_id)
            WHERE i.tenant = u.tenant
              AND i.work_id = u.work_id
              AND i.generation = u.generation
              AND i.lease_id = u.lease_id
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > v_now
              AND EXISTS (
                  SELECT 1 FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant AND g.scope = i.scope AND g.generation = u.generation);
            GET DIAGNOSTICS v_rows = ROW_COUNT;
            RETURN v_rows;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.start_carried_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_run_id uuid,
            p_deployment_id text, p_graph_digest text, p_next_node text, p_state text, p_loops text,
            p_operation_key text, p_effect_scope text, p_staged text, p_origin text, p_service_schema text,
            p_pool text, p_workflow_capacity integer, p_tenant_capacity integer, p_invocation_id uuid, p_carrier jsonb,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_started_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz;
            v_gscope text;
            v_deadline timestamptz;
            v_vt bigint;
            v_rows integer;
            v_refusal integer;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            v_gscope := CASE WHEN COALESCE(p_service_schema, '') = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;
            IF p_state IS NULL OR NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(COALESCE(p_loops, '{}'), 'jsonb')
               OR (COALESCE(p_staged, '') <> '' AND NOT pg_input_is_valid(p_staged, 'jsonb'))
               OR (COALESCE(p_origin, '') <> '' AND NOT pg_input_is_valid(p_origin, 'jsonb'))
               OR COALESCE(p_next_node, '') = '' OR COALESCE(p_pool, '') = '' OR p_invocation_id IS NULL OR p_run_id IS NULL
               OR COALESCE(p_effect_scope, '') = ''
               OR p_carrier IS NULL OR jsonb_typeof(p_carrier) <> 'object'
               OR p_carrier->>'s' IS DISTINCT FROM v_gscope
               OR COALESCE(p_carrier->>'o', '') = '' OR p_carrier->>'p' IS NULL
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'d', ''), 'bigint')
               OR NOT COALESCE(p_carrier->>'f', '') ~ '^[0-9a-f]{64}$'
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'r', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'t', ''), 'integer')
               OR (p_carrier ? 'v' AND NOT pg_input_is_valid(COALESCE(p_carrier->>'v', ''), 'bigint'))
               OR (p_carrier ? 'a' AND NOT pg_input_is_valid(COALESCE(p_carrier->>'a', ''), 'bigint'))
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'cp', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'ct', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'fp', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'fc', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rv', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rs', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'re', ''), 'boolean')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rn', ''), 'integer')
               OR (p_carrier->>'vp') IS NULL
               OR (p_carrier->>'d')::bigint <= 0
               OR (p_carrier ? 'a' AND (p_carrier->>'a')::bigint < 0)
               OR (p_carrier->>'cp')::integer <= 0 OR (p_carrier->>'ct')::integer <= 0 THEN
                RETURN QUERY SELECT 15, NULL::timestamptz;
                RETURN;
            END IF;

            PERFORM 1
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = p_pool
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            v_refusal := CASE
                WHEN NOT EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.pool AS cp
                    WHERE cp.pool = p_pool
                      AND cp.workflow_capacity = p_workflow_capacity
                      AND cp.workflow_tenant_capacity = p_tenant_capacity
                      AND COALESCE(cp.virtual_policy, '') = p_carrier->>'vp'
                      AND (cp.relaxed_version, cp.relaxed_sizing_input, cp.relaxed_explicit, cp.relaxed_stripes)
                          = ((p_carrier->>'rv')::integer, (p_carrier->>'rs')::integer, (p_carrier->>'re')::boolean, (p_carrier->>'rn')::integer)
                      AND COALESCE(cp.fairness_pending, 0) = (p_carrier->>'fp')::integer
                      AND COALESCE(cp.fairness_concurrency, 0) = (p_carrier->>'fc')::integer) THEN 16
                WHEN (SELECT count(*) FROM (
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'cp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'cp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'cp')::integer)) AS c1) >= (p_carrier->>'cp')::integer
                  OR (SELECT count(*) FROM (
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'ct')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'ct')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'ct')::integer)) AS c2) >= (p_carrier->>'ct')::integer
                  OR (p_carrier ? 'q' AND (SELECT count(*) FROM (
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'fp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'fp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'fp')::integer)) AS c3) >= (p_carrier->>'fp')::integer) THEN 17
            END;
            IF v_refusal IS NOT NULL THEN
                RETURN QUERY SELECT v_refusal, NULL::timestamptz;
                RETURN;
            END IF;

            IF EXISTS (
                SELECT 1 FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver AND wr.scope = p_scope)
               OR EXISTS (
                SELECT 1 FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.invocation_id = p_invocation_id)
               OR EXISTS (
                SELECT 1 FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.pool = p_pool AND i.scope = v_gscope AND i.operation_key = p_carrier->>'o') THEN
                RETURN QUERY SELECT 8, NULL::timestamptz;
                RETURN;
            END IF;

            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES (p_tenant, v_gscope, 1)
            ON CONFLICT (tenant, scope) DO NOTHING;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
            IF v_rows = 0 AND COALESCE(p_service_schema, '') <> '' THEN
                RETURN QUERY SELECT 8, NULL::timestamptz;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                operation_key, current_effect_scope, staged_dispatch, active_work_id,
                started_at, updated_at, lease_id, lease_expires_at,
                service_schema, run_origin, format)
            VALUES (
                p_tenant, p_wf_name, p_wf_ver, p_scope, p_run_id,
                p_deployment_id, p_graph_digest, 1, 1, 'Running', p_next_node,
                NULLIF(p_operation_key, ''), p_effect_scope, NULLIF(p_staged, '')::jsonb, NULL,
                v_now, v_now, NULL, NULL,
                COALESCE(p_service_schema, ''), NULLIF(p_origin, '')::jsonb, 0::smallint);

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (p_run_id, 1, 1, p_next_node, p_effect_scope, p_state::jsonb,
                    CASE WHEN COALESCE(p_loops, '{}') = '{}' THEN '{}'::jsonb ELSE p_loops::jsonb END,
                    NULLIF(p_staged, '')::jsonb, v_now);

            v_deadline := v_now + (p_carrier->>'d')::bigint * interval '1 microsecond';
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                 fairness_key, first_grant_after, is_continuation)
            VALUES (p_tenant, p_invocation_id, v_gscope, 1, p_pool, p_carrier->>'o',
                    decode(p_carrier->>'f', 'hex'), p_carrier->>'p', v_deadline,
                    NULLIF(p_carrier->>'q', ''),
                    CASE WHEN p_carrier ? 'a' THEN v_now + (p_carrier->>'a')::bigint * interval '1 microsecond' END,
                    COALESCE((p_carrier->>'n')::boolean, false));

            v_vt := CASE WHEN p_carrier ? 'v' THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint + (p_carrier->>'v')::bigint END;
            INSERT INTO bifrost_allocation.workflow_pending
                (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank,
                 dispatch_scope, dispatch_generation, dispatch_deadline)
            VALUES (p_tenant, p_invocation_id, p_pool, (p_carrier->>'r')::integer,
                    CASE WHEN COALESCE((p_carrier->>'c')::boolean, false) THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint ELSE v_vt END,
                    COALESCE(p_carrier->>'k', ''), (p_carrier->>'t')::integer, COALESCE(v_vt, -((p_carrier->>'r')::bigint)),
                    v_gscope, 1, v_deadline);

            RETURN QUERY SELECT 1, v_now;
        END
        $kernel$;
        """;

    /// <summary>
    /// The settlement of a keyed batch group under the carrier protocol (task 4.1 step (v-e), DR-8, U-10, U-19):
    /// <c>settle_batch_group_v1</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A batch group runs as one allocator intent, its carrier, in a supervised pool. The outcome of the group is recorded
    /// on that intent in the transaction of the caller, and this function then settles each member in the same transaction.
    /// The expected claim is the carrier: the intent of the group (tenant, invocation = group, scope, generation) with the
    /// work and the outcome kind that the caller recorded. A claim that does not match writes nothing and returns 6.
    /// </para>
    /// <para>
    /// One lock order, which every batch writer keeps: the intent of the group (<c>FOR NO KEY UPDATE</c>), then the advisory
    /// lock of the partition of the group (the lock that buffering, flush, begin, cancel and cleanup take), then the group
    /// row (<c>FOR UPDATE</c>), then the member rows in key order. Then the function samples <c>clock_timestamp()</c> one
    /// time. A member whose admission deadline is not after the sample is not retried. The instants of a retry group and
    /// the end of the receipt retention derive from the same sample. No instant comes from the caller.
    /// </para>
    /// <para>
    /// Results: 1 applied, with the members that were pending and one closed result for each (1 succeeded, 2 failed,
    /// 3 cancelled, 4 review required, 5 retry scheduled); 2 the group was already settled (nothing written); 6 stale claim
    /// (nothing written); 9 the group, its template or its membership does not match the claim (nothing written). The caller
    /// gives the member results of the handler (id, disposition, value, reason) and whether they passed the checks that do
    /// not depend on the group. The function checks them against the started members that it reads under the lock. A retry
    /// group is inserted from the payload that the caller gives, with its members, size and instants set here.
    /// </para>
    /// </remarks>
    private const string BatchSettlement = """
        CREATE FUNCTION bifrost_server.settle_batch_group_v1(
            p_service_schema text, p_tenant text, p_scope text, p_generation bigint, p_group_id uuid, p_work_id uuid,
            p_outcome_kind smallint, p_results_checked boolean, p_result_ids uuid[], p_dispositions smallint[],
            p_values text[], p_reasons text[], p_retry_group_id uuid, p_retry_payload jsonb, p_retention interval)
        RETURNS TABLE (o_code integer, o_members uuid[], o_results smallint[])
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_partition text;
            v_budget text;
            v_activation text;
            v_group jsonb;
            v_settled boolean;
            v_open boolean;
            v_check timestamptz;
            v_members uuid[];
            v_started uuid[];
            v_valid boolean;
            v_now timestamptz;
            v_retry uuid[] := ARRAY[]::uuid[];
            v_bytes integer := 0;
            v_review boolean := false;
            v_ids uuid[] := ARRAY[]::uuid[];
            v_codes smallint[] := ARRAY[]::smallint[];
            v_item record;
            v_at integer;
            v_disposition smallint;
            v_value text;
            v_reason text;
            v_state integer;
            v_cleanup timestamptz;
        BEGIN
            PERFORM 1
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.invocation_id = p_group_id AND i.scope = p_scope AND i.generation = p_generation
              AND i.work_id = p_work_id AND i.outcome_kind = p_outcome_kind
            FOR NO KEY UPDATE OF i;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::uuid[], NULL::smallint[];
                RETURN;
            END IF;

            SELECT g.partition_key INTO v_partition
            FROM bifrost_allocation.batch_group AS g
            WHERE g.service_schema = p_service_schema AND g.group_id = p_group_id;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 9, NULL::uuid[], NULL::smallint[];
                RETURN;
            END IF;

            PERFORM pg_advisory_xact_lock(hashtextextended(v_partition, 77219));

            SELECT g.payload, g.settled, g.is_open, g.check_at, g.budget, g.activation_id
            INTO v_group, v_settled, v_open, v_check, v_budget, v_activation
            FROM bifrost_allocation.batch_group AS g
            WHERE g.service_schema = p_service_schema AND g.group_id = p_group_id AND g.partition_key = v_partition
            FOR UPDATE OF g;
            IF NOT FOUND OR v_open OR v_check IS NOT NULL
               OR v_group->'Template'->'Visit'->'Intent'->>'InvocationId' IS DISTINCT FROM p_group_id::text
               OR v_group->'Template'->'Visit'->'Intent'->'Run'->>'Tenant' IS DISTINCT FROM p_tenant
               OR v_group->'Template'->'Visit'->'Intent'->'Run'->>'Scope' IS DISTINCT FROM p_scope
               OR (v_group->'Template'->'Visit'->'Intent'->'Run'->>'Generation')::bigint IS DISTINCT FROM p_generation THEN
                RETURN QUERY SELECT 9, NULL::uuid[], NULL::smallint[];
                RETURN;
            END IF;

            IF v_settled THEN
                RETURN QUERY SELECT 2, NULL::uuid[], NULL::smallint[];
                RETURN;
            END IF;

            v_members := ARRAY(
                SELECT e.member::uuid
                FROM jsonb_array_elements_text(v_group->'Members') WITH ORDINALITY AS e(member, ord)
                ORDER BY e.ord);

            PERFORM 1
            FROM bifrost_allocation.batch_item AS b
            WHERE b.service_schema = p_service_schema AND b.item_id = ANY(v_members)
            ORDER BY b.item_id
            FOR UPDATE OF b;

            IF (SELECT count(DISTINCT m) FROM unnest(v_members) AS m) <> cardinality(v_members)
               OR (SELECT count(*)
                   FROM bifrost_allocation.batch_item AS b
                   WHERE b.service_schema = p_service_schema AND b.item_id = ANY(v_members)
                     AND b.group_id = p_group_id AND b.partition_key = v_partition AND b.tenant = p_tenant
                     AND b.payload->>'Actor' IS NOT DISTINCT FROM v_group->'Template'->'Origin'->>'Actor') <> cardinality(v_members) THEN
                RETURN QUERY SELECT 9, NULL::uuid[], NULL::smallint[];
                RETURN;
            END IF;

            v_now := clock_timestamp();

            v_started := CASE WHEN jsonb_typeof(v_group->'Started') = 'array'
                THEN ARRAY(SELECT s::uuid FROM jsonb_array_elements_text(v_group->'Started') AS s) END;
            v_valid := p_results_checked AND v_started IS NOT NULL AND p_result_ids IS NOT NULL
                AND cardinality(p_result_ids) = (SELECT count(DISTINCT s) FROM unnest(v_started) AS s)
                AND cardinality(p_result_ids) = (SELECT count(DISTINCT r) FROM unnest(p_result_ids) AS r)
                AND p_result_ids <@ v_started;

            FOR v_item IN
                SELECT b.item_id, b.payload
                FROM unnest(v_members) WITH ORDINALITY AS u(id, ord)
                JOIN bifrost_allocation.batch_item AS b ON b.service_schema = p_service_schema AND b.item_id = u.id
                WHERE b.pending
                ORDER BY u.ord
            LOOP
                v_disposition := NULL;
                v_value := NULL;
                v_reason := NULL;
                IF v_valid THEN
                    v_at := array_position(p_result_ids, v_item.item_id);
                    IF v_at IS NOT NULL THEN
                        v_disposition := p_dispositions[v_at];
                        v_value := p_values[v_at];
                        v_reason := p_reasons[v_at];
                    END IF;
                END IF;

                IF v_disposition = 2
                   AND (v_item.payload->>'Attempts')::integer < (v_group->'Policy'->>'MaxAttempts')::integer
                   AND NOT COALESCE((v_item.payload->>'CancelRequested')::boolean, false)
                   AND (v_item.payload->'Receipt'->>'AdmissionDeadline')::timestamptz > v_now THEN
                    v_retry := v_retry || v_item.item_id;
                    v_bytes := v_bytes + octet_length(decode(v_item.payload->>'Payload', 'base64'));
                    UPDATE bifrost_allocation.batch_item AS b
                    SET group_id = p_retry_group_id,
                        state = 8,
                        payload = v_item.payload || jsonb_build_object('Group', p_retry_group_id, 'State', 8, 'Reason', v_reason)
                    WHERE b.service_schema = p_service_schema AND b.item_id = v_item.item_id;
                    v_codes := v_codes || 5::smallint;
                ELSE
                    v_state := CASE
                        WHEN v_disposition = 0 THEN 2
                        WHEN v_disposition = 1 THEN 3
                        WHEN v_disposition = 2 THEN
                            CASE WHEN COALESCE((v_item.payload->>'CancelRequested')::boolean, false) THEN 4 ELSE 3 END
                        WHEN v_disposition IS NULL AND v_started IS NULL AND p_outcome_kind = 3 THEN 4
                        ELSE 6
                    END;
                    v_review := v_review OR v_state = 6;
                    v_reason := COALESCE(v_reason, CASE
                        WHEN v_state = 6 THEN 'Missing or uncertain batch result.'
                        WHEN v_disposition = 2 THEN 'Member no longer eligible for retry.'
                    END);
                    UPDATE bifrost_allocation.batch_item AS b
                    SET pending = false,
                        state = v_state,
                        payload = v_item.payload || jsonb_build_object(
                            'Pending', false, 'State', v_state, 'Reason', v_reason,
                            'Value', CASE WHEN v_state = 2 THEN to_jsonb(v_value) ELSE 'null'::jsonb END)
                    WHERE b.service_schema = p_service_schema AND b.item_id = v_item.item_id;
                    v_codes := v_codes || (CASE v_state WHEN 2 THEN 1 WHEN 3 THEN 2 WHEN 4 THEN 3 ELSE 4 END)::smallint;
                END IF;

                v_ids := v_ids || v_item.item_id;
            END LOOP;

            IF cardinality(v_retry) > 0 THEN
                INSERT INTO bifrost_allocation.batch_group (
                    service_schema, group_id, budget, partition_key, is_open, settled, has_review, activation_id,
                    check_at, cleanup_at, payload)
                VALUES (p_service_schema, p_retry_group_id, v_budget, v_partition, false, false, false, v_activation,
                        v_now, NULL,
                        p_retry_payload || jsonb_build_object(
                            'Id', p_retry_group_id, 'Members', to_jsonb(v_retry), 'Bytes', v_bytes,
                            'Due', to_jsonb(v_now), 'CheckAt', to_jsonb(v_now), 'Open', false, 'Settled', false,
                            'Parent', p_group_id));
            END IF;

            v_cleanup := CASE
                WHEN NOT v_review AND cardinality(v_retry) = 0 AND p_retention IS NOT NULL
                     AND v_now + p_retention < timestamptz '9999-12-31 23:59:59.999999+00' THEN v_now + p_retention
            END;

            UPDATE bifrost_allocation.batch_group AS g
            SET settled = true,
                has_review = v_review,
                cleanup_at = v_cleanup,
                payload = v_group || jsonb_build_object('Settled', true, 'HasReview', v_review, 'CleanupAt', to_jsonb(v_cleanup))
            WHERE g.service_schema = p_service_schema AND g.group_id = p_group_id;

            RETURN QUERY SELECT 1, v_ids, v_codes;
        END
        $kernel$;
        """;

    /// <summary>
    /// Scope ownership and archived generations. A run that starts with a wide dispatch needs room for three
    /// updates on its original page even while a recovery sweep holds a snapshot of the first version. Reserve
    /// three quarters of the page so a terminal update need not maintain every run index.
    /// </summary>
    private const string Generations = """
        ALTER TABLE bifrost_server.workflow_run SET (fillfactor = 24);

        ALTER TABLE bifrost_server.workflow_run
            DROP CONSTRAINT workflow_run_pkey,
            ADD PRIMARY KEY (tenant, scope, workflow_name, workflow_version),
            ADD COLUMN partition_owner text COLLATE "C" GENERATED ALWAYS AS (
                CASE WHEN status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
                     AND NOT starts_with(scope, 'bifrost-child:') AND strpos(scope, chr(31) || 'fork:') = 0
                     THEN run_origin->>'partition' END
            ) STORED;

        CREATE TABLE bifrost_server.workflow_retired_run (
            LIKE bifrost_server.workflow_run,
            replaced_by bigint NOT NULL,
            retirement_key bigint NOT NULL DEFAULT nextval('bifrost_server.workflow_history_key'),
            PRIMARY KEY (run_id),
            UNIQUE (tenant, workflow_name, workflow_version, scope, generation)
        );
        CREATE INDEX workflow_retired_delivery_idx ON bifrost_server.workflow_retired_run
            (service_schema, tenant, workflow_name, workflow_version, (run_origin->>'d'))
            WHERE run_origin->>'d' IS NOT NULL;
        CREATE UNIQUE INDEX workflow_run_partition_idx
            ON bifrost_server.workflow_run (service_schema, tenant, partition_owner)
            WHERE partition_owner IS NOT NULL;

        CREATE VIEW bifrost_server.workflow_run_generations AS
            SELECT *, NULL::bigint AS replaced_by, NULL::bigint AS retirement_key FROM bifrost_server.workflow_run
            UNION ALL
            SELECT * FROM bifrost_server.workflow_retired_run;

        CREATE FUNCTION bifrost_server.open_generation_v1(
            p_tenant text, p_scope text, p_generation bigint, p_schema text)
        RETURNS timestamptz
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        DECLARE
            v_prior bigint;
            v_run record;
            v_now timestamptz;
            v_work uuid[];
            v_pools text[];
        BEGIN
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES (p_tenant, p_scope, p_generation)
            ON CONFLICT (tenant, scope) DO NOTHING;
            IF FOUND THEN
                RETURN clock_timestamp();
            END IF;

            SELECT generation INTO STRICT v_prior FROM bifrost_allocation.generation
            WHERE tenant = p_tenant AND scope = p_scope FOR UPDATE;
            IF v_prior > p_generation THEN
                RETURN NULL;
            END IF;

            PERFORM 1 FROM bifrost_server.workflow_run
            WHERE tenant = p_tenant AND scope = p_scope
            ORDER BY workflow_name, workflow_version FOR UPDATE;
            IF EXISTS (SELECT FROM bifrost_server.workflow_run WHERE tenant = p_tenant AND scope = p_scope
                       AND (service_schema IS DISTINCT FROM p_schema OR generation > v_prior)) THEN
                RETURN NULL;
            END IF;

            IF v_prior = p_generation THEN
                IF NOT EXISTS (SELECT FROM bifrost_server.workflow_run
                               WHERE tenant = p_tenant AND scope = p_scope AND generation = p_generation
                                 AND service_schema = p_schema) THEN
                    RETURN NULL;
                END IF;
                RETURN clock_timestamp();
            END IF;

            FOR v_run IN SELECT * FROM bifrost_server.workflow_run
                WHERE tenant = p_tenant AND scope = p_scope ORDER BY workflow_name, workflow_version
            LOOP
                PERFORM 1 FROM bifrost_server.workflow_signal_cursor WHERE tenant = p_tenant AND scope = p_scope
                    AND workflow_name = v_run.workflow_name AND workflow_version = v_run.workflow_version
                    AND generation = v_run.generation AND status = 'Pending' FOR UPDATE;
                PERFORM 1 FROM bifrost_server.workflow_approval WHERE tenant = p_tenant AND scope = p_scope
                    AND workflow_name = v_run.workflow_name AND workflow_version = v_run.workflow_version
                    AND generation = v_run.generation AND status = 'Pending' FOR UPDATE;
                PERFORM 1 FROM bifrost_server.workflow_timer WHERE tenant = p_tenant AND scope = p_scope
                    AND workflow_name = v_run.workflow_name AND workflow_version = v_run.workflow_version
                    AND generation = v_run.generation AND status = 'Pending' FOR UPDATE;
            END LOOP;
            PERFORM 1 FROM bifrost_server.workflow_run AS r JOIN bifrost_server.workflow_queue AS q
                USING (tenant, scope, workflow_name, workflow_version)
                WHERE r.tenant = p_tenant AND r.scope = p_scope
                ORDER BY r.workflow_name, r.workflow_version FOR UPDATE OF q;
            SELECT array_agg(s.work_id), array_agg(s.pool) INTO v_work, v_pools FROM (
                SELECT slot.work_id, slot.pool FROM bifrost_server.workflow_run AS r
                JOIN bifrost_server.workflow_slot AS slot ON slot.tenant = r.tenant AND slot.work_id = r.active_work_id
                WHERE r.tenant = p_tenant AND r.scope = p_scope ORDER BY slot.work_id FOR UPDATE OF slot
            ) AS s;
            PERFORM 1 FROM bifrost_allocation.intent
                WHERE tenant = p_tenant AND scope = p_scope AND generation < p_generation
                ORDER BY invocation_id FOR UPDATE;
            PERFORM 1 FROM bifrost_allocation.workflow_pending AS wp
                JOIN bifrost_allocation.intent AS i USING (tenant, invocation_id)
                WHERE i.tenant = p_tenant AND i.scope = p_scope AND i.generation < p_generation
                ORDER BY i.invocation_id FOR UPDATE OF wp;
            PERFORM 1 FROM bifrost_allocation.pool WHERE pool = ANY(v_pools) ORDER BY pool FOR UPDATE;
            PERFORM 1 FROM bifrost_allocation.pool_tenant_active WHERE pool = ANY(v_pools) AND tenant = p_tenant
                ORDER BY pool FOR UPDATE;

            v_now := clock_timestamp();
            UPDATE bifrost_allocation.generation SET generation = p_generation
                WHERE tenant = p_tenant AND scope = p_scope;

            FOR v_run IN SELECT * FROM bifrost_server.workflow_run
                WHERE tenant = p_tenant AND scope = p_scope ORDER BY workflow_name, workflow_version
            LOOP
                PERFORM bifrost_server.close_visits_v1(p_tenant, v_run.workflow_name, v_run.workflow_version,
                                                       p_scope, v_run.generation, v_now);
            END LOOP;
            DELETE FROM bifrost_server.workflow_queue AS q USING bifrost_server.workflow_run AS r
                WHERE r.tenant = p_tenant AND r.scope = p_scope AND q.tenant = r.tenant AND q.scope = r.scope
                    AND q.workflow_name = r.workflow_name AND q.workflow_version = r.workflow_version;
            IF v_work IS NOT NULL THEN
                PERFORM bifrost_server.release_slot_v2(array_fill(p_tenant, ARRAY[cardinality(v_work)]),
                    v_work, array_fill(NULL::uuid, ARRAY[cardinality(v_work)]), true);
            END IF;

            WITH retired AS (
                UPDATE bifrost_allocation.intent
                SET outcome_kind = 5, revision = revision + 1, lease_id = NULL, lease_expires_at = NULL
                WHERE tenant = p_tenant AND scope = p_scope AND generation < p_generation
                  AND work_id IS NOT NULL AND outcome_kind IS NULL
                RETURNING tenant, work_id, revision
            )
            INSERT INTO bifrost_allocation.outcome (tenant, work_id, revision, outcome_kind, reason, recorded_at)
            SELECT tenant, work_id, revision, 5, 'generation superseded', v_now FROM retired;

            DELETE FROM bifrost_allocation.workflow_pending AS wp USING bifrost_allocation.intent AS i
            WHERE wp.tenant = i.tenant AND wp.invocation_id = i.invocation_id
              AND i.tenant = p_tenant AND i.scope = p_scope AND i.generation < p_generation;

            UPDATE bifrost_server.workflow_run
            SET status = 'Superseded', current_node = NULL, current_effect_scope = NULL, staged_dispatch = NULL,
                active_work_id = NULL, lease_id = NULL, lease_expires_at = NULL, attempt = 0, updated_at = v_now
            WHERE tenant = p_tenant AND scope = p_scope AND status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired');
            WITH prior AS (
                DELETE FROM bifrost_server.workflow_run WHERE tenant = p_tenant AND scope = p_scope RETURNING *
            )
            INSERT INTO bifrost_server.workflow_retired_run SELECT prior.*, p_generation FROM prior;
            RETURN v_now;
        END
        $kernel$;
        """;

    private const string CarrierRecovery = """
        CREATE UNIQUE INDEX operator_carrier_decision_idx ON bifrost_server.workflow_operator_event
            (tenant, workflow_name, workflow_version, scope, prior_generation, (detail->>'recoveryDecision'))
            WHERE detail ? 'recoveryDecision';

        CREATE FUNCTION bifrost_server.change_carrier_recovery_v1(
            p_schema text, p_tenant text, p_workflow text, p_version integer, p_scope text, p_generation bigint,
            p_invocation uuid, p_work uuid, p_decision uuid, p_expected bigint, p_actor text, p_reason text, p_action text)
        RETURNS timestamptz LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $change$
        DECLARE
            r bifrost_server.workflow_run%ROWTYPE;
            prior bifrost_server.workflow_operator_event%ROWTYPE;
            expiry timestamptz;
            recheck timestamptz;
            sampled_at timestamptz;
            releasing boolean := p_action = 'RecoveryReleased';
        BEGIN
            SELECT * INTO r FROM bifrost_server.workflow_run
            WHERE tenant = p_tenant AND workflow_name = p_workflow AND workflow_version = p_version AND scope = p_scope
            FOR NO KEY UPDATE;
            IF NOT FOUND OR r.service_schema <> p_schema OR r.generation <> p_generation OR r.status <> 'Running'
                OR r.current_effect_scope IS DISTINCT FROM replace(p_invocation::text, '-', '') OR r.lease_id IS NOT NULL
                OR p_action NOT IN ('RecoveryPaused', 'DispatchDeadLettered', 'RecoveryReleased') THEN
                RETURN NULL;
            END IF;
            SELECT * INTO prior FROM bifrost_server.workflow_operator_event
            WHERE tenant = p_tenant AND workflow_name = p_workflow AND workflow_version = p_version AND scope = p_scope
                AND prior_generation = p_generation AND detail ? 'recoveryDecision'
                AND detail->>'recoveryDecision' = p_decision::text;
            IF FOUND THEN
                RETURN CASE WHEN prior.actor = p_actor AND prior.reason = p_reason AND prior.action = p_action
                    AND prior.revision = p_expected + 1 AND prior.detail->>'work' = p_work::text
                    AND prior.detail->>'invocation' = p_invocation::text THEN prior.recorded_at END;
            END IF;
            IF r.revision <> p_expected THEN RETURN NULL; END IF;
            SELECT i.lease_expires_at, i.external_recheck_at INTO expiry, recheck
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.scope = p_scope AND i.generation = p_generation
                AND i.invocation_id = p_invocation AND i.work_id = p_work AND i.outcome_kind IS NULL
            FOR NO KEY UPDATE;
            IF NOT FOUND THEN RETURN NULL; END IF;
            sampled_at := clock_timestamp();
            IF expiry > sampled_at OR (releasing AND recheck IS DISTINCT FROM 'infinity'::timestamptz)
                OR (NOT releasing AND recheck > sampled_at) THEN
                RETURN NULL;
            END IF;
            UPDATE bifrost_allocation.intent SET external_recheck_at =
                CASE WHEN releasing THEN NULL ELSE 'infinity'::timestamptz END
            WHERE tenant = p_tenant AND work_id = p_work;
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT run_id, revision + 1, generation, node_key, effect_scope, state_envelope, loop_iterations,
                   staged_dispatch || '{"control":true}'::jsonb, sampled_at
            FROM bifrost_server.workflow_checkpoint WHERE run_id = r.run_id AND revision = r.revision;
            IF NOT FOUND THEN RAISE EXCEPTION 'Missing carrier checkpoint'; END IF;
            UPDATE bifrost_server.workflow_run SET revision = r.revision + 1, updated_at = sampled_at WHERE run_id = r.run_id;
            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation,
                 revision, target_node, recorded_at, detail, history_rev)
            VALUES (r.tenant, r.workflow_name, r.workflow_version, r.scope, p_action, p_actor, p_reason, r.generation, r.generation,
                r.revision + 1, r.current_node, sampled_at,
                jsonb_build_object('recoveryDecision', p_decision, 'work', p_work, 'invocation', p_invocation), r.revision + 1);
            RETURN sampled_at;
        END
        $change$;
        """;

    private const string ReplaceWake = """
        CREATE FUNCTION bifrost_server.replace_wake_v1(
            p_schema text, p_tenant text, p_workflow text, p_version integer, p_scope text,
            p_generation bigint, p_graph text, p_activation text, p_kind text, p_cursor uuid, p_token uuid)
        RETURNS boolean LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $replace$
        DECLARE
            r bifrost_server.workflow_run%ROWTYPE;
            sampled_at timestamptz;
        BEGIN
            SELECT * INTO r FROM bifrost_server.workflow_run
            WHERE tenant = p_tenant AND workflow_name = p_workflow AND workflow_version = p_version AND scope = p_scope
            FOR UPDATE;
            IF NOT FOUND OR r.status <> 'Waiting' OR r.service_schema <> p_schema OR r.generation <> p_generation
                OR r.graph_digest <> p_graph OR (p_activation IS NOT NULL AND r.deployment_id <> p_activation) THEN
                RETURN false;
            END IF;

            IF p_kind IN ('sleep', 'early-sleep') THEN
                PERFORM 1 FROM bifrost_server.workflow_timer
                WHERE timer_id = p_cursor AND wake_token = p_token AND status = 'Pending'
                    AND tenant = p_tenant AND workflow_name = p_workflow AND workflow_version = p_version AND scope = p_scope
                    AND generation = r.generation AND revision = r.revision
                FOR UPDATE;
                IF NOT FOUND THEN RETURN false; END IF;
            ELSIF p_kind = 'approval' THEN
                PERFORM 1 FROM bifrost_server.workflow_approval
                WHERE approval_id = p_cursor AND wake_token = p_token AND status = 'Pending'
                    AND tenant = p_tenant AND workflow_name = p_workflow AND workflow_version = p_version AND scope = p_scope
                    AND generation = r.generation AND revision = r.revision
                FOR UPDATE;
                IF NOT FOUND THEN RETURN false; END IF;
            ELSIF p_kind = 'signal' THEN
                PERFORM 1 FROM bifrost_server.workflow_signal_cursor
                WHERE cursor_id = p_cursor AND wake_token = p_token AND status = 'Pending'
                    AND tenant = p_tenant AND workflow_name = p_workflow AND workflow_version = p_version AND scope = p_scope
                    AND generation = r.generation AND revision = r.revision
                FOR UPDATE;
                IF NOT FOUND THEN RETURN false; END IF;
            ELSE
                RETURN false;
            END IF;
            sampled_at := clock_timestamp();
            IF p_kind IN ('sleep', 'early-sleep') THEN
                UPDATE bifrost_server.workflow_timer SET wake_token = gen_random_uuid()
                WHERE timer_id = p_cursor AND (p_kind = 'sleep' OR due_at > sampled_at);
                IF NOT FOUND THEN RETURN false; END IF;
            ELSIF p_kind = 'approval' THEN
                UPDATE bifrost_server.workflow_approval SET wake_token = gen_random_uuid() WHERE approval_id = p_cursor;
            ELSE
                UPDATE bifrost_server.workflow_signal_cursor SET wake_token = gen_random_uuid() WHERE cursor_id = p_cursor;
            END IF;
            PERFORM bifrost_server.sync_wait_queue_v1(
                r.run_id, r.tenant, r.workflow_name, r.workflow_version, r.scope, r.generation, r.revision, sampled_at);
            RETURN true;
        END
        $replace$;
        """;

    private const string OperationsIndex = """
        CREATE FUNCTION bifrost_server.project_operations_run_v1(
            service text, t text, identity_id uuid, name text, source_scope text, stamp timestamptz,
            run_status text, changed timestamptz, actor text, producer boolean, historical boolean)
        RETURNS void LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $projection$
        DECLARE
            state text := CASE run_status WHEN 'Succeeded' THEN 'Success' WHEN 'Completed' THEN 'Success'
                WHEN 'Failed' THEN 'Failure' WHEN 'Waiting' THEN 'Running' WHEN 'Paused' THEN 'Running' ELSE run_status END;
            previous record;
            xid xid8 := pg_current_xact_id();
            finished timestamptz := CASE WHEN NOT historical AND state <> 'Running' THEN changed END;
        BEGIN
              SELECT * INTO previous FROM bifrost_allocation.operations_run
                WHERE service_schema=service AND tenant=t AND run_id=identity_id AND retired IS NULL;
              IF FOUND THEN
                IF previous.status=state THEN RETURN; END IF;
                IF previous.born=xid THEN
                  UPDATE bifrost_allocation.operations_run SET status=state,completed_at=finished
                    WHERE service_schema=service AND tenant=t AND run_id=identity_id AND born=xid;
                  RETURN;
                END IF;
                UPDATE bifrost_allocation.operations_run SET retired=xid,retired_at=changed
                  WHERE service_schema=service AND tenant=t AND run_id=identity_id AND retired IS NULL;
              ELSIF actor LIKE 'schedule:%' AND source_scope LIKE 'schedule-%' AND producer THEN
                previous.origin := 'Schedule';
                previous.source := substring(actor from 10);
              END IF;
              INSERT INTO bifrost_allocation.operations_run
                    (service_schema,tenant,run_id,definition,started_at,completed_at,status,origin,source,tags,born)
                VALUES(service,t,identity_id,name,stamp,finished,state,coalesce(previous.origin,'Unknown'),previous.source,
                    coalesce(previous.tags,ARRAY['sys:definition='||name]),xid);
            END
        $projection$;

        CREATE FUNCTION bifrost_server.capture_operations_run_v1() RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $capture$
        BEGIN
            IF to_regclass('bifrost_allocation.operations_index') IS NULL THEN RETURN NULL; END IF;
            IF EXISTS (SELECT FROM bifrost_allocation.operations_index WHERE service_schema = NEW.service_schema) THEN
                PERFORM bifrost_server.project_operations_run_v1(
                    NEW.service_schema, NEW.tenant, NEW.run_id, NEW.workflow_name, NEW.scope,
                    NEW.started_at, NEW.status, NEW.updated_at, NEW.run_origin->>'a', NEW.run_origin ? 'd', false);
            END IF;
            RETURN NULL;
        END
        $capture$;
        CREATE TRIGGER operations_run_open AFTER INSERT ON bifrost_server.workflow_run
            FOR EACH ROW WHEN (NEW.service_schema <> '') EXECUTE FUNCTION bifrost_server.capture_operations_run_v1();
        CREATE TRIGGER operations_run_changed AFTER UPDATE OF status ON bifrost_server.workflow_run
            FOR EACH ROW WHEN (NEW.service_schema <> '' AND NEW.status IS DISTINCT FROM OLD.status)
            EXECUTE FUNCTION bifrost_server.capture_operations_run_v1();
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(Tables);
        migrationBuilder.Sql(CatalogEpoch);
        migrationBuilder.Sql(RecoveryEpoch);
        migrationBuilder.Sql(SideRecords);
        migrationBuilder.Sql(WaitHelpers);
        migrationBuilder.Sql(CarrierSuccessors);
        migrationBuilder.Sql(EnterWait);
        migrationBuilder.Sql(StartChildren);
        migrationBuilder.Sql(CommitTransition);
        migrationBuilder.Sql(AdvanceWaiting);
        migrationBuilder.Sql(ApplyWaitInputs);
        migrationBuilder.Sql(ReadSnapshots);
        migrationBuilder.Sql(Lanes);
        migrationBuilder.Sql(RenewAndCrossPool);
        migrationBuilder.Sql(MigrateAndAbandon);
        migrationBuilder.Sql(CarrierLeases);
        migrationBuilder.Sql(BatchSettlement);
        migrationBuilder.Sql(EmissionRelay);
        migrationBuilder.Sql(Registry);
        migrationBuilder.Sql(Generations);
        migrationBuilder.Sql(OperationsIndex);
        migrationBuilder.Sql(ReplaceWake);
        migrationBuilder.Sql(CarrierRecovery);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
