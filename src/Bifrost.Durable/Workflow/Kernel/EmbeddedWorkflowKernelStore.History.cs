using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal static partial class EmbeddedWorkflowKernelStore
{
    /// <summary>
    /// Reads the run header of a kernel run: its identity, its revision, its status, its position and its staged terminal
    /// facts. The query names no column that holds workflow state (the state, loop and visited columns are literals).
    /// </summary>
    internal const string KernelRunHeaderByRunIdSql = """
        SELECT wr.run_id, wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope, wr.deployment_id, wr.graph_digest,
               wr.generation, wr.revision, wr.status, wr.current_node,
               '{}', '{}', '{}', '[]',
               wr.operation_key, wr.current_effect_scope, wr.staged_dispatch::text, wr.active_work_id,
               wr.started_at, wr.updated_at, wr.service_schema, wr.run_origin::text, wr.stop_decision_id,
               wr.derived_history
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.tenant = $2
          AND wr.scope = $3
          AND wr.run_id = $4
        """;

    /// <summary>
    /// Derives the history of a kernel run from the rows that the kernel already commits: the checkpoints, the approval,
    /// signal, timer, child and barrier rows, the arm outcomes, the operator events, the buffered signals, the attempt rows
    /// and the emission receipts. The query writes nothing and names no column that holds workflow state.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Each event has an order key (revision, phase, history key, slot). Phase 1 is a checkpoint and what commits after it
    /// in the same transaction (the terminal message). Phase 2 is an event that a transaction writes while the run is at
    /// that revision: a decision, a consumed or timed-out signal, a fired sleep, a buffered signal, a settled child or arm,
    /// a selected child, a join, an operator event, a retry attempt. The writer takes its history key from
    /// <c>workflow_history_key</c> while it holds the lock of the run, and the lock lasts until the commit. A transaction
    /// that commits later therefore has a larger revision, or the same revision and a larger key, so its events sort after
    /// every event that a reader saw. The sequence is the dense row number of that order, and an event that commits later
    /// never moves a sequence that a reader saw. A row with a null key has no event yet: a superseded visit, or a child or
    /// arm that settled while another session held its parent (the next wake of the parent gives it a key). A key of -1
    /// marks a row from before migration 8, which keeps the order that it had.
    /// </para>
    /// <para>
    /// <c>ChildDrainRequested</c> and <c>SleepExpired</c> have no kernel source: the kernel has no drain state (decision (a)
    /// of DR-8) and no run deadline that a sleep can pass, so no kernel row records them.
    /// </para>
    /// </remarks>
    internal const string KernelHistorySql = """
        WITH r AS (
            SELECT wr.run_id, wr.service_schema, wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope,
                   wr.generation, wr.started_at, NULLIF(wr.run_origin, '')::jsonb->>'d' AS delivery, wr.derived_history
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.run_id = $1),
        -- Operators can advance a generation in place. Keep those checkpoints, but
        -- exclude events for an earlier run that happened to use this same scope.
        generations AS (
            SELECT generation FROM r
            UNION
            SELECT generation FROM bifrost_server.workflow_checkpoint WHERE run_id = $1),
        legacy AS (
            SELECT wh.sequence AS seq,
                   wh.kind,
                   wh.node_key AS node,
                   wh.occurred_at AS at,
                   wh.occurrence_id AS occ,
                   wh.attempt,
                   wh.detail
            FROM r
            JOIN bifrost_server.workflow_history AS wh ON wh.run_id = r.run_id
            WHERE NOT r.derived_history),
        events AS (
            SELECT 0 AS rev, 0 AS phase, 0::bigint AS k, 0 AS slot, r.started_at AS at, 0::bigint AS tie, 'WorkflowStarted' AS kind,
                   r.workflow_name AS node,
                   CASE WHEN r.delivery ~ '^[0-9a-fA-F]{8}-?([0-9a-fA-F]{4}-?){3}[0-9a-fA-F]{12}$' THEN r.delivery::uuid ELSE r.run_id END AS occ,
                   NULL::integer AS attempt, NULL::text AS detail
            FROM r
            WHERE r.derived_history

            UNION ALL
            SELECT wc.revision, 1, 0::bigint, 0, wc.recorded_at, 0::bigint,
                   CASE WHEN wc.node_key IS NULL THEN 'Terminal'
                        WHEN ap.approval_id IS NOT NULL THEN 'ApprovalOpened'
                        WHEN sc.cursor_id IS NOT NULL THEN 'SignalWaiting'
                        WHEN cw.wait_id IS NOT NULL THEN 'ChildWaitOpened'
                        WHEN cl.call_id IS NOT NULL THEN 'ChildStarted'
                        WHEN jb.barrier_id IS NOT NULL THEN 'ForkStarted'
                        WHEN tm.timer_id IS NOT NULL THEN 'SleepScheduled'
                        ELSE 'StepDispatched' END,
                   COALESCE(wc.node_key, r.workflow_name),
                   COALESCE(ap.approval_id, sc.cursor_id, cw.wait_id, cl.call_id, jb.barrier_id, tm.timer_id,
                            CASE WHEN wc.effect_scope ~ '^[0-9a-f]{32}$' THEN wc.effect_scope::uuid END,
                            '00000000-0000-0000-0000-000000000000'::uuid),
                   CASE WHEN wc.node_key IS NOT NULL
                         AND ap.approval_id IS NULL AND sc.cursor_id IS NULL AND cw.wait_id IS NULL
                         AND cl.call_id IS NULL AND jb.barrier_id IS NULL AND tm.timer_id IS NULL THEN 1 END,
                   CASE WHEN wc.node_key IS NULL THEN NULLIF(wc.staged_dispatch, '')::jsonb->>'ts'
                        WHEN ap.approval_id IS NULL AND sc.cursor_id IS NULL AND cw.wait_id IS NULL
                         AND cl.call_id IS NULL AND jb.barrier_id IS NULL AND tm.timer_id IS NULL THEN wc.effect_scope
                        WHEN sc.cursor_id IS NOT NULL THEN sc.signal_name END
            FROM r
            JOIN bifrost_server.workflow_checkpoint AS wc ON wc.run_id = r.run_id AND wc.revision >= 1
            LEFT JOIN LATERAL (
                SELECT a.approval_id FROM bifrost_server.workflow_approval AS a
                WHERE a.tenant = r.tenant AND a.workflow_name = r.workflow_name AND a.workflow_version = r.workflow_version
                  AND a.scope = r.scope AND a.generation = wc.generation AND a.revision = wc.revision
                LIMIT 1) AS ap ON true
            LEFT JOIN LATERAL (
                SELECT s.cursor_id, s.signal_name FROM bifrost_server.workflow_signal_cursor AS s
                WHERE s.tenant = r.tenant AND s.workflow_name = r.workflow_name AND s.workflow_version = r.workflow_version
                  AND s.scope = r.scope AND s.generation = wc.generation AND s.revision = wc.revision
                LIMIT 1) AS sc ON true
            LEFT JOIN LATERAL (
                SELECT w.wait_id FROM bifrost_server.workflow_child_wait AS w
                WHERE w.parent_run_id = r.run_id AND w.parent_revision = wc.revision
                LIMIT 1) AS cw ON true
            LEFT JOIN LATERAL (
                SELECT l.call_id FROM bifrost_server.workflow_child_link AS l
                WHERE l.parent_run_id = r.run_id AND l.parent_revision = wc.revision
                ORDER BY l.call_id
                LIMIT 1) AS cl ON true
            LEFT JOIN LATERAL (
                SELECT b.barrier_id FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.parent_run_id = r.run_id AND b.parent_revision = wc.revision
                LIMIT 1) AS jb ON true
            LEFT JOIN LATERAL (
                SELECT t.timer_id FROM bifrost_server.workflow_timer AS t
                WHERE t.tenant = r.tenant AND t.workflow_name = r.workflow_name AND t.workflow_version = r.workflow_version
                  AND t.scope = r.scope AND t.generation = wc.generation AND t.revision = wc.revision
                LIMIT 1) AS tm ON true

            UNION ALL
            SELECT COALESCE(e.history_rev, e.revision), CASE WHEN e.history_key = -1 THEN 0 ELSE 2 END, e.history_key, 0,
                   e.recorded_at, e.event_id,
                   CASE e.action WHEN 'Cancel' THEN 'CancellationRequested'
                                 WHEN 'Rollback' THEN 'OperatorRollbackStarted'
                                 ELSE 'Operator' || e.action END,
                   COALESCE(e.target_node, r.workflow_name),
                   ('00000000-0000-0000-0000-' || lpad(to_hex(e.event_id), 12, '0'))::uuid, NULL::integer, e.reason
            FROM r JOIN bifrost_server.workflow_operator_event AS e
              ON e.tenant = r.tenant AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version AND e.scope = r.scope
             AND e.prior_generation IN (SELECT generation FROM generations)
            WHERE e.action <> 'Supersede'

            UNION ALL
            SELECT COALESCE(e.history_rev, e.revision), CASE WHEN e.history_key = -1 THEN 0 ELSE 2 END, e.history_key, 1,
                   e.recorded_at, e.event_id, 'WorkflowSuperseded', r.workflow_name,
                   ('00000000-0000-0000-0001-' || lpad(to_hex(e.event_id), 12, '0'))::uuid, NULL::integer, e.new_generation::text
            FROM r JOIN bifrost_server.workflow_operator_event AS e
              ON e.tenant = r.tenant AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version AND e.scope = r.scope
             AND e.prior_generation IN (SELECT generation FROM generations)
            WHERE e.action IN ('migrate', 'Supersede') AND e.new_generation > e.prior_generation

            UNION ALL
            SELECT a.revision, 2, a.history_key, 0, a.decided_at, 0::bigint, 'ApprovalDecided', a.node_key, a.approval_id,
                   NULL::integer, a.status
            FROM r JOIN bifrost_server.workflow_approval AS a
              ON a.tenant = r.tenant AND a.workflow_name = r.workflow_name AND a.workflow_version = r.workflow_version AND a.scope = r.scope
             AND a.generation IN (SELECT generation FROM generations)
            WHERE a.decided_at IS NOT NULL AND a.history_key IS NOT NULL AND a.status <> 'Superseded'

            UNION ALL
            SELECT s.revision, 2, s.history_key, 0, s.resolved_at, 0::bigint,
                   CASE WHEN s.status = 'Signaled' THEN 'SignalConsumed' ELSE 'SignalTimedOut' END,
                   s.node_key, s.cursor_id, NULL::integer, s.signal_name
            FROM r JOIN bifrost_server.workflow_signal_cursor AS s
              ON s.tenant = r.tenant AND s.workflow_name = r.workflow_name AND s.workflow_version = r.workflow_version AND s.scope = r.scope
             AND s.generation IN (SELECT generation FROM generations)
            WHERE s.resolved_at IS NOT NULL AND s.history_key IS NOT NULL AND s.status IN ('Signaled', 'TimedOut')

            UNION ALL
            SELECT g.history_rev, 2, g.history_key, 0, g.recorded_at, g.signal_sequence, 'SignalBuffered',
                   COALESCE(bc.node_key, r.workflow_name),
                   CASE WHEN g.deduplication_id ~ '^[0-9a-fA-F]{8}-?([0-9a-fA-F]{4}-?){3}[0-9a-fA-F]{12}$'
                        THEN g.deduplication_id::uuid ELSE md5(g.deduplication_id)::uuid END,
                   NULL::integer, g.signal_name
            FROM r JOIN bifrost_server.workflow_signal AS g
              ON g.tenant = r.tenant AND g.workflow_name = r.workflow_name AND g.workflow_version = r.workflow_version AND g.scope = r.scope
             AND (g.awakeable_generation IS NULL OR g.awakeable_generation IN (SELECT generation FROM generations))
            LEFT JOIN bifrost_server.workflow_checkpoint AS bc ON bc.run_id = r.run_id AND bc.revision = g.history_rev
            WHERE g.history_key IS NOT NULL

            UNION ALL
            SELECT t.revision, 2, t.history_key, 0, t.resolved_at, 0::bigint, 'SleepCompleted', t.node_key, t.timer_id,
                   NULL::integer, NULL
            FROM r JOIN bifrost_server.workflow_timer AS t
              ON t.tenant = r.tenant AND t.workflow_name = r.workflow_name AND t.workflow_version = r.workflow_version AND t.scope = r.scope
             AND t.generation IN (SELECT generation FROM generations)
            WHERE t.resolved_at IS NOT NULL AND t.history_key IS NOT NULL AND t.status = 'Fired'

            UNION ALL
            SELECT COALESCE(l.settle_rev, l.parent_revision), 2, l.settle_key, 0, l.completed_at, l.terminal_sequence,
                   'ChildSettled', l.parent_node, l.call_id, NULL::integer, l.terminal_outcome
            FROM r JOIN bifrost_server.workflow_child_link AS l ON l.parent_run_id = r.run_id
            WHERE l.completed_at IS NOT NULL AND l.settle_key IS NOT NULL

            UNION ALL
            SELECT l.select_rev, 2, l.select_key, 1, l.completed_at, l.terminal_sequence,
                   'ChildSelected', l.parent_node, l.call_id, NULL::integer, l.terminal_outcome
            FROM r JOIN bifrost_server.workflow_child_link AS l ON l.parent_run_id = r.run_id
            WHERE l.select_key IS NOT NULL AND l.item_key IS NOT NULL

            UNION ALL
            SELECT COALESCE(o.history_rev, b.parent_revision), 2, o.history_key, 0, o.settled_at, o.arm_index::bigint,
                   'ArmSettled', b.fork_node, o.run_id, NULL::integer, o.outcome
            FROM r JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = r.run_id
            JOIN bifrost_server.workflow_arm_outcome AS o ON o.barrier_id = b.barrier_id
            WHERE o.history_key IS NOT NULL

            UNION ALL
            SELECT COALESCE(b.history_rev, b.parent_revision), CASE WHEN b.history_key = -1 THEN 3 ELSE 2 END, b.history_key, 0,
                   b.joined_at, 0::bigint, 'JoinCompleted', b.join_node, b.barrier_id, NULL::integer, NULL
            FROM r JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = r.run_id
            WHERE b.joined AND b.joined_at IS NOT NULL AND b.history_key IS NOT NULL

            UNION ALL
            SELECT x.revision, 2, x.history_key, 0, x.recorded_at, x.attempt::bigint, 'StepDispatched',
                   COALESCE(xc.node_key, r.workflow_name), md5(x.work_id::text || ':' || x.attempt::text)::uuid, x.attempt,
                   xc.effect_scope
            FROM r JOIN bifrost_server.workflow_attempt_event AS x ON x.run_id = r.run_id
            LEFT JOIN bifrost_server.workflow_checkpoint AS xc ON xc.run_id = r.run_id AND xc.revision = x.revision
            WHERE x.attempt >= 2 AND x.history_key > 0

            UNION ALL
            SELECT wc.revision, 2, t.revision, 1, t.recorded_at, 0::bigint,
                   CASE t.phase WHEN 0 THEN 'WorkerReserved' WHEN 1 THEN 'WorkerWaiting' ELSE 'WorkerClosed' END,
                   wc.node_key, l.launch_id, t.launch_number, CASE WHEN t.retired THEN 'Retired' END
            FROM r
            JOIN bifrost_server.workflow_checkpoint AS wc ON wc.run_id = r.run_id
            JOIN bifrost_allocation.supervisor_launch AS l
              ON l.service_schema = r.service_schema AND l.tenant = r.tenant AND l.scope = r.scope
             AND l.generation = wc.generation AND l.invocation_id::text = NULLIF(wc.staged_dispatch, '')::jsonb->>'i'
            JOIN bifrost_allocation.dependency_transition AS t
              ON t.service_schema = l.service_schema AND t.work_id = l.work_id AND t.launch_number = l.launch_number
            WHERE wc.node_key IS NOT NULL AND l.payload->>'KernelRun' = 'true'

            UNION ALL
            SELECT e.revision::integer, 1, 0::bigint, 1, e.recorded_at, 0::bigint, 'TerminalEmitted', e.end_node, e.emission_id,
                   NULL::integer, e.message_schema
            FROM r JOIN bifrost_server.workflow_emission_receipt AS e
              ON e.service_schema = r.service_schema AND e.tenant = r.tenant AND e.scope = r.scope
             AND e.generation IN (SELECT generation FROM generations) AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version),
        legacy_meta AS (
            SELECT EXISTS (SELECT 1 FROM legacy) AS has_rows,
                   COALESCE((SELECT max(lg.seq) FROM legacy AS lg), 0) AS max_seq,
                   COALESCE((
                       SELECT max(ev.rev)
                       FROM events AS ev
                       WHERE ev.k < 0
                          OR EXISTS (SELECT 1 FROM legacy AS lg WHERE lg.occ = ev.occ OR ev.at <= lg.at)
                   ), 0) AS cutoff_rev),
        numbered AS (
            SELECT lg.seq, 0 AS rev, lg.kind, lg.node, lg.at, lg.occ, lg.attempt, lg.detail
            FROM legacy AS lg

            UNION ALL
            SELECT lm.max_seq + row_number() OVER (ORDER BY ev.rev, ev.phase, ev.k, ev.slot, ev.at, ev.tie, ev.occ) AS seq,
                   ev.rev, ev.kind, ev.node, ev.at, ev.occ, ev.attempt, ev.detail
            FROM events AS ev
            CROSS JOIN legacy_meta AS lm
            WHERE NOT lm.has_rows
               OR (ev.rev > 0
                   AND ((ev.phase = 1 AND ev.rev > lm.cutoff_rev) OR (ev.phase = 2 AND ev.k > 0))
                   AND NOT EXISTS (SELECT 1 FROM legacy AS lg WHERE lg.occ = ev.occ AND lg.kind = ev.kind)))
        SELECT seq, rev, kind, node, at, occ, attempt, detail
        FROM numbered
        WHERE seq > $2
        ORDER BY seq
        LIMIT $3
        """;

    /// <summary>Reads the run header of a kernel run without its state, or null when the scope does not contain the run.</summary>
    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunHeaderByRunIdAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        string scope,
        Guid runId,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(connection, transaction, cancellationToken))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(KernelRunHeaderByRunIdSql, connection, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(tenant)
            .Text(scope)
            .Uuid(runId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken);
        return row with { DerivedHistory = PgRowReader.Over(reader).Boolean(24) };
    }

    /// <summary>Reads one page of the derived history of a kernel run, or null when the scope does not contain the run.</summary>
    internal static async Task<WorkflowHistoryPage?> ReadDerivedKernelHistoryAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string serviceSchema,
        string tenant,
        string scope,
        Guid runId,
        long after,
        int limit,
        CancellationToken cancellationToken)
    {
        var header = await TryReadKernelRunHeaderByRunIdAsync(connection, transaction, serviceSchema, tenant, scope, runId, cancellationToken);
        if (header is null)
        {
            return null;
        }

        var identity = new WorkflowRunIdentity(
            header.Tenant,
            header.Scope,
            header.Generation,
            new VersionedKey(header.WorkflowName, header.WorkflowVersion),
            header.GraphDigest)
        {
            ActivationId = header.ActivationId,
        };
        var entries = await ReadDerivedKernelEntriesAsync(connection, transaction, header, null, after, limit + 1, cancellationToken);
        return new(identity, header.CurrentNode, entries.Take(limit).ToArray(), entries.Count > limit);
    }

    /// <summary>
    /// Reads derived history entries with a sequence above <paramref name="afterExclusive"/>. A terminal entry gets its
    /// kind from the stored terminal status, or from <paramref name="classified"/> and the run status for the last one.
    /// </summary>
    internal static async Task<IReadOnlyList<WorkflowHistoryEntry>> ReadDerivedKernelEntriesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        StoredKernelRunRow header,
        WorkflowRunStatus? classified,
        long afterExclusive,
        int take,
        CancellationToken cancellationToken)
    {
        var entries = new List<WorkflowHistoryEntry>();
        await using var cmd = new NpgsqlCommand(KernelHistorySql, connection, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(header.RunId)
            .BigInt(afterExclusive)
            .Int(take);
        await using var rows = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(rows);
            string kind = row.String(2);
            int rowRevision = row.Int32(1);
            string? detail = row.StringOrNull(7);
            if (kind == "Terminal")
            {
                kind = ResolveDerivedTerminalKind(header, classified, rowRevision, detail);
                detail = null;
            }

            entries.Add(new WorkflowHistoryEntry(
                Sequence: row.Int64(0),
                Kind: kind,
                Node: row.String(3),
                OccurredAt: row.DateTimeOffset(4),
                OccurrenceId: row.Guid(5),
                Attempt: row.Int32OrNull(6),
                Detail: detail));
        }

        return entries;
    }

    private static string ResolveDerivedTerminalKind(
        StoredKernelRunRow header,
        WorkflowRunStatus? classified,
        int rowRevision,
        string? detail)
    {
        if (!string.IsNullOrEmpty(detail))
        {
            return WorkflowHistoryReader.KernelTerminalUpdateKind(null, detail);
        }

        return rowRevision < header.Revision
            ? "WorkflowSucceeded"
            : WorkflowHistoryReader.KernelTerminalUpdateKind(classified, header.Status);
    }

    private const string SupersededKernelHistorySql = """
        WITH r(run_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, started_at) AS (
            VALUES ($1::uuid, $2::text, $3::text, $4::text, $5::integer, $6::text, $7::bigint, $8::timestamptz)
        ),
        delivery_ref AS (
            SELECT d.delivery_id::text AS delivery
            FROM r
            JOIN bifrost_server.workflow_delivery_receipt AS d
              ON d.service_schema = r.service_schema
             AND d.tenant = r.tenant
             AND d.scope = r.scope
             AND d.generation = r.generation
             AND d.workflow_name = r.workflow_name
             AND d.workflow_version = r.workflow_version
            ORDER BY d.delivery_id
            LIMIT 1
        ),
        events AS (
            SELECT 0 AS rev, 0 AS phase, 0::bigint AS k, 0 AS slot, r.started_at AS at, 0::bigint AS tie, 'WorkflowStarted' AS kind,
                   r.workflow_name AS node,
                   COALESCE((SELECT dr.delivery::uuid FROM delivery_ref AS dr), r.run_id) AS occ,
                   NULL::integer AS attempt, NULL::text AS detail
            FROM r

            UNION ALL
            SELECT wc.revision, 1, 0::bigint, 0, wc.recorded_at, 0::bigint,
                   CASE WHEN wc.node_key IS NULL THEN 'Terminal'
                        WHEN ap.approval_id IS NOT NULL THEN 'ApprovalOpened'
                        WHEN sc.cursor_id IS NOT NULL THEN 'SignalWaiting'
                        WHEN cw.wait_id IS NOT NULL THEN 'ChildWaitOpened'
                        WHEN cl.call_id IS NOT NULL THEN 'ChildStarted'
                        WHEN jb.barrier_id IS NOT NULL THEN 'ForkStarted'
                        WHEN tm.timer_id IS NOT NULL THEN 'SleepScheduled'
                        ELSE 'StepDispatched' END,
                   COALESCE(wc.node_key, r.workflow_name),
                   COALESCE(ap.approval_id, sc.cursor_id, cw.wait_id, cl.call_id, jb.barrier_id, tm.timer_id,
                            CASE WHEN wc.effect_scope ~ '^[0-9a-f]{32}$' THEN wc.effect_scope::uuid END,
                            '00000000-0000-0000-0000-000000000000'::uuid),
                   CASE WHEN wc.node_key IS NOT NULL
                         AND ap.approval_id IS NULL AND sc.cursor_id IS NULL AND cw.wait_id IS NULL
                         AND cl.call_id IS NULL AND jb.barrier_id IS NULL AND tm.timer_id IS NULL THEN 1 END,
                   CASE WHEN wc.node_key IS NULL THEN NULLIF(wc.staged_dispatch, '')::jsonb->>'ts'
                        WHEN ap.approval_id IS NULL AND sc.cursor_id IS NULL AND cw.wait_id IS NULL
                         AND cl.call_id IS NULL AND jb.barrier_id IS NULL AND tm.timer_id IS NULL THEN wc.effect_scope
                        WHEN sc.cursor_id IS NOT NULL THEN sc.signal_name END
            FROM r
            JOIN bifrost_server.workflow_checkpoint AS wc
              ON wc.run_id = r.run_id AND wc.generation = r.generation AND wc.revision >= 1
            LEFT JOIN LATERAL (
                SELECT a.approval_id FROM bifrost_server.workflow_approval AS a
                WHERE a.tenant = r.tenant AND a.workflow_name = r.workflow_name AND a.workflow_version = r.workflow_version
                  AND a.scope = r.scope AND a.generation = wc.generation AND a.revision = wc.revision
                LIMIT 1) AS ap ON true
            LEFT JOIN LATERAL (
                SELECT s.cursor_id, s.signal_name FROM bifrost_server.workflow_signal_cursor AS s
                WHERE s.tenant = r.tenant AND s.workflow_name = r.workflow_name AND s.workflow_version = r.workflow_version
                  AND s.scope = r.scope AND s.generation = wc.generation AND s.revision = wc.revision
                LIMIT 1) AS sc ON true
            LEFT JOIN LATERAL (
                SELECT w.wait_id FROM bifrost_server.workflow_child_wait AS w
                WHERE w.parent_run_id = r.run_id AND w.parent_revision = wc.revision
                LIMIT 1) AS cw ON true
            LEFT JOIN LATERAL (
                SELECT l.call_id FROM bifrost_server.workflow_child_link AS l
                WHERE l.parent_run_id = r.run_id AND l.parent_revision = wc.revision
                ORDER BY l.call_id
                LIMIT 1) AS cl ON true
            LEFT JOIN LATERAL (
                SELECT b.barrier_id FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.parent_run_id = r.run_id AND b.parent_revision = wc.revision
                LIMIT 1) AS jb ON true
            LEFT JOIN LATERAL (
                SELECT t.timer_id FROM bifrost_server.workflow_timer AS t
                WHERE t.tenant = r.tenant AND t.workflow_name = r.workflow_name AND t.workflow_version = r.workflow_version
                  AND t.scope = r.scope AND t.generation = wc.generation AND t.revision = wc.revision
                LIMIT 1) AS tm ON true

            UNION ALL
            SELECT COALESCE(e.history_rev, e.revision), CASE WHEN e.history_key = -1 THEN 0 ELSE 2 END, e.history_key, 0,
                   e.recorded_at, e.event_id,
                   CASE e.action WHEN 'Cancel' THEN 'CancellationRequested'
                                 WHEN 'Rollback' THEN 'OperatorRollbackStarted'
                                 ELSE 'Operator' || e.action END,
                   COALESCE(e.target_node, r.workflow_name),
                   ('00000000-0000-0000-0000-' || lpad(to_hex(e.event_id), 12, '0'))::uuid, NULL::integer, e.reason
            FROM r
            JOIN bifrost_server.workflow_operator_event AS e
              ON e.tenant = r.tenant AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version
             AND e.scope = r.scope AND e.prior_generation = r.generation
            WHERE e.action <> 'Supersede'

            UNION ALL
            SELECT COALESCE(e.history_rev, e.revision), CASE WHEN e.history_key = -1 THEN 0 ELSE 2 END, e.history_key, 1,
                   e.recorded_at, e.event_id, 'WorkflowSuperseded', r.workflow_name,
                   ('00000000-0000-0000-0001-' || lpad(to_hex(e.event_id), 12, '0'))::uuid, NULL::integer, e.new_generation::text
            FROM r
            JOIN bifrost_server.workflow_operator_event AS e
              ON e.tenant = r.tenant AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version
             AND e.scope = r.scope AND e.prior_generation = r.generation
            WHERE e.action IN ('migrate', 'Supersede') AND e.new_generation > e.prior_generation

            UNION ALL
            SELECT a.revision, 2, a.history_key, 0, a.decided_at, 0::bigint, 'ApprovalDecided', a.node_key, a.approval_id,
                   NULL::integer, a.status
            FROM r JOIN bifrost_server.workflow_approval AS a
              ON a.tenant = r.tenant AND a.workflow_name = r.workflow_name AND a.workflow_version = r.workflow_version
             AND a.scope = r.scope AND a.generation = r.generation
            WHERE a.decided_at IS NOT NULL AND a.history_key IS NOT NULL AND a.status <> 'Superseded'

            UNION ALL
            SELECT s.revision, 2, s.history_key, 0, s.resolved_at, 0::bigint,
                   CASE WHEN s.status = 'Signaled' THEN 'SignalConsumed' ELSE 'SignalTimedOut' END,
                   s.node_key, s.cursor_id, NULL::integer, s.signal_name
            FROM r JOIN bifrost_server.workflow_signal_cursor AS s
              ON s.tenant = r.tenant AND s.workflow_name = r.workflow_name AND s.workflow_version = r.workflow_version
             AND s.scope = r.scope AND s.generation = r.generation
            WHERE s.resolved_at IS NOT NULL AND s.history_key IS NOT NULL AND s.status IN ('Signaled', 'TimedOut')

            UNION ALL
            SELECT g.history_rev, 2, g.history_key, 0, g.recorded_at, g.signal_sequence, 'SignalBuffered',
                   COALESCE(bc.node_key, r.workflow_name),
                   CASE WHEN g.deduplication_id ~ '^[0-9a-fA-F]{8}-?([0-9a-fA-F]{4}-?){3}[0-9a-fA-F]{12}$'
                        THEN g.deduplication_id::uuid ELSE md5(g.deduplication_id)::uuid END,
                   NULL::integer, g.signal_name
            FROM r JOIN bifrost_server.workflow_signal AS g
              ON g.tenant = r.tenant AND g.workflow_name = r.workflow_name AND g.workflow_version = r.workflow_version
             AND g.scope = r.scope AND (g.awakeable_generation IS NULL OR g.awakeable_generation = r.generation)
            LEFT JOIN bifrost_server.workflow_checkpoint AS bc
              ON bc.run_id = r.run_id AND bc.generation = r.generation AND bc.revision = g.history_rev
            WHERE g.history_key IS NOT NULL

            UNION ALL
            SELECT t.revision, 2, t.history_key, 0, t.resolved_at, 0::bigint, 'SleepCompleted', t.node_key, t.timer_id,
                   NULL::integer, NULL
            FROM r JOIN bifrost_server.workflow_timer AS t
              ON t.tenant = r.tenant AND t.workflow_name = r.workflow_name AND t.workflow_version = r.workflow_version
             AND t.scope = r.scope AND t.generation = r.generation
            WHERE t.resolved_at IS NOT NULL AND t.history_key IS NOT NULL AND t.status = 'Fired'

            UNION ALL
            SELECT COALESCE(l.settle_rev, l.parent_revision), 2, l.settle_key, 0, l.completed_at, l.terminal_sequence,
                   'ChildSettled', l.parent_node, l.call_id, NULL::integer, l.terminal_outcome
            FROM r JOIN bifrost_server.workflow_child_link AS l ON l.parent_run_id = r.run_id
            WHERE l.completed_at IS NOT NULL AND l.settle_key IS NOT NULL

            UNION ALL
            SELECT l.select_rev, 2, l.select_key, 1, l.completed_at, l.terminal_sequence,
                   'ChildSelected', l.parent_node, l.call_id, NULL::integer, l.terminal_outcome
            FROM r JOIN bifrost_server.workflow_child_link AS l ON l.parent_run_id = r.run_id
            WHERE l.select_key IS NOT NULL AND l.item_key IS NOT NULL

            UNION ALL
            SELECT COALESCE(o.history_rev, b.parent_revision), 2, o.history_key, 0, o.settled_at, o.arm_index::bigint,
                   'ArmSettled', b.fork_node, o.run_id, NULL::integer, o.outcome
            FROM r JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = r.run_id
            JOIN bifrost_server.workflow_arm_outcome AS o ON o.barrier_id = b.barrier_id
            WHERE o.history_key IS NOT NULL

            UNION ALL
            SELECT COALESCE(b.history_rev, b.parent_revision), CASE WHEN b.history_key = -1 THEN 3 ELSE 2 END, b.history_key, 0,
                   b.joined_at, 0::bigint, 'JoinCompleted', b.join_node, b.barrier_id, NULL::integer, NULL
            FROM r JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = r.run_id
            WHERE b.joined AND b.joined_at IS NOT NULL AND b.history_key IS NOT NULL

            UNION ALL
            SELECT x.revision, 2, x.history_key, 0, x.recorded_at, x.attempt::bigint, 'StepDispatched',
                   COALESCE(xc.node_key, r.workflow_name), md5(x.work_id::text || ':' || x.attempt::text)::uuid, x.attempt,
                   xc.effect_scope
            FROM r JOIN bifrost_server.workflow_attempt_event AS x ON x.run_id = r.run_id
            LEFT JOIN bifrost_server.workflow_checkpoint AS xc
              ON xc.run_id = r.run_id AND xc.generation = r.generation AND xc.revision = x.revision
            WHERE x.attempt >= 2 AND x.history_key > 0

            UNION ALL
            SELECT wc.revision, 2, t.revision, 1, t.recorded_at, 0::bigint,
                   CASE t.phase WHEN 0 THEN 'WorkerReserved' WHEN 1 THEN 'WorkerWaiting' ELSE 'WorkerClosed' END,
                   wc.node_key, l.launch_id, t.launch_number, CASE WHEN t.retired THEN 'Retired' END
            FROM r
            JOIN bifrost_server.workflow_checkpoint AS wc ON wc.run_id = r.run_id AND wc.generation = r.generation
            JOIN bifrost_allocation.supervisor_launch AS l
              ON l.service_schema = r.service_schema AND l.tenant = r.tenant AND l.scope = r.scope
             AND l.generation = r.generation AND l.invocation_id::text = NULLIF(wc.staged_dispatch, '')::jsonb->>'i'
            JOIN bifrost_allocation.dependency_transition AS t
              ON t.service_schema = l.service_schema AND t.work_id = l.work_id AND t.launch_number = l.launch_number
            WHERE wc.node_key IS NOT NULL AND l.payload->>'KernelRun' = 'true'

            UNION ALL
            SELECT e.revision::integer, 1, 0::bigint, 1, e.recorded_at, 0::bigint, 'TerminalEmitted', e.end_node, e.emission_id,
                   NULL::integer, e.message_schema
            FROM r JOIN bifrost_server.workflow_emission_receipt AS e
              ON e.service_schema = r.service_schema AND e.tenant = r.tenant AND e.scope = r.scope
             AND e.generation = r.generation AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version
        ),
        numbered AS (
            SELECT row_number() OVER (ORDER BY ev.rev, ev.phase, ev.k, ev.slot, ev.at, ev.tie, ev.occ) AS seq,
                   ev.rev, ev.kind, ev.node, ev.at, ev.occ, ev.attempt, ev.detail
            FROM events AS ev
        )
        SELECT seq, rev, kind, node, at, occ, attempt, detail
        FROM numbered
        WHERE seq > $9
        ORDER BY seq
        LIMIT $10
        """;

    internal static async Task<IReadOnlyList<WorkflowHistoryEntry>> ReadSupersededKernelEntriesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        WorkflowRunIdentity run,
        Guid runId,
        DateTimeOffset startedAt,
        long afterExclusive,
        int take,
        CancellationToken cancellationToken)
    {
        var entries = new List<WorkflowHistoryEntry>();
        await using var cmd = new NpgsqlCommand(SupersededKernelHistorySql, connection, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(runId)
            .Text(serviceSchema)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .BigInt(run.Generation)
            .TimestampTz(startedAt)
            .BigInt(afterExclusive)
            .Int(take);
        await using var rows = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(rows);
            string kind = row.String(2);
            string? detail = row.StringOrNull(7);
            if (kind == "Terminal")
            {
                kind = "WorkflowSuperseded";
                detail = null;
            }

            entries.Add(new WorkflowHistoryEntry(
                Sequence: row.Int64(0),
                Kind: kind,
                Node: row.String(3),
                OccurredAt: row.DateTimeOffset(4),
                OccurrenceId: row.Guid(5),
                Attempt: row.Int32OrNull(6),
                Detail: detail));
        }

        return entries;
    }
}
