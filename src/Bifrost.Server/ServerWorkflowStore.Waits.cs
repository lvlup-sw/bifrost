// =============================================================================
// <copyright file="ServerWorkflowStore.Waits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Classified server workflow persistence owner for wait registration, rebinding, signal reads, and approval reads.
/// </summary>
internal sealed partial class ServerWorkflowStore
{
    /// <summary>
    /// Calls <c>register_wait_v1</c> inside the transaction of a start or operator verb for a run holding no lease.
    /// </summary>
    internal static async ValueTask<DateTimeOffset?> RegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string defaultPool,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long generation,
        int revision,
        WorkflowKernel.WaitTarget wait,
        string nodeKey,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(WorkflowKernel.RegisterWaitCallSql, transaction.Connection, transaction);
        AddWaitScalar(cmd, NpgsqlDbType.Text, string.Empty);
        AddWaitScalar(cmd, NpgsqlDbType.Text, tenant);
        AddWaitScalar(cmd, NpgsqlDbType.Text, workflowName);
        AddWaitScalar(cmd, NpgsqlDbType.Integer, workflowVersion);
        AddWaitScalar(cmd, NpgsqlDbType.Text, scope);
        AddWaitScalar(cmd, NpgsqlDbType.Bigint, generation);
        AddWaitScalar(cmd, NpgsqlDbType.Integer, revision);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, null);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, null);
        AddWaitScalar(cmd, NpgsqlDbType.Smallint, wait.Kind);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, wait.Visit.Value);
        AddWaitScalar(cmd, NpgsqlDbType.Text, nodeKey);
        AddWaitScalar(cmd, NpgsqlDbType.Text, stateJson);
        AddWaitScalar(cmd, NpgsqlDbType.Text, loopsJson);
        AddWaitScalar(cmd, NpgsqlDbType.Text, string.Empty);
        AddWaitScalar(cmd, NpgsqlDbType.Text, defaultPool);
        AddWaitScalar(cmd, NpgsqlDbType.Interval, wait.Deadline?.Delay);
        AddWaitScalar(cmd, NpgsqlDbType.TimestampTz, wait.Deadline?.Instant?.ToUniversalTime());
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, wait.WakeToken?.Value);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.SignalName);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.PayloadSchema);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.RequiredGrant);
        AddWaitScalar(cmd, NpgsqlDbType.Text, wait.Prompt);
        AddWaitScalar(cmd, NpgsqlDbType.Boolean, true);
        AddWaitScalar(cmd, NpgsqlDbType.Boolean, true);
        new WorkflowKernel.KernelSideArrays().AddTo(cmd);
        AddWaitScalar(cmd, NpgsqlDbType.Text, null);
        AddWaitScalar(cmd, NpgsqlDbType.Bigint, null);
        AddWaitScalar(cmd, NpgsqlDbType.Uuid, null);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.GetInt16(0) != (short)WorkflowKernel.WaitInputCode.Applied)
        {
            throw new WorkflowOperatorConflictException(
                $"The wait of workflow run '{workflowName}@{workflowVersion}/{scope}' at node '{nodeKey}' was not registered, because the run moved.");
        }

        return await reader.IsDBNullAsync(3, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
    }

    /// <summary>
    /// Rebinds an existing open wait visit to a new generation and revision, or closes prior visits and registers a fresh wait.
    /// </summary>
    internal static async ValueTask<DateTimeOffset?> RebindOrRegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string defaultPool,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid runId,
        long priorGeneration,
        long newGeneration,
        int newRevision,
        string nodeKey,
        bool keepOpenVisit,
        WorkflowKernel.WaitTarget freshWait,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken)
    {
        if (keepOpenVisit)
        {
            long rebound;
            DateTimeOffset? due;
            await using (var rebind = new NpgsqlCommand(
                """
                WITH approvals AS (
                    UPDATE bifrost_server.workflow_approval SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING timeout_at AS due
                ), signals AS (
                    UPDATE bifrost_server.workflow_signal_cursor SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING timeout_at AS due
                ), timers AS (
                    UPDATE bifrost_server.workflow_timer SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING due_at AS due
                ), visits AS (
                    SELECT due FROM approvals UNION ALL SELECT due FROM signals UNION ALL SELECT due FROM timers
                )
                SELECT count(*), min(due) FROM visits
                """,
                transaction.Connection,
                transaction))
            {
                rebind.Parameters.AddWithValue(tenant);
                rebind.Parameters.AddWithValue(workflowName);
                rebind.Parameters.AddWithValue(workflowVersion);
                rebind.Parameters.AddWithValue(scope);
                rebind.Parameters.AddWithValue(priorGeneration);
                rebind.Parameters.AddWithValue(nodeKey);
                rebind.Parameters.AddWithValue(newGeneration);
                rebind.Parameters.AddWithValue(newRevision);
                await using var reader = await rebind.ExecuteReaderAsync(cancellationToken);
                await reader.ReadAsync(cancellationToken);
                rebound = reader.GetInt64(0);
                due = await reader.IsDBNullAsync(1, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            }

            if (rebound > 0)
            {
                await using var sync = new NpgsqlCommand(
                    "SELECT bifrost_server.sync_wait_queue_v1($1, $2, $3, $4, $5, $6, $7, clock_timestamp())",
                    transaction.Connection,
                    transaction);
                sync.Parameters.AddWithValue(runId);
                sync.Parameters.AddWithValue(tenant);
                sync.Parameters.AddWithValue(workflowName);
                sync.Parameters.AddWithValue(workflowVersion);
                sync.Parameters.AddWithValue(scope);
                sync.Parameters.AddWithValue(newGeneration);
                sync.Parameters.AddWithValue(newRevision);
                await sync.ExecuteNonQueryAsync(cancellationToken);
                return due;
            }
        }

        await using (var close = new NpgsqlCommand(
            "SELECT bifrost_server.close_visits_v1($1, $2, $3, $4, $5, clock_timestamp())",
            transaction.Connection,
            transaction))
        {
            close.Parameters.AddWithValue(tenant);
            close.Parameters.AddWithValue(workflowName);
            close.Parameters.AddWithValue(workflowVersion);
            close.Parameters.AddWithValue(scope);
            close.Parameters.AddWithValue(priorGeneration);
            await close.ExecuteNonQueryAsync(cancellationToken);
        }

        return await RegisterWaitInTransactionAsync(
            transaction,
            defaultPool,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            newGeneration,
            newRevision,
            freshWait,
            nodeKey,
            stateJson,
            loopsJson,
            cancellationToken);
    }

    /// <summary>
    /// Reads, without locking, the pending signal visit of a waiting run and up to 64 stored signals matching it.
    /// </summary>
    internal static async ValueTask<ServerWorkflowRuntime.SignalWait?> ReadSignalWaitAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string untypedSignalWaitName,
        long afterSequence,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.generation, wr.revision, wr.current_node, wr.deployment_id, wr.graph_digest,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                   sc.signal_name,
                   s.deduplication_id, s.signal_name, s.payload::text, COALESCE(s.payload_sha256, ''), s.awakeable_generation, s.signal_sequence
            FROM bifrost_server.workflow_run AS wr
            JOIN LATERAL (
                SELECT c.cursor_id, c.signal_name
                FROM bifrost_server.workflow_signal_cursor AS c
                WHERE c.tenant = wr.tenant AND c.workflow_name = wr.workflow_name AND c.workflow_version = wr.workflow_version
                  AND c.scope = wr.scope AND c.generation = wr.generation AND c.revision = wr.revision AND c.status = 'Pending'
                ORDER BY c.opened_at DESC
                LIMIT 1
            ) AS sc ON TRUE
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            LEFT JOIN LATERAL (
                SELECT g.deduplication_id, g.signal_name, g.payload, g.payload_sha256, g.awakeable_generation, g.signal_sequence
                FROM bifrost_server.workflow_signal AS g
                WHERE g.tenant = wr.tenant AND g.workflow_name = wr.workflow_name AND g.workflow_version = wr.workflow_version
                  AND g.scope = wr.scope AND NOT g.consumed AND g.signal_sequence > $6
                  AND (sc.signal_name = $5 OR g.signal_name = sc.signal_name)
                ORDER BY g.signal_sequence
                LIMIT 64
            ) AS s ON TRUE
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
              AND wr.status = 'Waiting' AND wr.current_node IS NOT NULL
            ORDER BY s.signal_sequence
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(untypedSignalWaitName);
        cmd.Parameters.AddWithValue(afterSequence);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        ServerWorkflowRuntime.SignalWait? wait = null;
        while (await reader.ReadAsync(cancellationToken))
        {
            wait ??= new ServerWorkflowRuntime.SignalWait(
                reader.GetInt64(0),
                reader.GetInt32(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetString(5),
                reader.GetString(6),
                reader.GetString(7),
                []);
            if (!await reader.IsDBNullAsync(8, cancellationToken))
            {
                wait.Signals.Add(new ServerWorkflowRuntime.StoredSignal(
                    reader.GetString(8),
                    reader.GetString(9),
                    reader.GetString(10),
                    reader.GetString(11),
                    await reader.IsDBNullAsync(12, cancellationToken) ? null : reader.GetInt64(12),
                    reader.GetInt64(13)));
            }
        }

        return wait;
    }

    /// <summary>
    /// Reads an approval visit and its associated workflow run metadata by approval identifier.
    /// </summary>
    internal static async ValueTask<ServerWorkflowRuntime.ApprovalVisit?> ReadApprovalVisitAsync(
        NpgsqlDataSource dataSource,
        Guid approvalId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.tenant, wa.workflow_name, wa.workflow_version, wa.scope, wa.generation, wr.run_id, wa.node_key, wa.opened_at,
                   wa.status, wa.decision_id, wa.actor, wa.decided_at
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.approval_id = $1
              AND wa.service_schema = ''
            LIMIT 1
            """,
            conn);
        cmd.Parameters.AddWithValue(approvalId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new ServerWorkflowRuntime.ApprovalVisit(
            approvalId,
            reader.GetString(0),
            reader.GetString(1),
            reader.GetInt32(2),
            reader.GetString(3),
            reader.GetInt64(4),
            reader.GetGuid(5),
            reader.GetString(6),
            await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken),
            reader.GetString(8),
            await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9),
            await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10),
            await reader.IsDBNullAsync(11, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(11, cancellationToken));
    }

    /// <summary>
    /// Reads a saved approval decision for a run-ready approval wake.
    /// </summary>
    internal static async ValueTask<SavedApprovalDecision?> ReadSavedApprovalDecisionAsync(
        NpgsqlDataSource dataSource,
        Guid approvalId,
        long generation,
        int revision,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.decision_id, wa.status, wa.actor, wa.required_grant
            FROM bifrost_server.workflow_approval AS wa
            WHERE wa.approval_id = $1 AND wa.generation = $2 AND wa.revision = $3
              AND wa.status IN ('Approved', 'Rejected') AND wa.decision_id IS NOT NULL
            """,
            conn);
        cmd.Parameters.AddWithValue(approvalId);
        cmd.Parameters.AddWithValue(generation);
        cmd.Parameters.AddWithValue(revision);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new SavedApprovalDecision(
            reader.GetGuid(0),
            reader.GetString(1),
            await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2),
            reader.GetString(3));
    }

    private static void AddWaitScalar(NpgsqlCommand cmd, NpgsqlDbType type, object? value) =>
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });

    internal readonly record struct SavedApprovalDecision(
        Guid DecisionId,
        string Outcome,
        string? Actor,
        string RequiredGrant);
}
