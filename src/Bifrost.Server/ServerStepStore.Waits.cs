// =============================================================================
// <copyright file="ServerStepStore.Waits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Services;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

public sealed partial class ServerStepStore
{
    private static void AddWaitScalar(NpgsqlCommand cmd, NpgsqlDbType type, object? value) =>
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });

    internal static WorkflowCommand RegisterWait(
        NpgsqlTransaction transaction,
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
        string defaultPool)
    {
        var cmd = new NpgsqlCommand(WorkflowKernel.RegisterWaitCallSql, transaction.Connection, transaction);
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand RebindWait(
        NpgsqlTransaction transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long priorGeneration,
        string nodeKey,
        long newGeneration,
        int newRevision)
    {
        var rebind = new NpgsqlCommand(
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
            transaction);
        rebind.Parameters.AddWithValue(tenant);
        rebind.Parameters.AddWithValue(workflowName);
        rebind.Parameters.AddWithValue(workflowVersion);
        rebind.Parameters.AddWithValue(scope);
        rebind.Parameters.AddWithValue(priorGeneration);
        rebind.Parameters.AddWithValue(nodeKey);
        rebind.Parameters.AddWithValue(newGeneration);
        rebind.Parameters.AddWithValue(newRevision);
        return new WorkflowCommand(rebind);
    }

    internal static WorkflowCommand SyncWaitQueue(
        NpgsqlTransaction transaction,
        Guid runId,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long newGeneration,
        int newRevision)
    {
        var sync = new NpgsqlCommand(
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
        return new WorkflowCommand(sync);
    }

    internal static WorkflowCommand CloseWait(
        NpgsqlTransaction transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long priorGeneration)
    {
        var close = new NpgsqlCommand(
            "SELECT bifrost_server.close_visits_v1($1, $2, $3, $4, $5, clock_timestamp())",
            transaction.Connection,
            transaction);
        close.Parameters.AddWithValue(tenant);
        close.Parameters.AddWithValue(workflowName);
        close.Parameters.AddWithValue(workflowVersion);
        close.Parameters.AddWithValue(scope);
        close.Parameters.AddWithValue(priorGeneration);
        return new WorkflowCommand(close);
    }

    internal static WorkflowCommand TakeBackContinuation(
        NpgsqlConnection conn,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid invocationId)
    {
        var cmd = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
              AND invocation_id = $5 AND queue_kind = 3
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(invocationId);
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadSignalWait(
        NpgsqlConnection conn,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string signalName)
    {
        var cmd = new NpgsqlCommand(
            """
            SELECT wr.generation, wr.revision, wr.current_node, wr.deployment_id, wr.graph_digest,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                   sc.signal_name,
                   s.deduplication_id, s.signal_name, s.payload::text, COALESCE(s.payload_sha256, ''), s.awakeable_generation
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
                  AND g.scope = wr.scope AND NOT g.consumed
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
        cmd.Parameters.AddWithValue(signalName);
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadApprovalVisit(NpgsqlConnection conn, Guid approvalId)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadDecision(NpgsqlConnection conn, Guid cursorId, long generation, int revision)
    {
        var cmd = new NpgsqlCommand(
            """
            SELECT wa.decision_id, wa.status, wa.actor, wa.required_grant
            FROM bifrost_server.workflow_approval AS wa
            WHERE wa.approval_id = $1 AND wa.generation = $2 AND wa.revision = $3
              AND wa.status IN ('Approved', 'Rejected') AND wa.decision_id IS NOT NULL
            """,
            conn);
        cmd.Parameters.AddWithValue(cursorId);
        cmd.Parameters.AddWithValue(generation);
        cmd.Parameters.AddWithValue(revision);
        return new WorkflowCommand(cmd);
    }
}
