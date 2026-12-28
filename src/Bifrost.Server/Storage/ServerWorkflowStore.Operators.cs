// =============================================================================
// <copyright file="ServerWorkflowStore.Operators.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Classified server workflow persistence owner for operator pause, resume, restart, awakeable lease check, and audit event writes.
/// </summary>
internal sealed partial class ServerWorkflowStore
{
    internal static async Task PauseWorkflowRunInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long priorGeneration,
        long newGeneration,
        int revision,
        CancellationToken cancellationToken)
    {
        await using (var updateRun = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET generation = $5,
                status = 'Paused',
                active_work_id = NULL,
                updated_at = clock_timestamp()
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
            """,
            tx.Connection,
            tx))
        {
            updateRun.Parameters.AddWithValue(tenant);
            updateRun.Parameters.AddWithValue(workflowName);
            updateRun.Parameters.AddWithValue(workflowVersion);
            updateRun.Parameters.AddWithValue(scope);
            updateRun.Parameters.AddWithValue(newGeneration);
            await updateRun.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var pauseWait = new NpgsqlCommand(
            """
            WITH approvals AS (
                UPDATE bifrost_server.workflow_approval SET generation = $5
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
              AND generation = $6 AND revision = $7 AND status = 'Pending'
            ), signals AS (
                UPDATE bifrost_server.workflow_signal_cursor SET generation = $5
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
              AND generation = $6 AND revision = $7 AND status = 'Pending'
            ), timers AS (
                UPDATE bifrost_server.workflow_timer SET generation = $5
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
              AND generation = $6 AND revision = $7 AND status = 'Pending'
            )
            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
            """,
            tx.Connection,
            tx);
        pauseWait.Parameters.AddWithValue(tenant);
        pauseWait.Parameters.AddWithValue(workflowName);
        pauseWait.Parameters.AddWithValue(workflowVersion);
        pauseWait.Parameters.AddWithValue(scope);
        pauseWait.Parameters.AddWithValue(newGeneration);
        pauseWait.Parameters.AddWithValue(priorGeneration);
        pauseWait.Parameters.AddWithValue(revision);
        await pauseWait.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> ResumeWorkflowRunInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long currentGeneration,
        int currentRevision,
        long newGeneration,
        int newRevision,
        string targetDeploymentId,
        string targetGraphDigest,
        ServerWorkflowRunStatus nextStatus,
        string? nextNode,
        string effectScope,
        string? stagedJson,
        CancellationToken cancellationToken)
    {
        await using var updateCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET generation = $7,
                revision = $8,
                deployment_id = $9,
                graph_digest = $10,
                status = $11,
                current_node = $12,
                current_effect_scope = $13,
                staged_dispatch = $14::jsonb,
                active_work_id = NULL,
                attempt = 0,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND revision = $6
              AND status = 'Paused'
            """,
            tx.Connection,
            tx);
        updateCmd.Parameters.AddWithValue(tenant);
        updateCmd.Parameters.AddWithValue(workflowName);
        updateCmd.Parameters.AddWithValue(workflowVersion);
        updateCmd.Parameters.AddWithValue(scope);
        updateCmd.Parameters.AddWithValue(currentGeneration);
        updateCmd.Parameters.AddWithValue(currentRevision);
        updateCmd.Parameters.AddWithValue(newGeneration);
        updateCmd.Parameters.AddWithValue(newRevision);
        updateCmd.Parameters.AddWithValue(targetDeploymentId);
        updateCmd.Parameters.AddWithValue(targetGraphDigest);
        updateCmd.Parameters.AddWithValue(nextStatus.ToString());
        updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nextNode ?? DBNull.Value });
        updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = string.IsNullOrWhiteSpace(nextNode) ? DBNull.Value : effectScope });
        updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)stagedJson ?? DBNull.Value });
        return await updateCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Reads whether the join of a fork has the outcome of an arm.</summary>
    internal static async Task<bool> HasArmOutcomeAsync(NpgsqlTransaction tx, Guid barrierId, Guid armRunId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM bifrost_server.workflow_arm_outcome WHERE barrier_id = $1 AND run_id = $2)",
            tx.Connection,
            tx);
        command.Parameters.AddWithValue(barrierId);
        command.Parameters.AddWithValue(armRunId);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<int> RestartWorkflowRunInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long priorGeneration,
        long newGeneration,
        int newRevision,
        string targetDeploymentId,
        string targetGraphDigest,
        ServerWorkflowRunStatus nextStatus,
        string restoredNode,
        string effectScope,
        string? restoredStagedJson,
        CancellationToken cancellationToken)
    {
        await using var updateCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET generation = $6,
                revision = $7,
                deployment_id = $8,
                graph_digest = $9,
                status = $10,
                current_node = $11,
                current_effect_scope = $12,
                staged_dispatch = $13::jsonb,
                active_work_id = NULL,
                attempt = 0,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
            """,
            tx.Connection,
            tx);
        updateCmd.Parameters.AddWithValue(tenant);
        updateCmd.Parameters.AddWithValue(workflowName);
        updateCmd.Parameters.AddWithValue(workflowVersion);
        updateCmd.Parameters.AddWithValue(scope);
        updateCmd.Parameters.AddWithValue(priorGeneration);
        updateCmd.Parameters.AddWithValue(newGeneration);
        updateCmd.Parameters.AddWithValue(newRevision);
        updateCmd.Parameters.AddWithValue(targetDeploymentId);
        updateCmd.Parameters.AddWithValue(targetGraphDigest);
        updateCmd.Parameters.AddWithValue(nextStatus.ToString());
        updateCmd.Parameters.AddWithValue(restoredNode);
        updateCmd.Parameters.AddWithValue(effectScope);
        updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)restoredStagedJson ?? DBNull.Value });
        return await updateCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<bool> IsAwakeableLeaseActiveAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid invocationId,
        long generation,
        Guid workId,
        Guid leaseId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var checkCmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1
                FROM bifrost_allocation.intent
                WHERE tenant = $1
                  AND invocation_id = $2
                  AND generation = $3
                  AND work_id = $4
                  AND lease_id = $5
                  AND outcome_kind IS NULL
                  AND lease_expires_at > clock_timestamp()
            ) OR EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_slot AS s
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = s.tenant
                 AND wr.workflow_name = s.workflow_name
                 AND wr.workflow_version = s.workflow_version
                 AND wr.scope = s.scope
                WHERE s.tenant = $1
                  AND s.work_id = $4
                  AND s.invocation_id = $2
                  AND wr.active_work_id = s.work_id
                  AND wr.generation = $3
                  AND wr.status = 'Running'
                  AND wr.lease_id = $5
                  AND wr.lease_expires_at > clock_timestamp()
            )
            """,
            conn);
        checkCmd.Parameters.AddWithValue(tenant);
        checkCmd.Parameters.AddWithValue(invocationId);
        checkCmd.Parameters.AddWithValue(generation);
        checkCmd.Parameters.AddWithValue(workId);
        checkCmd.Parameters.AddWithValue(leaseId);
        return await checkCmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// Locks the allocator generation row and the workflow run row in canonical order in one batch exchange.
    /// </summary>
    internal static async Task<ServerWorkflowRuntime.LockedRunHead?> LockWorkflowRunAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string allocatorScope,
        CancellationToken cancellationToken)
    {
        await using var batch = new NpgsqlBatch(tx.Connection, tx);
        var generation = new NpgsqlBatchCommand(
            """
            SELECT g.generation
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = $1 AND g.scope = $2
            FOR NO KEY UPDATE
            """);
        generation.Parameters.AddWithValue(tenant);
        generation.Parameters.AddWithValue(allocatorScope);
        batch.BatchCommands.Add(generation);
        var cmd = new NpgsqlBatchCommand(
            """
            SELECT run_id, deployment_id, graph_digest, generation, revision, status, current_node
            FROM bifrost_server.workflow_run
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
            FOR NO KEY UPDATE
            """);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        batch.BatchCommands.Add(cmd);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        await reader.NextResultAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new ServerWorkflowRuntime.LockedRunHead(
            RunId: reader.GetGuid(0),
            DeploymentId: reader.GetString(1),
            GraphDigest: reader.GetString(2),
            Generation: reader.GetInt64(3),
            Revision: reader.GetInt32(4),
            Status: Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(5), ignoreCase: true),
            CurrentNode: await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6));
    }

    internal static async Task RecordOperatorEventAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string action,
        string? actor,
        string? reason,
        long priorGeneration,
        long newGeneration,
        int revision,
        string? targetNode,
        string? targetDeploymentId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_operator_event (
                tenant, workflow_name, workflow_version, scope, action, actor, reason,
                prior_generation, new_generation, revision, target_node, target_deployment_id
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            """,
            tx.Connection,
            tx);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(action);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)actor ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)reason ?? DBNull.Value });
        cmd.Parameters.AddWithValue(priorGeneration);
        cmd.Parameters.AddWithValue(newGeneration);
        cmd.Parameters.AddWithValue(revision);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)targetNode ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)targetDeploymentId ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }
}
