// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal sealed record StoredKernelRunRow(
    Guid RunId,
    string Tenant,
    string WorkflowName,
    int WorkflowVersion,
    string Scope,
    string ActivationId,
    string GraphDigest,
    long Generation,
    int Revision,
    string Status,
    string? CurrentNode,
    string StateJson,
    string InitialStateJson,
    string LoopsJson,
    string VisitedNodesJson,
    string? OperationKey,
    string? CurrentEffectScope,
    string? StagedDispatchJson,
    Guid? ActiveWorkId,
    DateTimeOffset StartedAt,
    DateTimeOffset UpdatedAt,
    string ServiceSchema,
    EmbeddedKernelRunOrigin? Origin,
    Guid? StopDecisionId);

internal sealed record StoredKernelCheckpointRow(
    int Revision,
    long Generation,
    string NodeKey,
    string EffectScope,
    string StateJson,
    string LoopsJson,
    EmbeddedKernelStagedDispatch? StagedDispatch,
    DateTimeOffset RecordedAt);

internal sealed record StoredKernelCheckpointUpdateRow(
    int Revision,
    string? NodeKey,
    DateTimeOffset RecordedAt,
    string? TerminalStatus = null);

internal sealed record ResolvedKernelWork(
    string Tenant,
    string Pool,
    Guid WorkId,
    Guid InvocationId,
    DateTimeOffset AdmittedAt,
    Guid? LeaseId,
    DateTimeOffset? LeaseExpiresAt,
    bool HasLiveLease,
    int Attempt,
    StoredKernelRunRow RunRow,
    int StepRevision,
    string StepNode,
    string StepStateJson,
    EmbeddedKernelStagedDispatch? StepStaged,
    AllocationOutcomeKind? TerminalOutcome = null,
    string? StopActor = null,
    string? StopReason = null,
    DateTimeOffset? StopRecordedAt = null,
    string? NextStepNode = null,
    string? StepEffectScope = null,
    Guid? StopDecisionId = null,
    bool ExplicitStepOutcome = false,
    DateTimeOffset? HandoffAt = null);

/// <summary>
/// Shared SQL queries and mutations over <c>bifrost_server.workflow_run</c>, <c>workflow_slot</c>, <c>workflow_queue</c>,
/// <c>workflow_checkpoint</c>, and <c>workflow_operator_event</c> for embedded readers, stop, supersede, and coexistence
/// (#533 DR-4, DR-9, DR-10).
/// </summary>
internal static partial class EmbeddedWorkflowKernelStore
{
    internal const string KernelRunRerunRefusalReason = "kernel-run-rerun-unsupported";

    private static readonly ConditionalWeakTable<NpgsqlDataSource, StrongBox<int>> SchemaPresenceCache = new();

    private const string KernelRunProjectionColumns = """
        wr.run_id,
        wr.tenant,
        wr.workflow_name,
        wr.workflow_version,
        wr.scope,
        wr.deployment_id,
        wr.graph_digest,
        wr.generation,
        wr.revision,
        wr.status,
        wr.current_node,
        COALESCE(
            (SELECT cur_cp.state_envelope::text
             FROM bifrost_server.workflow_checkpoint AS cur_cp
             WHERE cur_cp.run_id = wr.run_id
             ORDER BY cur_cp.revision DESC
             LIMIT 1),
            '{}'),
        COALESCE(
            (wr.run_origin->'initial')::text,
            (SELECT wc.state_envelope::text
             FROM bifrost_server.workflow_checkpoint AS wc
             WHERE wc.run_id = wr.run_id
               AND wc.revision IN (0, 1)
             ORDER BY wc.revision ASC
             LIMIT 1),
            '{}'),
        COALESCE(
            (SELECT cur_cp.loop_iterations::text
             FROM bifrost_server.workflow_checkpoint AS cur_cp
             WHERE cur_cp.run_id = wr.run_id
             ORDER BY cur_cp.revision DESC
             LIMIT 1),
            '{}'),
        COALESCE(
            (SELECT jsonb_agg(vc.node_key ORDER BY vc.revision ASC)::text
             FROM bifrost_server.workflow_checkpoint AS vc
             WHERE vc.run_id = wr.run_id
               AND vc.node_key IS NOT NULL),
            '[]'),
        wr.operation_key,
        wr.current_effect_scope,
        wr.staged_dispatch::text,
        wr.active_work_id,
        wr.started_at,
        wr.updated_at,
        wr.service_schema,
        wr.run_origin::text,
        wr.stop_decision_id
        """;

    private const string ReadKernelRunByKeySql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope = $4
        """;

    private const string ReadKernelRunByRunIdSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.tenant = $2
          AND wr.scope = $3
          AND wr.run_id = $4
        """;

    private const string ReadKernelRunByDeliveryIdSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.tenant = $2
          AND wr.workflow_name = $3
          AND wr.workflow_version = $4
          AND wr.run_origin->>'d' = $5
        LIMIT 1
        """;

    private const string HasAnyKernelRunInScopeSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.scope = $2
              AND wr.generation >= $3)
        """;

    private const string HasKernelRunForServiceScopeSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.service_schema = $1
              AND wr.tenant = $2
              AND wr.scope = $3
              AND wr.generation = $4)
        """;

    private const string ReadKernelCheckpointsSql = """
        SELECT wc.revision,
               wc.generation,
               wc.node_key,
               COALESCE(wc.effect_scope, ''),
               wc.state_envelope::text,
               wc.loop_iterations::text,
               wc.staged_dispatch::text,
               wc.recorded_at
        FROM bifrost_server.workflow_run AS wr
        JOIN bifrost_server.workflow_checkpoint AS wc
          ON wc.run_id = wr.run_id
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope = $4
          AND wc.node_key IS NOT NULL
          AND wc.revision > $5
        ORDER BY wc.revision ASC
        LIMIT $6
        """;

    private const string ReadKernelCheckpointUpdatesSql = """
        SELECT wc.revision,
               wc.node_key,
               wc.recorded_at,
               wc.staged_dispatch->>'ts'
        FROM bifrost_server.workflow_checkpoint AS wc
        WHERE wc.run_id = $1
          AND wc.revision >= $2
        ORDER BY wc.revision ASC
        LIMIT $3
        """;

    private const string ProbeObservedScopeModesSql = """
        SELECT
            (CASE WHEN EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.service_schema = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND wr.scope LIKE 'workflow-start-%'
                LIMIT 1) THEN 1 ELSE 0 END)
          | (CASE WHEN EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.service_schema = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND wr.operation_key IS NOT NULL
                  AND wr.scope = wr.operation_key
                  AND wr.scope NOT LIKE 'workflow-start-%'
                LIMIT 1) THEN 2 ELSE 0 END)
          | (CASE WHEN EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.service_schema = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND (wr.operation_key IS NULL OR wr.scope <> wr.operation_key)
                  AND wr.scope NOT LIKE 'workflow-start-%'
                LIMIT 1) THEN 4 ELSE 0 END)
        """;

    private const string ReadOpenInspectedKernelRunsSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND ($4::text IS NULL OR wr.tenant = $4)
          AND POSITION(E'\x1ffork:' IN wr.scope) = 0
          AND wr.status IN ('Running', 'Waiting', 'Paused')
        ORDER BY wr.started_at DESC
        LIMIT $5
        """;

    private const string ReadClosedInspectedKernelRunsSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND ($4::text IS NULL OR wr.tenant = $4)
          AND POSITION(E'\x1ffork:' IN wr.scope) = 0
          AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
        ORDER BY wr.started_at DESC
        LIMIT $5
        """;

    private const string ReadUnfinishedKernelRunsForCensusSql = """
        SELECT wr.deployment_id,
               wr.graph_digest,
               wr.workflow_name,
               wr.workflow_version,
               wr.current_node
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND POSITION(E'\x1ffork:' IN wr.scope) = 0
          AND wr.status IN ('Running', 'Waiting', 'Paused')
          AND wr.current_node IS NOT NULL
          AND ($2::text IS NULL OR wr.tenant = $2)
          AND ($3::text IS NULL OR wr.deployment_id = $3)
        """;

    private const string ReadActiveKernelSlotByWorkIdSql =
        "SELECT s.pool, s.work_id, s.invocation_id, s.taken_at, wr.lease_id, wr.lease_expires_at, " +
        "(wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()) AS live_lease, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_slot AS s
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = s.tenant
         AND wr.workflow_name = s.workflow_name
         AND wr.workflow_version = s.workflow_version
         AND wr.scope = s.scope
        WHERE s.tenant = $1
          AND s.work_id = $2
          AND wr.service_schema = $3
          AND wr.active_work_id = s.work_id
          AND wr.status = 'Running'
        """;

    private const string ReadActiveKernelSlotByInvocationIdSql =
        "SELECT s.pool, s.work_id, s.invocation_id, s.taken_at, wr.lease_id, wr.lease_expires_at, " +
        "(wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()) AS live_lease, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_slot AS s
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = s.tenant
         AND wr.workflow_name = s.workflow_name
         AND wr.workflow_version = s.workflow_version
         AND wr.scope = s.scope
        WHERE s.tenant = $1
          AND wr.service_schema = $2
          AND wr.status = 'Running'
          AND wr.active_work_id = s.work_id
          AND ((wr.staged_dispatch IS NOT NULL AND wr.staged_dispatch->>'i' = $4)
               OR (wr.staged_dispatch IS NULL AND s.invocation_id = $3))
        LIMIT 1
        """;

    private const string ReadParkedRetryKernelWorkByWorkIdSql =
        "SELECT wq.pool, wq.invocation_id, wq.queued_at, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_queue AS wq
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = wq.tenant
         AND wr.workflow_name = wq.workflow_name
         AND wr.workflow_version = wq.workflow_version
         AND wr.scope = wq.scope
        WHERE wq.tenant = $1
          AND wq.queue_kind = 1
          AND wr.service_schema = $2
          AND wr.active_work_id = $3
          AND wr.status = 'Waiting'
          AND wr.lease_id IS NULL
        LIMIT 1
        """;

    private const string ReadQueuedKernelWorkByInvocationIdSql =
        "SELECT wq.pool, wq.invocation_id, wq.queued_at, wq.queue_kind, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_queue AS wq
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = wq.tenant
         AND wr.workflow_name = wq.workflow_name
         AND wr.workflow_version = wq.workflow_version
         AND wr.scope = wq.scope
        WHERE wq.tenant = $1
          AND wr.service_schema = $2
          AND wr.lease_id IS NULL
          AND ((wq.queue_kind IN (0, 3) AND wr.status = 'Running' AND wr.active_work_id IS NULL)
               OR (wq.queue_kind = 1 AND wr.status = 'Waiting' AND wr.active_work_id IS NOT NULL))
          AND (wq.invocation_id = $3 OR wr.staged_dispatch->>'i' = $4)
        LIMIT 1
        """;

    private const string ReadCheckpointKernelWorkByInvocationIdSql =
        "SELECT wc.revision, wc.node_key, wc.state_envelope::text, wc.staged_dispatch::text, wc.recorded_at, " +
        "(SELECT later_cp.node_key FROM bifrost_server.workflow_checkpoint AS later_cp WHERE later_cp.run_id = wr.run_id AND later_cp.revision > wc.revision AND later_cp.node_key IS NOT NULL ORDER BY later_cp.revision ASC LIMIT 1) AS next_step_node, " +
        "(SELECT (next_cp.staged_dispatch->>'po')::int FROM bifrost_server.workflow_checkpoint AS next_cp WHERE next_cp.run_id = wr.run_id AND next_cp.revision = wc.revision + 1) AS recorded_prev_outcome, " +
        "stop_ev.actor, stop_ev.reason, stop_ev.recorded_at, stop_ev.target_deployment_id, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_checkpoint AS wc
        JOIN bifrost_server.workflow_run AS wr
          ON wr.run_id = wc.run_id
        LEFT JOIN LATERAL (
            SELECT oe.actor, oe.reason, oe.recorded_at, oe.target_deployment_id
            FROM bifrost_server.workflow_operator_event AS oe
            WHERE wr.stop_decision_id IS NOT NULL
              AND oe.tenant = wr.tenant
              AND oe.workflow_name = wr.workflow_name
              AND oe.workflow_version = wr.workflow_version
              AND oe.scope = wr.scope
              AND oe.action = 'WorkStop'
              AND oe.prior_generation = wr.generation
              AND oe.revision = wc.revision
            ORDER BY oe.event_id DESC
            LIMIT 1
        ) AS stop_ev ON true
        WHERE wr.tenant = $1
          AND wr.service_schema = $2
          AND wc.node_key IS NOT NULL
          AND wc.staged_dispatch->>'i' = $3
        LIMIT 1
        """;

    private const string ReadStoppedKernelWorkByWorkIdSql =
        "SELECT oe.actor, oe.reason, oe.recorded_at, oe.revision, oe.target_deployment_id, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_operator_event AS oe
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = oe.tenant
         AND wr.workflow_name = oe.workflow_name
         AND wr.workflow_version = oe.workflow_version
         AND wr.scope = oe.scope
         AND wr.generation = oe.prior_generation
        WHERE oe.tenant = $1
          AND oe.action = 'WorkStop'
          AND oe.target_node = $2
          AND wr.service_schema = $3
        ORDER BY oe.event_id DESC
        LIMIT 1
        """;

    private const string ReadSettledKernelWorkByWorkIdSql =
        "SELECT cp.revision, cp.node_key, cp.state_envelope::text, cp.staged_dispatch::text, cp.effect_scope, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        JOIN LATERAL (
            SELECT wc.revision, wc.node_key, wc.state_envelope, wc.staged_dispatch, wc.effect_scope
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = wr.run_id
              AND wc.node_key IS NOT NULL
            ORDER BY wc.revision DESC
            LIMIT 1
        ) AS cp ON true
        WHERE wr.tenant = $1
          AND wr.service_schema = $2
          AND wr.active_work_id = $3
          AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
        LIMIT 1
        """;

    private const string SearchKernelSlotsSql =
        "SELECT s.pool, s.work_id, s.invocation_id, s.taken_at, wr.lease_id, wr.lease_expires_at, " +
        "(wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()) AS live_lease, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_slot AS s
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = s.tenant
         AND wr.workflow_name = s.workflow_name
         AND wr.workflow_version = s.workflow_version
         AND wr.scope = s.scope
        WHERE s.tenant = $1
          AND wr.service_schema = $2
          AND wr.status = 'Running'
          AND wr.active_work_id = s.work_id
          AND s.taken_at >= $3
          AND s.taken_at < $4
          AND ($5::text IS NULL OR s.scope = $5)
          AND ($6::bigint IS NULL OR wr.generation = $6)
          AND ($7::text IS NULL OR s.pool = $7)
          AND ($9::timestamptz IS NULL OR (s.taken_at, s.work_id) < ($9::timestamptz, $10::uuid))
        ORDER BY s.taken_at DESC, s.work_id DESC
        LIMIT $8
        """;

    private const string CheckWorkflowSchemaSql = """
        SELECT EXISTS (
            SELECT 1
            FROM pg_attribute
            WHERE attrelid = to_regclass('bifrost_server.workflow_checkpoint')
              AND attname = 'run_id'
              AND NOT attisdropped)
        """;

    internal static void MarkWorkflowSchemaReady(NpgsqlDataSource dataSource)
    {
        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        Volatile.Write(ref state.Value, 1);
    }

    internal static async ValueTask<bool> IsWorkflowSchemaPresentAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken)
    {
        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        if (Volatile.Read(ref state.Value) == 1)
        {
            return true;
        }

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken);
    }

    internal static async ValueTask<bool> IsWorkflowSchemaPresentAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(CheckWorkflowSchemaSql, connection, transaction);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async ValueTask<bool> IsWorkflowSchemaPresentAsync(
        NpgsqlDataSource? dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        if (dataSource is null)
        {
            return await IsWorkflowSchemaPresentAsync(connection, transaction, cancellationToken);
        }

        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        if (Volatile.Read(ref state.Value) == 1)
        {
            return true;
        }

        bool exists = await IsWorkflowSchemaPresentAsync(connection, transaction, cancellationToken);
        if (exists)
        {
            Volatile.Write(ref state.Value, 1);
        }

        return exists;
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunAsync(
        NpgsqlDataSource? dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connection, transaction, cancellationToken))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(ReadKernelRunByKeySql, connection, transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await TryReadKernelRunAsync(dataSource, conn, null, tenant, workflowName, workflowVersion, scope, cancellationToken);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunByRunIdAsync(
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

        await using var cmd = new NpgsqlCommand(ReadKernelRunByRunIdSql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(runId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunByDeliveryIdAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        Guid deliveryId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await TryReadKernelRunByDeliveryIdOnConnectionAsync(
            dataSource, conn, null, serviceSchema, tenant, workflowName, workflowVersion, deliveryId, cancellationToken);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunByDeliveryIdOnConnectionAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        Guid deliveryId,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(ReadKernelRunByDeliveryIdSql, conn, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(deliveryId.ToString("D"));

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken);
    }

    internal static async Task<StoredKernelRunRow?> CancelKernelRunAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string serviceSchema,
        WorkflowRunIdentity run,
        long activeGeneration,
        Guid decisionId,
        string actor,
        string reason,
        CancellationToken cancellationToken)
    {
        var conn = transaction.Connection!;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        await using var lockCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.graph_digest, wr.deployment_id
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.service_schema = $5
            FOR NO KEY UPDATE OF wr
            """,
            conn,
            transaction);
        lockCmd.Parameters.AddWithValue(run.Tenant);
        lockCmd.Parameters.AddWithValue(run.Workflow.Name);
        lockCmd.Parameters.AddWithValue(run.Workflow.Version);
        lockCmd.Parameters.AddWithValue(run.Scope);
        lockCmd.Parameters.AddWithValue(serviceSchema);

        Guid runId;
        long generation;
        int revision;
        string status;
        Guid? activeWorkId;
        string graphDigest;
        string deploymentId;
        await using (var reader = await lockCmd.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            runId = reader.GetGuid(0);
            generation = reader.GetInt64(1);
            revision = reader.GetInt32(2);
            status = reader.GetString(3);
            activeWorkId = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
            graphDigest = reader.GetString(5);
            deploymentId = reader.GetString(6);
        }

        if (runId != WorkflowRunDocument.Key(run) ||
            generation != run.Generation ||
            !string.Equals(graphDigest, run.GraphDigest, StringComparison.Ordinal) ||
            !string.Equals(deploymentId, run.ActivationId, StringComparison.Ordinal))
        {
            return null;
        }

        if (activeGeneration == run.Generation && (string.Equals(status, "Running", StringComparison.Ordinal) || string.Equals(status, "Waiting", StringComparison.Ordinal)))
        {
            if (activeWorkId is { } workId)
            {
                await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v1($1, $2, $3, true)", conn, transaction);
                releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [run.Tenant] });
                releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [workId] });
                releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [Guid.Empty] });
                _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
            }

            await using (var deleteQueue = new NpgsqlCommand(
                """
                DELETE FROM bifrost_server.workflow_queue
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                """,
                conn,
                transaction))
            {
                deleteQueue.Parameters.AddWithValue(run.Tenant);
                deleteQueue.Parameters.AddWithValue(run.Workflow.Name);
                deleteQueue.Parameters.AddWithValue(run.Workflow.Version);
                deleteQueue.Parameters.AddWithValue(run.Scope);
                await deleteQueue.ExecuteNonQueryAsync(cancellationToken);
            }

            int nextRevision = checked(revision + 1);
            await using var cancelCmd = new NpgsqlCommand(
                """
                WITH closed AS (
                    UPDATE bifrost_server.workflow_run
                    SET revision = $11,
                        status = 'Cancelled',
                        stop_decision_id = $5,
                        current_node = NULL,
                        current_effect_scope = NULL,
                        staged_dispatch = NULL,
                        active_work_id = NULL,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        attempt = 0,
                        updated_at = clock_timestamp()
                    WHERE tenant = $1
                      AND workflow_name = $2
                      AND workflow_version = $3
                      AND scope = $4
                    RETURNING run_id, updated_at
                ),
                cp AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT c.run_id,
                           $11,
                           $8,
                           NULL,
                           NULL,
                           COALESCE(prev.state_envelope, '{}'::jsonb),
                           COALESCE(prev.loop_iterations, '{}'::jsonb),
                           NULL,
                           c.updated_at
                    FROM closed AS c
                    LEFT JOIN bifrost_server.workflow_checkpoint AS prev
                      ON prev.run_id = c.run_id
                     AND prev.revision = $9
                ),
                ev AS (
                    INSERT INTO bifrost_server.workflow_operator_event
                        (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision, target_node, target_deployment_id, recorded_at)
                    SELECT $1, $2, $3, $4, 'Cancel', $6, $7, $8, $8, $11, NULL, $10, c.updated_at
                    FROM closed AS c
                )
                SELECT 1 FROM closed
                """,
                conn,
                transaction);
            cancelCmd.Parameters.AddWithValue(run.Tenant);
            cancelCmd.Parameters.AddWithValue(run.Workflow.Name);
            cancelCmd.Parameters.AddWithValue(run.Workflow.Version);
            cancelCmd.Parameters.AddWithValue(run.Scope);
            cancelCmd.Parameters.AddWithValue(decisionId);
            cancelCmd.Parameters.AddWithValue(actor);
            cancelCmd.Parameters.AddWithValue(reason);
            cancelCmd.Parameters.AddWithValue(generation);
            cancelCmd.Parameters.AddWithValue(revision);
            cancelCmd.Parameters.AddWithValue(deploymentId);
            cancelCmd.Parameters.AddWithValue(nextRevision);
            await cancelCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        return await TryReadKernelRunAsync(
            dataSource,
            conn,
            transaction,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
    }

    internal static async ValueTask<bool> HasAnyKernelRunInScopeAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string tenant,
        string scope,
        long minGeneration,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connection, transaction, cancellationToken))
        {
            return false;
        }

        await using var cmd = new NpgsqlCommand(HasAnyKernelRunInScopeSql, connection, transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(minGeneration);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async ValueTask<bool> HasKernelRunForServiceScopeAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        string scope,
        long generation,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connection, transaction, cancellationToken))
        {
            return false;
        }

        await using var cmd = new NpgsqlCommand(HasKernelRunForServiceScopeSql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(generation);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<int> ProbeObservedScopeModesAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string workflowName,
        int workflowVersion,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        int modes = 0;
        if (await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            await using var cmd = new NpgsqlCommand(ProbeObservedScopeModesSql, conn);
            cmd.Parameters.AddWithValue(serviceSchema);
            cmd.Parameters.AddWithValue(workflowName);
            cmd.Parameters.AddWithValue(workflowVersion);
            modes = Convert.ToInt32(await cmd.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        if (!string.IsNullOrWhiteSpace(serviceSchema) && IsSafeSqlIdentifier(serviceSchema))
        {
            await using var docTableCmd = new NpgsqlCommand(
                "SELECT to_regclass($1) IS NOT NULL",
                conn);
            docTableCmd.Parameters.AddWithValue($"{serviceSchema}.mt_doc_workflowdeliverydocument");
            if (await docTableCmd.ExecuteScalarAsync(cancellationToken) is true)
            {
                await using var hasDocCmd = new NpgsqlCommand(
                    $"SELECT EXISTS (SELECT 1 FROM {serviceSchema}.mt_doc_workflowdeliverydocument LIMIT 1)",
                    conn);
                if (await hasDocCmd.ExecuteScalarAsync(cancellationToken) is true)
                {
                    modes |= 8;
                }
            }
        }

        return modes;
    }

    private static bool IsSafeSqlIdentifier(string identifier)
    {
        for (int i = 0; i < identifier.Length; i++)
        {
            char c = identifier[i];
            if (!char.IsLetterOrDigit(c) && c != '_')
            {
                return false;
            }
        }

        return identifier.Length > 0 && !char.IsDigit(identifier[0]);
    }

    internal static async Task<IReadOnlyList<StoredKernelCheckpointUpdateRow>> ReadKernelCheckpointUpdatesAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        Guid runId,
        long fromRevision,
        int maxRows,
        CancellationToken cancellationToken)
    {
        var rows = new List<StoredKernelCheckpointUpdateRow>();
        await using var cmd = new NpgsqlCommand(ReadKernelCheckpointUpdatesSql, connection, transaction);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue((int)Math.Clamp(fromRevision, 0L, int.MaxValue));
        cmd.Parameters.AddWithValue(maxRows);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int revision = reader.GetInt32(0);
            string? nodeKey = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1);
            DateTimeOffset recordedAt = await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
            string? terminalStatus = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            rows.Add(new StoredKernelCheckpointUpdateRow(revision, nodeKey, recordedAt, terminalStatus));
        }

        return rows;
    }

    internal static async Task<IReadOnlyList<StoredKernelCheckpointRow>> ReadKernelCheckpointsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long afterRevision,
        int maxRows,
        CancellationToken cancellationToken)
    {
        var rows = new List<StoredKernelCheckpointRow>();
        await using var cmd = new NpgsqlCommand(ReadKernelCheckpointsSql, connection, transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue((int)Math.Clamp(afterRevision, 0L, int.MaxValue));
        cmd.Parameters.AddWithValue(maxRows);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int revision = reader.GetInt32(0);
            long generation = reader.GetInt64(1);
            string nodeKey = reader.GetString(2);
            string effectScope = reader.GetString(3);
            string stateJson = reader.GetString(4);
            string loopsJson = reader.GetString(5);
            string? stagedJson = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
            DateTimeOffset recordedAt = await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken);
            var staged = string.IsNullOrWhiteSpace(stagedJson)
                ? null
                : JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
            rows.Add(new StoredKernelCheckpointRow(revision, generation, nodeKey, effectScope, stateJson, loopsJson, staged, recordedAt));
        }

        return rows;
    }

    internal static async Task<IReadOnlyList<StoredKernelCheckpointRow>> ReadKernelCheckpointsAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        return await ReadKernelCheckpointsAsync(conn, null, tenant, workflowName, workflowVersion, scope, 0, 10_000, cancellationToken);
    }

    internal static async Task<(List<WorkflowInspectedRun> Open, List<WorkflowInspectedRun> Closed)> ReadInspectedKernelRunsAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string? tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return ([], []);
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var open = new List<WorkflowInspectedRun>();
        await using (var openCmd = new NpgsqlCommand(ReadOpenInspectedKernelRunsSql, conn, tx))
        {
            openCmd.Parameters.AddWithValue(serviceSchema);
            openCmd.Parameters.AddWithValue(workflow.Name);
            openCmd.Parameters.AddWithValue(workflow.Version);
            openCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
            openCmd.Parameters.AddWithValue(maxRuns);

            await using var reader = await openCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                open.Add(MapInspectedRun(await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken)));
            }
        }

        var closed = new List<WorkflowInspectedRun>();
        if (open.Count < maxRuns)
        {
            await using var closedCmd = new NpgsqlCommand(ReadClosedInspectedKernelRunsSql, conn, tx);
            closedCmd.Parameters.AddWithValue(serviceSchema);
            closedCmd.Parameters.AddWithValue(workflow.Name);
            closedCmd.Parameters.AddWithValue(workflow.Version);
            closedCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
            closedCmd.Parameters.AddWithValue(maxRuns - open.Count);

            await using var reader = await closedCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                closed.Add(MapInspectedRun(await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken)));
            }
        }

        await tx.CommitAsync(cancellationToken);
        return (open, closed);
    }

    internal static async Task<List<(string ActivationId, string GraphDigest, VersionedKey Workflow, string NextNode)>> ReadUnfinishedKernelRunsForCensusAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string? tenant,
        string? activationId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        var rows = new List<(string, string, VersionedKey, string)>();
        await using var cmd = new NpgsqlCommand(ReadUnfinishedKernelRunsForCensusSql, conn);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)activationId ?? DBNull.Value });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((
                reader.GetString(0),
                reader.GetString(1),
                new VersionedKey(reader.GetString(2), reader.GetInt32(3)),
                reader.GetString(4)));
        }

        return rows;
    }

    /// <summary>Reads the pool, admission time, stop decision, and stopped attempt stored in operator metadata.</summary>
    private static (string Pool, DateTimeOffset AdmittedAt, Guid? DecisionId, int? StoppedAttempt) ReadStopMeta(string? metaText, DateTimeOffset startedAt)
    {
        if (string.IsNullOrEmpty(metaText))
        {
            return ("default", startedAt, null, null);
        }

        int sep = metaText.IndexOf('|', StringComparison.Ordinal);
        if (sep <= 0)
        {
            return ("default", startedAt, null, null);
        }

        string pool = metaText[..sep];
        int sep2 = metaText.IndexOf('|', sep + 1);
        string tsText = sep2 > 0 ? metaText[(sep + 1)..sep2] : metaText[(sep + 1)..];
        DateTimeOffset parsedAdmitted = DateTimeOffset.TryParse(tsText, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var admittedAt)
            ? admittedAt
            : startedAt;
        if (sep2 <= 0)
        {
            return (pool, parsedAdmitted, null, null);
        }

        int sep3 = metaText.IndexOf('|', sep2 + 1);
        string decText = sep3 > 0 ? metaText[(sep2 + 1)..sep3] : metaText[(sep2 + 1)..];
        Guid? parsedDecision = Guid.TryParseExact(decText, "N", out Guid decId) ? decId : null;
        int? parsedAttempt = sep3 > 0 && int.TryParse(metaText[(sep3 + 1)..], NumberStyles.Integer, CultureInfo.InvariantCulture, out int att)
            ? att
            : null;
        return (pool, parsedAdmitted, parsedDecision, parsedAttempt);
    }

    internal static async Task<Dictionary<int, DateTimeOffset>> ReadKernelAttemptTimestampsAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken)
    {
        var result = new Dictionary<int, DateTimeOffset>();
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var checkCmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_attempt_event') IS NOT NULL", conn))
        {
            if (await checkCmd.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return result;
            }
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT attempt, recorded_at
            FROM bifrost_server.workflow_attempt_event
            WHERE tenant = $1
              AND work_id = $2
            ORDER BY attempt ASC
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int att = reader.GetInt32(0);
            DateTimeOffset recAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            result.TryAdd(att, recAt);
        }

        return result;
    }

    /// <summary>Resolves live or settled work. Only history reads can opt in to prior
    /// retried dispatches so operator actions cannot target an earlier step.</summary>
    internal static async ValueTask<ResolvedKernelWork?> TryResolveKernelWorkByWorkIdAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken,
        bool includeRetriedHistory = false)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        await using (var slotCmd = new NpgsqlCommand(ReadActiveKernelSlotByWorkIdSql, conn))
        {
            slotCmd.Parameters.AddWithValue(tenant);
            slotCmd.Parameters.AddWithValue(workId);
            slotCmd.Parameters.AddWithValue(serviceSchema);

            await using var reader = await slotCmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                return await ReadActiveSlotWorkAsync(reader, cancellationToken);
            }
        }

        await using (var parkedCmd = new NpgsqlCommand(ReadParkedRetryKernelWorkByWorkIdSql, conn))
        {
            parkedCmd.Parameters.AddWithValue(tenant);
            parkedCmd.Parameters.AddWithValue(serviceSchema);
            parkedCmd.Parameters.AddWithValue(workId);

            await using var parkedReader = await parkedCmd.ExecuteReaderAsync(cancellationToken);
            if (await parkedReader.ReadAsync(cancellationToken))
            {
                string pPool = parkedReader.GetString(0);
                Guid pInvId = parkedReader.GetGuid(1);
                DateTimeOffset pQueuedAt = await parkedReader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
                int pAttempt = parkedReader.GetInt32(3);
                var pRun = await ReadStoredKernelRunColumnsAsync(parkedReader, 4, cancellationToken);
                var pStaged = string.IsNullOrWhiteSpace(pRun.StagedDispatchJson)
                    ? null
                    : JsonSerializer.Deserialize(pRun.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                Guid stepInvId = pStaged?.InvocationId is { } stInv && stInv != Guid.Empty ? stInv : pInvId;
                return new ResolvedKernelWork(
                    pRun.Tenant,
                    pPool,
                    workId,
                    stepInvId,
                    pQueuedAt,
                    LeaseId: null,
                    LeaseExpiresAt: null,
                    HasLiveLease: false,
                    Attempt: Math.Max(0, pAttempt - 1),
                    pRun,
                    pRun.Revision,
                    pRun.CurrentNode ?? string.Empty,
                    pRun.StateJson,
                    pStaged,
                    TerminalOutcome: null);
            }
        }

        await using (var stopCmd = new NpgsqlCommand(ReadStoppedKernelWorkByWorkIdSql, conn))
        {
            stopCmd.Parameters.AddWithValue(tenant);
            stopCmd.Parameters.AddWithValue(workId.ToString("N"));
            stopCmd.Parameters.AddWithValue(serviceSchema);

            await using var stopReader = await stopCmd.ExecuteReaderAsync(cancellationToken);
            if (await stopReader.ReadAsync(cancellationToken))
            {
                string? stopActor = await stopReader.IsDBNullAsync(0, cancellationToken) ? null : stopReader.GetString(0);
                string? stopReason = await stopReader.IsDBNullAsync(1, cancellationToken) ? null : stopReader.GetString(1);
                DateTimeOffset stopRecordedAt = await stopReader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
                int stoppedRevision = stopReader.GetInt32(3);
                string? metaText = await stopReader.IsDBNullAsync(4, cancellationToken) ? null : stopReader.GetString(4);
                int stoppedAttempt = stopReader.GetInt32(5);
                var runRow = await ReadStoredKernelRunColumnsAsync(stopReader, 6, cancellationToken);

                (string pool, DateTimeOffset admittedAt, Guid? metaDecisionId, int? metaStoppedAttempt) = ReadStopMeta(metaText, runRow.StartedAt);

                await stopReader.CloseAsync();
                var checkpoints = await ReadKernelCheckpointsAsync(
                    conn,
                    null,
                    runRow.Tenant,
                    runRow.WorkflowName,
                    runRow.WorkflowVersion,
                    runRow.Scope,
                    stoppedRevision - 1,
                    1,
                    cancellationToken);
                var cp = checkpoints.FirstOrDefault();
                if (cp is null)
                {
                    return null;
                }

                Guid stepInvId = cp.StagedDispatch?.InvocationId ?? runRow.Origin?.FirstInvocationId ?? workId;
                return new ResolvedKernelWork(
                    tenant,
                    pool,
                    workId,
                    stepInvId,
                    admittedAt,
                    LeaseId: null,
                    LeaseExpiresAt: null,
                    HasLiveLease: false,
                    Attempt: metaStoppedAttempt ?? stoppedAttempt,
                    runRow,
                    stoppedRevision,
                    cp.NodeKey,
                    cp.StateJson,
                    cp.StagedDispatch,
                    TerminalOutcome: AllocationOutcomeKind.Cancelled,
                    StopActor: stopActor,
                    StopReason: stopReason,
                    StopRecordedAt: stopRecordedAt,
                    StepEffectScope: cp.EffectScope,
                    StopDecisionId: metaDecisionId ?? runRow.StopDecisionId);
            }
        }

        if (includeRetriedHistory)
        {
            const string historySql =
                "SELECT cp.revision, cp.node_key, cp.state_envelope::text, cp.staged_dispatch::text, cp.effect_scope, " +
                "e.attempt - 1, first_attempt.recorded_at, successor.recorded_at, " + KernelRunProjectionColumns + """
                 FROM bifrost_server.workflow_attempt_event AS e
                JOIN bifrost_server.workflow_attempt_event AS first_attempt
                  ON first_attempt.tenant = e.tenant AND first_attempt.work_id = e.work_id AND first_attempt.attempt = 1
                JOIN bifrost_server.workflow_run AS wr ON wr.run_id = e.run_id AND wr.tenant = e.tenant
                JOIN bifrost_server.workflow_checkpoint AS cp ON cp.run_id = e.run_id AND cp.revision = e.revision
                JOIN bifrost_server.workflow_checkpoint AS successor ON successor.run_id = cp.run_id AND successor.revision = cp.revision + 1
                WHERE e.tenant = $1 AND e.work_id = $2 AND wr.service_schema = $3
                  AND wr.active_work_id IS DISTINCT FROM e.work_id AND cp.generation = wr.generation
                  AND cp.node_key IS NOT NULL AND cp.staged_dispatch IS NOT NULL
                ORDER BY e.attempt DESC LIMIT 1
                """;
            await using var history = new NpgsqlCommand(historySql, conn);
            history.Parameters.AddWithValue(tenant);
            history.Parameters.AddWithValue(workId);
            history.Parameters.AddWithValue(serviceSchema);
            await using var reader = await history.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                var staged = JsonSerializer.Deserialize(reader.GetString(3), DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                if (staged is not null)
                {
                    var row = await ReadStoredKernelRunColumnsAsync(reader, 8, cancellationToken);
                    return new ResolvedKernelWork(
                        tenant, string.Empty, workId, staged.InvocationId, await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken),
                        null, null, false, reader.GetInt32(5), row, reader.GetInt32(0), reader.GetString(1),
                        reader.GetString(2), staged, StepEffectScope: await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4),
                        HandoffAt: await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken));
                }
            }
        }

        await using var settledCmd = new NpgsqlCommand(ReadSettledKernelWorkByWorkIdSql, conn);
        settledCmd.Parameters.AddWithValue(tenant);
        settledCmd.Parameters.AddWithValue(serviceSchema);
        settledCmd.Parameters.AddWithValue(workId);

        await using var settledReader = await settledCmd.ExecuteReaderAsync(cancellationToken);
        if (!await settledReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        int settledRev = settledReader.GetInt32(0);
        string settledNode = settledReader.GetString(1);
        string settledStateJson = settledReader.GetString(2);
        string? settledStagedJson = await settledReader.IsDBNullAsync(3, cancellationToken) ? null : settledReader.GetString(3);
        string? settledEffectScope = await settledReader.IsDBNullAsync(4, cancellationToken) ? null : settledReader.GetString(4);
        int settledAttempt = settledReader.GetInt32(5);
        var settledRun = await ReadStoredKernelRunColumnsAsync(settledReader, 6, cancellationToken);
        if (MapTerminalOutcomeKind(settledRun.Status) is not { } terminalOutcome)
        {
            return null;
        }

        var settledStaged = string.IsNullOrWhiteSpace(settledStagedJson)
            ? null
            : JsonSerializer.Deserialize(settledStagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        Guid settledInvId = settledStaged?.InvocationId ?? settledRun.Origin?.FirstInvocationId ?? workId;
        return new ResolvedKernelWork(
            tenant,
            string.Empty,
            workId,
            settledInvId,
            settledRun.StartedAt,
            LeaseId: null,
            LeaseExpiresAt: null,
            HasLiveLease: false,
            Attempt: settledAttempt,
            settledRun,
            settledRev,
            settledNode,
            settledStateJson,
            settledStaged,
            TerminalOutcome: terminalOutcome,
            StepEffectScope: settledEffectScope);
    }

    internal static async ValueTask<ResolvedKernelWork?> TryResolveKernelWorkByInvocationIdAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        Guid invocationId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        string invocationText = invocationId.ToString("D");
        await using (var cmd = new NpgsqlCommand(ReadActiveKernelSlotByInvocationIdSql, conn))
        {
            cmd.Parameters.AddWithValue(tenant);
            cmd.Parameters.AddWithValue(serviceSchema);
            cmd.Parameters.AddWithValue(invocationId);
            cmd.Parameters.AddWithValue(invocationText);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                return await ReadActiveSlotWorkAsync(reader, cancellationToken);
            }
        }

        await using (var qCmd = new NpgsqlCommand(ReadQueuedKernelWorkByInvocationIdSql, conn))
        {
            qCmd.Parameters.AddWithValue(tenant);
            qCmd.Parameters.AddWithValue(serviceSchema);
            qCmd.Parameters.AddWithValue(invocationId);
            qCmd.Parameters.AddWithValue(invocationText);

            await using var qReader = await qCmd.ExecuteReaderAsync(cancellationToken);
            if (await qReader.ReadAsync(cancellationToken))
            {
                string qPool = qReader.GetString(0);
                Guid qInvId = qReader.GetGuid(1);
                DateTimeOffset queuedAt = await qReader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
                short qKind = qReader.GetInt16(3);
                int qAttempt = qReader.GetInt32(4);
                var qRun = await ReadStoredKernelRunColumnsAsync(qReader, 5, cancellationToken);
                var qStaged = string.IsNullOrWhiteSpace(qRun.StagedDispatchJson)
                    ? null
                    : JsonSerializer.Deserialize(qRun.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                Guid stepInvId = qStaged?.InvocationId is { } stInv && stInv != Guid.Empty ? stInv : qInvId;
                Guid stepWorkId = qRun.ActiveWorkId ?? stepInvId;
                return new ResolvedKernelWork(
                    qRun.Tenant,
                    qPool,
                    stepWorkId,
                    stepInvId,
                    queuedAt,
                    LeaseId: null,
                    LeaseExpiresAt: null,
                    HasLiveLease: false,
                    Attempt: qKind == 1 ? Math.Max(0, qAttempt - 1) : 0,
                    qRun,
                    qRun.Revision,
                    qRun.CurrentNode ?? string.Empty,
                    qRun.StateJson,
                    qStaged,
                    TerminalOutcome: null);
            }
        }

        await using var cpCmd = new NpgsqlCommand(ReadCheckpointKernelWorkByInvocationIdSql, conn);
        cpCmd.Parameters.AddWithValue(tenant);
        cpCmd.Parameters.AddWithValue(serviceSchema);
        cpCmd.Parameters.AddWithValue(invocationText);

        await using var cpReader = await cpCmd.ExecuteReaderAsync(cancellationToken);
        if (!await cpReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        int cpRev = cpReader.GetInt32(0);
        string cpNode = cpReader.GetString(1);
        string cpStateJson = cpReader.GetString(2);
        string? cpStagedJson = await cpReader.IsDBNullAsync(3, cancellationToken) ? null : cpReader.GetString(3);
        DateTimeOffset cpRecordedAt = await cpReader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken);
        string? nextStepNode = await cpReader.IsDBNullAsync(5, cancellationToken) ? null : cpReader.GetString(5);
        int? recordedPrevOutcome = await cpReader.IsDBNullAsync(6, cancellationToken) ? null : cpReader.GetInt32(6);
        bool hasLaterStep = nextStepNode is not null;
        string? stopActor = await cpReader.IsDBNullAsync(7, cancellationToken) ? null : cpReader.GetString(7);
        string? stopReason = await cpReader.IsDBNullAsync(8, cancellationToken) ? null : cpReader.GetString(8);
        DateTimeOffset? stopRecordedAt = await cpReader.IsDBNullAsync(9, cancellationToken)
            ? null
            : await cpReader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken);
        string? stopMeta = await cpReader.IsDBNullAsync(10, cancellationToken) ? null : cpReader.GetString(10);
        var runRow2 = await ReadStoredKernelRunColumnsAsync(cpReader, 11, cancellationToken);

        var cpStaged = string.IsNullOrWhiteSpace(cpStagedJson)
            ? null
            : JsonSerializer.Deserialize(cpStagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        Guid resolvedWorkId = runRow2.ActiveWorkId ?? invocationId;
        bool explicitOutcome = recordedPrevOutcome.HasValue || stopMeta is not null;
        AllocationOutcomeKind? cpTerminal = stopMeta is not null
            ? AllocationOutcomeKind.Cancelled
            : recordedPrevOutcome is { } prevOut
                ? (AllocationOutcomeKind)prevOut
                : hasLaterStep
                    ? AllocationOutcomeKind.Succeeded
                    : MapTerminalOutcomeKind(runRow2.Status);
        (string resolvedPool, DateTimeOffset admittedAt2, Guid? metaDec2, int? metaAtt2) = stopMeta is not null
            ? ReadStopMeta(stopMeta, cpRecordedAt)
            : (string.Empty, cpRecordedAt, null, null);
        return new ResolvedKernelWork(
            tenant,
            resolvedPool,
            resolvedWorkId,
            invocationId,
            admittedAt2,
            LeaseId: null,
            LeaseExpiresAt: null,
            HasLiveLease: false,
            Attempt: metaAtt2 ?? 0,
            runRow2,
            cpRev,
            cpNode,
            cpStateJson,
            cpStaged,
            TerminalOutcome: cpTerminal,
            StopActor: stopMeta is not null ? stopActor : null,
            StopReason: stopMeta is not null ? stopReason : null,
            StopRecordedAt: stopMeta is not null ? stopRecordedAt : null,
            NextStepNode: nextStepNode,
            StopDecisionId: metaDec2,
            ExplicitStepOutcome: explicitOutcome);
    }

    internal static async Task<List<ResolvedKernelWork>> SearchKernelWorkAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        DateTimeOffset admittedFrom,
        DateTimeOffset admittedBefore,
        string? scope,
        long? generation,
        string? physicalPool,
        int limit,
        DateTimeOffset? afterAdmittedAt,
        Guid? afterWorkId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        var items = new List<ResolvedKernelWork>();
        await using var cmd = new NpgsqlCommand(SearchKernelSlotsSql, conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(admittedFrom);
        cmd.Parameters.AddWithValue(admittedBefore);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)scope ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = generation is { } g ? g : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)physicalPool ?? DBNull.Value });
        cmd.Parameters.AddWithValue(limit);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.TimestampTz,
            Value = afterAdmittedAt is { } cursorAt ? cursorAt : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Uuid,
            Value = afterWorkId is { } cursorWork ? cursorWork : DBNull.Value,
        });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(await ReadActiveSlotWorkAsync(reader, cancellationToken));
        }

        return items;
    }

    /// <summary>
    /// Stops an in-flight kernel run in one transaction (#533 DR-4): bumps <c>bifrost_allocation.generation</c>,
    /// releases its <c>workflow_slot</c>, marks <c>workflow_run</c> <c>Cancelled</c> with <paramref name="decisionId"/>,
    /// and records the operator audit row.
    /// </summary>
    internal static async Task<(RemoteJobWorkStopStatus Status, DateTimeOffset RecordedAt, long CommittedRevision, string? ExistingActor, string? ExistingReason, KernelAppliedTransitionOutcome? AppliedContinuation)> StopKernelWorkAsync(
        NpgsqlTransaction transaction,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid workId,
        Guid decisionId,
        long expectedRevision,
        string actor,
        string reason,
        DispatchIntent stoppedIntent,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        var conn = transaction.Connection!;

        await using var lockCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.stop_decision_id,
                   COALESCE(s.pool, wq.pool), COALESCE(s.taken_at, wq.queued_at), (s.pool IS NOT NULL),
                   wr.current_effect_scope, wr.run_origin::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'), wr.attempt
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN bifrost_server.workflow_slot AS s
              ON s.tenant = wr.tenant
             AND s.work_id = wr.active_work_id
            LEFT JOIN bifrost_server.workflow_queue AS wq
              ON wq.tenant = wr.tenant
             AND wq.workflow_name = wr.workflow_name
             AND wq.workflow_version = wr.workflow_version
             AND wq.scope = wr.scope
             AND wq.queue_kind = 1
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.service_schema = $5
            FOR NO KEY UPDATE OF wr
            """,
            conn,
            transaction);
        lockCmd.Parameters.AddWithValue(tenant);
        lockCmd.Parameters.AddWithValue(workflowName);
        lockCmd.Parameters.AddWithValue(workflowVersion);
        lockCmd.Parameters.AddWithValue(scope);
        lockCmd.Parameters.AddWithValue(serviceSchema);

        Guid runId;
        long currentGen;
        int currentRev;
        string currentStatus;
        Guid? activeWorkId;
        Guid? existingStopDecision;
        string? pool;
        DateTimeOffset? takenAt;
        bool hasLiveSlot;
        string? currentEffectScope;
        string? runOriginJson;
        string stateJson;
        string loopsJson;
        int currentAttempt;

        await using (var reader = await lockCmd.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (RemoteJobWorkStopStatus.NotFound, default, 0, null, null, null);
            }

            runId = reader.GetGuid(0);
            currentGen = reader.GetInt64(1);
            currentRev = reader.GetInt32(2);
            currentStatus = reader.GetString(3);
            activeWorkId = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
            existingStopDecision = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetGuid(5);
            pool = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
            takenAt = await reader.IsDBNullAsync(7, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken);
            hasLiveSlot = reader.GetBoolean(8);
            currentEffectScope = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9);
            runOriginJson = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10);
            stateJson = reader.GetString(11);
            loopsJson = reader.GetString(12);
            currentAttempt = reader.GetInt32(13);
        }

        await using (var auditCmd = new NpgsqlCommand(
            """
            SELECT oe.actor, oe.reason, oe.recorded_at, oe.revision, oe.target_deployment_id
            FROM bifrost_server.workflow_operator_event AS oe
            WHERE oe.tenant = $1
              AND oe.workflow_name = $2
              AND oe.workflow_version = $3
              AND oe.scope = $4
              AND oe.action = 'WorkStop'
              AND oe.target_node = $5
            ORDER BY oe.event_id DESC
            LIMIT 1
            """,
            conn,
            transaction))
        {
            auditCmd.Parameters.AddWithValue(tenant);
            auditCmd.Parameters.AddWithValue(workflowName);
            auditCmd.Parameters.AddWithValue(workflowVersion);
            auditCmd.Parameters.AddWithValue(scope);
            auditCmd.Parameters.AddWithValue(workId.ToString("N"));
            await using var auditReader = await auditCmd.ExecuteReaderAsync(cancellationToken);
            if (await auditReader.ReadAsync(cancellationToken))
            {
                string? savedActor = await auditReader.IsDBNullAsync(0, cancellationToken) ? null : auditReader.GetString(0);
                string? savedReason = await auditReader.IsDBNullAsync(1, cancellationToken) ? null : auditReader.GetString(1);
                DateTimeOffset savedAt = await auditReader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
                int savedRev = auditReader.GetInt32(3);
                string? savedMeta = await auditReader.IsDBNullAsync(4, cancellationToken) ? null : auditReader.GetString(4);
                var (_, _, parsedDec, _) = ReadStopMeta(savedMeta, savedAt);
                Guid? savedDecision = parsedDec ?? existingStopDecision;

                if (savedDecision != decisionId || expectedRevision != 0)
                {
                    return (RemoteJobWorkStopStatus.Conflict, default, 0, null, null, null);
                }

                return savedActor == actor && savedReason == reason
                    ? (RemoteJobWorkStopStatus.Recorded, savedAt, savedRev, savedActor, savedReason, null)
                    : (RemoteJobWorkStopStatus.Conflict, default, 0, null, null, null);
            }
        }

        if (expectedRevision != 0 ||
            (!string.Equals(currentStatus, "Running", StringComparison.Ordinal) &&
             !string.Equals(currentStatus, "Waiting", StringComparison.Ordinal)) ||
            activeWorkId != workId ||
            pool is null)
        {
            return (RemoteJobWorkStopStatus.Conflict, default, 0, null, null, null);
        }

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(runOriginJson)
            ? null
            : JsonSerializer.Deserialize(runOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? new WorkflowActivationInputs(origin.CapturedAt, origin.FactsJson)
            : new WorkflowActivationInputs(takenAt ?? nowUtc, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        using var stateDoc = JsonDocument.Parse(stateJson);
        JsonElement currentState = stateDoc.RootElement.Clone();
        var currentLoops = string.IsNullOrWhiteSpace(loopsJson) || loopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(loopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        Guid effectGuid = Guid.TryParse(currentEffectScope, out Guid parsedEff) ? parsedEff : Guid.Empty;
        int stoppedAttempt = hasLiveSlot ? Math.Max(0, currentAttempt) : Math.Max(0, currentAttempt - 1);
        var stepPayload = new EmbeddedKernelStepPayload(
            stoppedIntent.Run,
            inputs,
            origin?.IngressActor,
            workClass,
            currentRev,
            currentState,
            currentLoops,
            stoppedIntent,
            effectGuid,
            currentEffectScope ?? string.Empty,
            Attempt: Math.Max(1, stoppedAttempt + 1));

        string canonicalStopReason = hasLiveSlot
            ? "An authorized stop withdrew work before its first worker launch."
            : "An authorized stop withdrew work before its first worker lease.";
        var transition = DurableCoordinator.PlanEmbeddedKernelContinuation(
            activations,
            routes,
            stepPayload,
            workId,
            new AllocationOutcome(AllocationOutcomeKind.Cancelled, Reason: canonicalStopReason),
            result: null,
            nowUtc);

        bool hasContinuation = transition is { NextNode: not null };
        long nextGen = hasContinuation ? currentGen : checked(currentGen + 1);
        if (!hasContinuation)
        {
            await using var bumpGen = new NpgsqlCommand(
                """
                UPDATE bifrost_allocation.generation
                SET generation = $3
                WHERE tenant = $1
                  AND scope = $2
                  AND generation = $4
                """,
                conn,
                transaction);
            bumpGen.Parameters.AddWithValue(tenant);
            bumpGen.Parameters.AddWithValue(scope);
            bumpGen.Parameters.AddWithValue(nextGen);
            bumpGen.Parameters.AddWithValue(currentGen);
            if (await bumpGen.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                return (RemoteJobWorkStopStatus.Conflict, default, 0, null, null, null);
            }
        }

        const string stopSavepoint = "kernel_stop_continuation";
        if (hasContinuation)
        {
            await transaction.SaveAsync(stopSavepoint, cancellationToken);
        }

        if (hasLiveSlot)
        {
            await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v1($1, $2, $3, true)", conn, transaction);
            releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [tenant] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [workId] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [Guid.Empty] });
            _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
        }
        else
        {
            await using var delQueue = new NpgsqlCommand(
                "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4",
                conn,
                transaction);
            delQueue.Parameters.AddWithValue(tenant);
            delQueue.Parameters.AddWithValue(workflowName);
            delQueue.Parameters.AddWithValue(workflowVersion);
            delQueue.Parameters.AddWithValue(scope);
            await delQueue.ExecuteNonQueryAsync(cancellationToken);
        }

        DateTimeOffset effectiveTakenAt = takenAt ?? nowUtc;
        string meta = string.Create(CultureInfo.InvariantCulture, $"{pool}|{effectiveTakenAt:O}|{decisionId:N}|{stoppedAttempt}");

        if (hasContinuation && transition is not null)
        {
            DateTimeOffset contStoppedAt;
            await using (var stampStopCmd = new NpgsqlCommand(
                """
                WITH stamped AS (
                    UPDATE bifrost_server.workflow_run
                    SET status = 'Running',
                        stop_decision_id = $5,
                        active_work_id = NULL,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        attempt = 0,
                        updated_at = clock_timestamp()
                    WHERE tenant = $1
                      AND workflow_name = $2
                      AND workflow_version = $3
                      AND scope = $4
                    RETURNING updated_at
                ),
                ev AS (
                    INSERT INTO bifrost_server.workflow_operator_event
                        (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision, target_node, target_deployment_id, recorded_at)
                    SELECT $1, $2, $3, $4, 'WorkStop', $6, $7, $8, $9, $10, $11, $12, s.updated_at
                    FROM stamped AS s
                )
                SELECT updated_at FROM stamped
                """,
                conn,
                transaction))
            {
                stampStopCmd.Parameters.AddWithValue(tenant);
                stampStopCmd.Parameters.AddWithValue(workflowName);
                stampStopCmd.Parameters.AddWithValue(workflowVersion);
                stampStopCmd.Parameters.AddWithValue(scope);
                stampStopCmd.Parameters.AddWithValue(decisionId);
                stampStopCmd.Parameters.AddWithValue(actor);
                stampStopCmd.Parameters.AddWithValue(reason);
                stampStopCmd.Parameters.AddWithValue(currentGen);
                stampStopCmd.Parameters.AddWithValue(nextGen);
                stampStopCmd.Parameters.AddWithValue(currentRev);
                stampStopCmd.Parameters.AddWithValue(workId.ToString("N"));
                stampStopCmd.Parameters.AddWithValue(meta);
                contStoppedAt = await stampStopCmd.ExecuteScalarAsync(cancellationToken) switch
                {
                    DateTimeOffset dto => dto,
                    DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                    _ => nowUtc,
                };
            }

            string depId = stoppedIntent.Run.ActivationId ?? activations.Current.Manifest.Identity;
            var kernelRun = new Kernel.WorkflowKernel.Run(workflowName, workflowVersion, scope, depId, stoppedIntent.Run.GraphDigest, currentGen);
            var appliedCont = await ApplyResolvedKernelTransitionInTxAsync(
                conn,
                transaction,
                serviceSchema,
                pool,
                tenant,
                kernelRun,
                currentRev,
                Guid.Empty,
                Guid.Empty,
                runOriginJson,
                transition,
                activations,
                routes,
                contStoppedAt,
                cancellationToken,
                emissionContext);
            if (!appliedCont.Applied)
            {
                await transaction.RollbackAsync(stopSavepoint, CancellationToken.None);
                await transaction.ReleaseAsync(stopSavepoint, CancellationToken.None);
                return (RemoteJobWorkStopStatus.Conflict, default, 0, null, null, null);
            }

            await transaction.ReleaseAsync(stopSavepoint, cancellationToken);
            return (RemoteJobWorkStopStatus.Recorded, contStoppedAt, currentRev, actor, reason, appliedCont);
        }

        string nextStatus = transition?.Status ?? "Cancelled";
        string nextStateJson = transition?.StateJson ?? stateJson;
        string nextLoopsJson = transition?.LoopsJson ?? loopsJson;
        string? nextStagedJson = !string.IsNullOrEmpty(transition?.StagedJson) ? transition!.StagedJson : null;
        int nextRev = currentRev + 1;

        DateTimeOffset stoppedAt;
        await using (var stopRunCmd = new NpgsqlCommand(
            """
            WITH closed AS (
                UPDATE bifrost_server.workflow_run
                SET revision = $13,
                    status = $14,
                    stop_decision_id = $5,
                    current_node = NULL,
                    current_effect_scope = NULL,
                    staged_dispatch = $15::jsonb,
                    active_work_id = active_work_id,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    attempt = $19,
                    updated_at = clock_timestamp()
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                RETURNING updated_at
            ),
            cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT $16, $13, $8, NULL, NULL, $17::jsonb, $18::jsonb, $15::jsonb, c.updated_at
                FROM closed AS c
            ),
            ev AS (
                INSERT INTO bifrost_server.workflow_operator_event
                    (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision, target_node, target_deployment_id, recorded_at)
                SELECT $1, $2, $3, $4, 'WorkStop', $6, $7, $8, $9, $10, $11, $12, c.updated_at
                FROM closed AS c
            )
            SELECT updated_at FROM closed
            """,
            conn,
            transaction))
        {
            stopRunCmd.Parameters.AddWithValue(tenant);
            stopRunCmd.Parameters.AddWithValue(workflowName);
            stopRunCmd.Parameters.AddWithValue(workflowVersion);
            stopRunCmd.Parameters.AddWithValue(scope);
            stopRunCmd.Parameters.AddWithValue(decisionId);
            stopRunCmd.Parameters.AddWithValue(actor);
            stopRunCmd.Parameters.AddWithValue(reason);
            stopRunCmd.Parameters.AddWithValue(currentGen);
            stopRunCmd.Parameters.AddWithValue(nextGen);
            stopRunCmd.Parameters.AddWithValue(currentRev);
            stopRunCmd.Parameters.AddWithValue(workId.ToString("N"));
            stopRunCmd.Parameters.AddWithValue(meta);
            stopRunCmd.Parameters.AddWithValue(nextRev);
            stopRunCmd.Parameters.AddWithValue(nextStatus);
            stopRunCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)nextStagedJson ?? DBNull.Value });
            stopRunCmd.Parameters.AddWithValue(runId);
            stopRunCmd.Parameters.AddWithValue(nextStateJson);
            stopRunCmd.Parameters.AddWithValue(nextLoopsJson);
            stopRunCmd.Parameters.AddWithValue(stoppedAttempt);
            stoppedAt = await stopRunCmd.ExecuteScalarAsync(cancellationToken) switch
            {
                DateTimeOffset dto => dto,
                DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                _ => nowUtc,
            };
        }

        if (transition?.TerminalEndNode is { } terminalEndNode)
        {
            await StageKernelTerminalEmissionIfNeededInTxAsync(
                conn,
                transaction,
                serviceSchema,
                transition.RunIdentity,
                runOriginJson,
                nextRev,
                transition.StateElement,
                transition.LoopIterations,
                terminalEndNode,
                transition.TerminalApproval,
                transition.TerminalApprovalGrant,
                transition.TerminalDispatch,
                transition.TerminalChildCall,
                activations,
                stoppedAt,
                emissionContext,
                cancellationToken);
        }

        List<KernelPoolNotification>? cascaded = null;
        if (IsCascadingChildOrForkArmScope(scope))
        {
            string depId = stoppedIntent.Run.ActivationId ?? activations.Current.Manifest.Identity;
            var kernelRun = new Kernel.WorkflowKernel.Run(workflowName, workflowVersion, scope, depId, stoppedIntent.Run.GraphDigest, currentGen);
            cascaded = await CascadeTerminalChildOrForkArmInTxAsync(
                conn,
                transaction,
                serviceSchema,
                pool,
                tenant,
                kernelRun,
                nextStatus,
                nextStateJson,
                activations,
                routes,
                stoppedAt,
                cancellationToken,
                emissionContext);
        }

        KernelAppliedTransitionOutcome? terminalOutcomeNotify = cascaded is { Count: > 0 }
            ? new KernelAppliedTransitionOutcome(true, null, null, null, false, cascaded)
            : null;
        return (RemoteJobWorkStopStatus.Recorded, stoppedAt, currentRev, actor, reason, terminalOutcomeNotify);
    }

    /// <summary>
    /// Closes any prior-generation kernel run in <paramref name="scope"/> and releases its slot or queue entry inside
    /// the same transaction that advanced <c>bifrost_allocation.generation</c> (#533 DR-4, DR-9).
    /// </summary>
    internal static async Task SupersedeKernelRunsInScopeAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string tenant,
        string scope,
        long newGeneration,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        var conn = transaction.Connection!;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return;
        }

        var slotTenants = new List<string>();
        var slotWorkIds = new List<Guid>();
        var slotLeaseIds = new List<Guid>();

        await using (var findSlots = new NpgsqlCommand(
            """
            SELECT s.tenant, s.work_id
            FROM bifrost_server.workflow_slot AS s
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = s.tenant
             AND wr.workflow_name = s.workflow_name
             AND wr.workflow_version = s.workflow_version
             AND wr.scope = s.scope
            WHERE wr.tenant = $1
              AND wr.scope = $2
              AND wr.service_schema = $3
              AND wr.generation < $4
            """,
            conn,
            transaction))
        {
            findSlots.Parameters.AddWithValue(tenant);
            findSlots.Parameters.AddWithValue(scope);
            findSlots.Parameters.AddWithValue(serviceSchema);
            findSlots.Parameters.AddWithValue(newGeneration);

            await using var reader = await findSlots.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                slotTenants.Add(reader.GetString(0));
                slotWorkIds.Add(reader.GetGuid(1));
                slotLeaseIds.Add(Guid.Empty);
            }
        }

        if (slotWorkIds.Count > 0)
        {
            await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v1($1, $2, $3, true)", conn, transaction);
            releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [.. slotTenants] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [.. slotWorkIds] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [.. slotLeaseIds] });
            _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
        }

        await using (var deleteQueue = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_queue AS wq
            USING bifrost_server.workflow_run AS wr
            WHERE wq.tenant = wr.tenant
              AND wq.workflow_name = wr.workflow_name
              AND wq.workflow_version = wr.workflow_version
              AND wq.scope = wr.scope
              AND wr.tenant = $1
              AND wr.scope = $2
              AND wr.service_schema = $3
              AND wr.generation < $4
            """,
            conn,
            transaction))
        {
            deleteQueue.Parameters.AddWithValue(tenant);
            deleteQueue.Parameters.AddWithValue(scope);
            deleteQueue.Parameters.AddWithValue(serviceSchema);
            deleteQueue.Parameters.AddWithValue(newGeneration);
            await deleteQueue.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var closeRuns = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = CASE WHEN status IN ('Running', 'Waiting', 'Paused') THEN 'Superseded' ELSE status END,
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND scope = $2
              AND service_schema = $3
              AND generation < $4
              AND status IN ('Running', 'Waiting', 'Paused')
            """,
            conn,
            transaction);
        closeRuns.Parameters.AddWithValue(tenant);
        closeRuns.Parameters.AddWithValue(scope);
        closeRuns.Parameters.AddWithValue(serviceSchema);
        closeRuns.Parameters.AddWithValue(newGeneration);
        await closeRuns.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static AllocationOutcomeKind? MapTerminalOutcomeKind(string status) => status switch
    {
        "Succeeded" => AllocationOutcomeKind.Succeeded,
        "Failed" => AllocationOutcomeKind.Failed,
        "Cancelled" or "Stopped" => AllocationOutcomeKind.Cancelled,
        "Superseded" => AllocationOutcomeKind.Superseded,
        "ReviewRequired" => AllocationOutcomeKind.ReviewRequired,
        _ => null,
    };

    internal static EdgeKind? MapTerminalStatus(string status) => status switch
    {
        "Succeeded" => EdgeKind.Success,
        "Failed" => EdgeKind.Failure,
        "Cancelled" or "Stopped" => EdgeKind.Cancelled,
        "Superseded" => EdgeKind.Superseded,
        "ReviewRequired" => EdgeKind.ReviewRequired,
        "TimedOut" => EdgeKind.TimedOut,
        "Rejected" => EdgeKind.Rejected,
        _ => null,
    };

    internal static WorkflowRunDocument ToRunDocumentSnapshot(StoredKernelRunRow row)
    {
        var runIdentity = new WorkflowRunIdentity(
            row.Tenant,
            row.Scope,
            row.Generation,
            new VersionedKey(row.WorkflowName, row.WorkflowVersion),
            row.GraphDigest)
        {
            ActivationId = row.ActivationId,
        };
        var inputs = row.Origin is { } origin
            ? new WorkflowActivationInputs(origin.CapturedAt, origin.FactsJson)
            : new WorkflowActivationInputs(row.StartedAt, "{}");
        using var stateDoc = JsonDocument.Parse(row.StateJson);
        JsonElement state = stateDoc.RootElement.Clone();
        var loops = string.IsNullOrWhiteSpace(row.LoopsJson) || row.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(row.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        var staged = string.IsNullOrWhiteSpace(row.StagedDispatchJson)
            ? null
            : JsonSerializer.Deserialize(row.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

        WorkflowWorkClass? workClass = row.Origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        WorkflowProducerOrigin? producerOrigin = row.OperationKey is { Length: > 0 } opKey && row.Origin?.StateSchema is { Length: > 0 } stateSchema
            ? new WorkflowProducerOrigin(opKey, stateSchema)
            : null;

        Guid? stagedInvId = staged?.InvocationId is { } stInv && stInv != Guid.Empty ? stInv : null;
        WorkflowRollbackState? rollbackState = staged?.RollbackId is { } rbId
            ? new WorkflowRollbackState(
                rbId,
                staged.RollbackReason ?? string.Empty,
                staged.RollbackActor,
                staged.RollbackFinalOutcome switch
                {
                    "Failed" or "Failure" => EdgeKind.Failure,
                    "Superseded" => EdgeKind.Superseded,
                    _ => EdgeKind.Cancelled,
                },
                staged.QuiescingForkId,
                staged.CompensationStepOrd,
                row.CurrentNode is not null && staged.CompensationStepOrd.HasValue ? stagedInvId : null,
                staged.CompensationAttempt ?? 0,
                staged.RollbackCompleted)
            : null;

        return new WorkflowRunDocument(
            row.RunId,
            runIdentity,
            inputs,
            string.Empty,
            row.InitialStateJson,
            state,
            row.Revision,
            row.Origin?.FirstInvocationId,
            row.CurrentNode is not null ? stagedInvId : null,
            row.CurrentNode,
            row.CurrentNode is not null ? staged?.CursorId : null,
            loops)
        {
            IngressActor = row.Origin?.IngressActor,
            ProducerOrigin = producerOrigin,
            WorkClass = workClass,
            TerminalOutcome = MapTerminalStatus(row.Status),
            LastTerminalInvocation = MapTerminalStatus(row.Status) is not null ? stagedInvId ?? row.Origin?.FirstInvocationId ?? row.RunId : null,
            Rollback = rollbackState,
        };
    }

    private static WorkflowInspectedRun MapInspectedRun(StoredKernelRunRow row)
    {
        string[] visited = string.IsNullOrWhiteSpace(row.VisitedNodesJson)
            ? []
            : JsonSerializer.Deserialize(row.VisitedNodesJson, DurableDefaultJsonContext.Default.StringArray) ?? [];
        var startedAt = row.Origin?.CapturedAt ?? row.StartedAt;
        return new WorkflowInspectedRun(
            RunId: row.RunId,
            Workflow: new VersionedKey(row.WorkflowName, row.WorkflowVersion),
            Tenant: row.Tenant,
            Scope: row.Scope,
            Generation: row.Generation,
            NextNode: row.CurrentNode,
            TerminalOutcome: MapTerminalStatus(row.Status),
            StartedAt: startedAt,
            UpdatedAt: row.UpdatedAt,
            VisitedNodes: visited);
    }

    private static async ValueTask<ResolvedKernelWork> ReadActiveSlotWorkAsync(
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        string pool = reader.GetString(0);
        Guid workId = reader.GetGuid(1);
        Guid slotInvId = reader.GetGuid(2);
        DateTimeOffset takenAt = await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
        Guid? leaseId = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
        DateTimeOffset? leaseExpiresAt = await reader.IsDBNullAsync(5, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken);
        bool liveLease = reader.GetBoolean(6);
        int attempt = reader.GetInt32(7);
        var runRow = await ReadStoredKernelRunColumnsAsync(reader, 8, cancellationToken);
        var staged = string.IsNullOrWhiteSpace(runRow.StagedDispatchJson)
            ? null
            : JsonSerializer.Deserialize(runRow.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        Guid stepInvId = staged?.InvocationId ?? slotInvId;

        return new ResolvedKernelWork(
            runRow.Tenant,
            pool,
            workId,
            stepInvId,
            takenAt,
            leaseId,
            leaseExpiresAt,
            liveLease,
            attempt,
            runRow,
            runRow.Revision,
            runRow.CurrentNode ?? string.Empty,
            runRow.StateJson,
            staged);
    }

    private static async ValueTask<StoredKernelRunRow> ReadStoredKernelRunColumnsAsync(
        NpgsqlDataReader reader,
        int offset,
        CancellationToken cancellationToken)
    {
        Guid runId = reader.GetGuid(offset + 0);
        string rowTenant = reader.GetString(offset + 1);
        string rowWfName = reader.GetString(offset + 2);
        int rowWfVer = reader.GetInt32(offset + 3);
        string rowScope = reader.GetString(offset + 4);
        string activationId = reader.GetString(offset + 5);
        string graphDigest = reader.GetString(offset + 6);
        long generation = reader.GetInt64(offset + 7);
        int revision = reader.GetInt32(offset + 8);
        string status = reader.GetString(offset + 9);
        string? currentNode = await reader.IsDBNullAsync(offset + 10, cancellationToken) ? null : reader.GetString(offset + 10);
        string stateJson = reader.GetString(offset + 11);
        string initialStateJson = reader.GetString(offset + 12);
        string loopsJson = reader.GetString(offset + 13);
        string visitedJson = reader.GetString(offset + 14);
        string? operationKey = await reader.IsDBNullAsync(offset + 15, cancellationToken) ? null : reader.GetString(offset + 15);
        string? effectScope = await reader.IsDBNullAsync(offset + 16, cancellationToken) ? null : reader.GetString(offset + 16);
        string? stagedJson = await reader.IsDBNullAsync(offset + 17, cancellationToken) ? null : reader.GetString(offset + 17);
        Guid? activeWorkId = await reader.IsDBNullAsync(offset + 18, cancellationToken) ? null : reader.GetGuid(offset + 18);
        DateTimeOffset startedAt = await reader.GetFieldValueAsync<DateTimeOffset>(offset + 19, cancellationToken);
        DateTimeOffset updatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(offset + 20, cancellationToken);
        string serviceSchema = reader.GetString(offset + 21);
        string? originJson = await reader.IsDBNullAsync(offset + 22, cancellationToken) ? null : reader.GetString(offset + 22);
        Guid? stopDecisionId = await reader.IsDBNullAsync(offset + 23, cancellationToken) ? null : reader.GetGuid(offset + 23);

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(originJson)
            ? null
            : JsonSerializer.Deserialize(originJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);

        return new StoredKernelRunRow(
            runId,
            rowTenant,
            rowWfName,
            rowWfVer,
            rowScope,
            activationId,
            graphDigest,
            generation,
            revision,
            status,
            currentNode,
            stateJson,
            initialStateJson,
            loopsJson,
            visitedJson,
            operationKey,
            effectScope,
            stagedJson,
            activeWorkId,
            startedAt,
            updatedAt,
            serviceSchema,
            origin,
            stopDecisionId);
    }
}
