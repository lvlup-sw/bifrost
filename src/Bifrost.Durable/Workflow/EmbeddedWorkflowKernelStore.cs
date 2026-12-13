// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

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

/// <summary>
/// Shared SQL queries over <c>bifrost_server.workflow_run</c> and <c>bifrost_server.workflow_checkpoint</c> for
/// embedded duplicate-start coexistence (#533 DR-9), lifecycle inspection, and differential verification.
/// </summary>
internal static class EmbeddedWorkflowKernelStore
{
    private static readonly ConditionalWeakTable<NpgsqlDataSource, StrongBox<int>> SchemaPresenceCache = new();

    private const string ReadKernelRunByKeySql = """
        SELECT wr.run_id,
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
               wr.state_envelope::text,
               COALESCE(
                   (SELECT wc.state_envelope::text
                    FROM bifrost_server.workflow_checkpoint AS wc
                    WHERE wc.tenant = wr.tenant
                      AND wc.workflow_name = wr.workflow_name
                      AND wc.workflow_version = wr.workflow_version
                      AND wc.scope = wr.scope
                      AND wc.revision = 1),
                   wr.state_envelope::text),
               wr.loop_iterations::text,
               wr.visited_nodes::text,
               wr.operation_key,
               wr.current_effect_scope,
               wr.staged_dispatch::text,
               wr.active_work_id,
               wr.started_at,
               wr.updated_at,
               wr.service_schema,
               wr.run_origin::text,
               wr.stop_decision_id
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope = $4
        """;

    private const string HasAnyKernelRunInScopeSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.scope = $2)
        """;

    private const string ReadKernelCheckpointsSql = """
        SELECT wc.revision,
               wc.generation,
               wc.node_key,
               wc.effect_scope,
               wc.state_envelope::text,
               wc.loop_iterations::text,
               wc.staged_dispatch::text,
               wc.recorded_at
        FROM bifrost_server.workflow_checkpoint AS wc
        WHERE wc.tenant = $1
          AND wc.workflow_name = $2
          AND wc.workflow_version = $3
          AND wc.scope = $4
        ORDER BY wc.revision ASC
        """;

    internal static void MarkWorkflowSchemaReady(NpgsqlDataSource dataSource)
    {
        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        Volatile.Write(ref state.Value, 1);
    }

    internal static async ValueTask<bool> IsWorkflowSchemaPresentAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        if (Volatile.Read(ref state.Value) == 1)
        {
            return true;
        }

        await using var cmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_run') IS NOT NULL", connection, transaction);
        bool exists = await cmd.ExecuteScalarAsync(cancellationToken) is true;
        if (exists)
        {
            Volatile.Write(ref state.Value, 1);
        }

        return exists;
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunAsync(
        NpgsqlDataSource dataSource,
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

        Guid runId = reader.GetGuid(0);
        string rowTenant = reader.GetString(1);
        string rowWfName = reader.GetString(2);
        int rowWfVer = reader.GetInt32(3);
        string rowScope = reader.GetString(4);
        string activationId = reader.GetString(5);
        string graphDigest = reader.GetString(6);
        long generation = reader.GetInt64(7);
        int revision = reader.GetInt32(8);
        string status = reader.GetString(9);
        string? currentNode = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10);
        string stateJson = reader.GetString(11);
        string initialStateJson = reader.GetString(12);
        string loopsJson = reader.GetString(13);
        string visitedJson = reader.GetString(14);
        string? operationKey = await reader.IsDBNullAsync(15, cancellationToken) ? null : reader.GetString(15);
        string? effectScope = await reader.IsDBNullAsync(16, cancellationToken) ? null : reader.GetString(16);
        string? stagedJson = await reader.IsDBNullAsync(17, cancellationToken) ? null : reader.GetString(17);
        Guid? activeWorkId = await reader.IsDBNullAsync(18, cancellationToken) ? null : reader.GetGuid(18);
        DateTimeOffset startedAt = await reader.GetFieldValueAsync<DateTimeOffset>(19, cancellationToken);
        DateTimeOffset updatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(20, cancellationToken);
        string serviceSchema = reader.GetString(21);
        string? originJson = await reader.IsDBNullAsync(22, cancellationToken) ? null : reader.GetString(22);
        Guid? stopDecisionId = await reader.IsDBNullAsync(23, cancellationToken) ? null : reader.GetGuid(23);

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

    internal static async ValueTask<bool> HasAnyKernelRunInScopeAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string tenant,
        string scope,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connection, transaction, cancellationToken))
        {
            return false;
        }

        await using var cmd = new NpgsqlCommand(HasAnyKernelRunInScopeSql, connection, transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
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

        var rows = new List<StoredKernelCheckpointRow>();
        await using var cmd = new NpgsqlCommand(ReadKernelCheckpointsSql, conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);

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

    internal static EdgeKind? MapTerminalStatus(string status) => status switch
    {
        "Succeeded" => EdgeKind.Success,
        "Failed" => EdgeKind.Failure,
        "Cancelled" or "Stopped" => EdgeKind.Cancelled,
        "Superseded" => EdgeKind.Superseded,
        "ReviewRequired" => EdgeKind.ReviewRequired,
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

        return new WorkflowRunDocument(
            row.RunId,
            runIdentity,
            inputs,
            string.Empty,
            row.InitialStateJson,
            state,
            row.Revision,
            row.Origin?.FirstInvocationId,
            staged?.InvocationId,
            row.CurrentNode,
            staged?.CursorId,
            loops)
        {
            IngressActor = row.Origin?.IngressActor,
            ProducerOrigin = producerOrigin,
            WorkClass = workClass,
            TerminalOutcome = MapTerminalStatus(row.Status),
            LastTerminalInvocation = MapTerminalStatus(row.Status) is not null ? (staged?.InvocationId ?? row.Origin?.FirstInvocationId ?? row.RunId) : null,
        };
    }
}
