// =============================================================================
// <copyright file="PostgresWorkflowInspectionSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using Bifrost.Services;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// PostgreSQL and Marten implementation of <see cref="IWorkflowInspectionSource"/> for durable workflow hosts.
/// </summary>
internal sealed class PostgresWorkflowInspectionSource(
    IDocumentStore documents,
    NpgsqlDataSource dataSource,
    IServiceScopeFactory scopes) : IWorkflowInspectionSource
{
    private const string PoolSlicesSql = """
        SELECT
            i.pool,
            i.tenant,
            COALESCE(i.fairness_key, '(unkeyed)') AS fairness_key,
            COUNT(*) FILTER (WHERE i.work_id IS NOT NULL AND i.outcome_kind IS NULL AND i.lease_id IS NOT NULL AND i.lease_expires_at > clock_timestamp())::integer AS active_count,
            COUNT(*) FILTER (WHERE i.outcome_kind IS NULL AND (
                (i.work_id IS NOT NULL AND (i.lease_id IS NULL OR i.lease_expires_at <= clock_timestamp()))
                OR (i.work_id IS NULL AND q.invocation_id IS NOT NULL)))::integer AS pending_count,
            COUNT(*) FILTER (WHERE i.outcome_kind = 1)::bigint AS completed_count,
            COUNT(*) FILTER (WHERE i.outcome_kind IN (2, 4, 5))::bigint AS failed_count
        FROM bifrost_allocation.intent i
        LEFT JOIN bifrost_allocation.workflow_pending q ON q.tenant = i.tenant AND q.invocation_id = i.invocation_id
        WHERE i.pruned_at IS NULL
        GROUP BY i.pool, i.tenant, COALESCE(i.fairness_key, '(unkeyed)')
        ORDER BY i.pool, i.tenant, COALESCE(i.fairness_key, '(unkeyed)');
        """;

    private const string PoolConfigSql = """
        SELECT
            p.pool,
            p.workflow_capacity,
            p.workflow_tenant_capacity,
            p.relaxed_stripes
        FROM bifrost_allocation.pool p;
        """;

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsAsync(
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRuns);
        await using var session = documents.QuerySession();

        var openRuns = await session.Query<WorkflowRunDocument>()
            .Where(doc => doc.Run.Workflow.Name == workflow.Name && doc.Run.Workflow.Version == workflow.Version
                && doc.TerminalOutcome == null)
            .ToListAsync(cancellationToken);
        var closedRuns = openRuns.Count >= maxRuns
            ? []
            : await session.Query<WorkflowRunDocument>()
                .Where(doc => doc.Run.Workflow.Name == workflow.Name && doc.Run.Workflow.Version == workflow.Version
                    && doc.TerminalOutcome != null)
                .OrderByDescending(doc => doc.Inputs.CapturedAt)
                .Take(maxRuns - openRuns.Count)
                .ToListAsync(cancellationToken);
        List<WorkflowRunDocument> runDocs = [.. openRuns, .. closedRuns];
        await WorkflowActivationStore.OverlayOpenRunCursorsAsync(
            dataSource,
            documents.Options.DatabaseSchemaName,
            runDocs,
            cancellationToken);

        var runIds = runDocs.Select(doc => doc.Id).ToArray();
        var historyDocs = runIds.Length == 0
            ? []
            : await session.Query<WorkflowHistoryDocument>()
                .Where(doc => doc.RunId.In(runIds))
                .ToListAsync(cancellationToken);

        var historyByRun = historyDocs
            .GroupBy(doc => doc.RunId)
            .ToDictionary(
                group => group.Key,
                group => group.OrderBy(item => item.Entry.Sequence).Select(item => item.Entry).ToArray());

        var results = new List<WorkflowInspectedRun>(runDocs.Count);
        foreach (var doc in runDocs)
        {
            historyByRun.TryGetValue(doc.Id, out var entries);
            var visited = BuildVisitedNodes(doc, entries);
            var startedAt = doc.Inputs.CapturedAt;
            var updatedAt = entries is { Length: > 0 } ? entries[^1].OccurredAt : startedAt;

            results.Add(new WorkflowInspectedRun(
                RunId: doc.Id,
                Workflow: doc.Run.Workflow,
                Tenant: doc.Run.Tenant,
                Scope: doc.Run.Scope,
                Generation: doc.Run.Generation,
                NextNode: doc.NextNode,
                TerminalOutcome: doc.TerminalOutcome,
                StartedAt: startedAt,
                UpdatedAt: updatedAt,
                VisitedNodes: visited));
        }

        return results;
    }

    /// <inheritdoc/>
    public async ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(
        CancellationToken cancellationToken = default)
    {
        var configs = new Dictionary<string, WorkflowInspectedPoolConfig>(StringComparer.Ordinal);
        var slices = new List<WorkflowInspectedPoolSlice>();

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var configCommand = new NpgsqlCommand(PoolConfigSql, connection))
        await using (var reader = await configCommand.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                string poolName = reader.GetString(0);
                int? cap = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetInt32(1);
                int? tenantCap = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetInt32(2);
                int stripes = reader.GetInt32(3);
                configs[poolName] = new WorkflowInspectedPoolConfig(cap, tenantCap, stripes);
            }
        }

        await using (var sliceCommand = new NpgsqlCommand(PoolSlicesSql, connection))
        await using (var reader = await sliceCommand.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                slices.Add(new WorkflowInspectedPoolSlice(
                    PoolKey: reader.GetString(0),
                    Tenant: reader.GetString(1),
                    FairnessKey: reader.GetString(2),
                    Active: reader.GetInt32(3),
                    Pending: reader.GetInt32(4),
                    Completed: reader.GetInt64(5),
                    Failed: reader.GetInt64(6)));
            }
        }

        return new WorkflowInspectedPoolStore(configs, slices);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsAsync(
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxApprovals);
        await using var session = documents.QuerySession();
        var docs = includeResolved
            ? await session.Query<WorkflowApprovalDocument>()
                .OrderByDescending(doc => doc.OpenedAt)
                .Take(maxApprovals)
                .ToListAsync(cancellationToken)
            : await session.Query<WorkflowApprovalDocument>()
                .Where(doc => doc.Outcome == null)
                .OrderByDescending(doc => doc.OpenedAt)
                .Take(maxApprovals)
                .ToListAsync(cancellationToken);

        return docs.Select(MapApproval).ToArray();
    }

    /// <inheritdoc/>
    public async ValueTask<WorkflowInspectedApproval?> FindApprovalAsync(
        Guid cursorId,
        CancellationToken cancellationToken = default)
    {
        if (cursorId == Guid.Empty)
        {
            return null;
        }

        await using var session = documents.QuerySession();
        var doc = await session.LoadAsync<WorkflowApprovalDocument>(cursorId, cancellationToken);
        return doc is null ? null : MapApproval(doc);
    }

    /// <inheritdoc/>
    public async ValueTask<WorkflowInspectedApproval?> DecideApprovalAsync(
        Guid cursorId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken = default)
    {
        await using var session = documents.QuerySession();
        var doc = await session.LoadAsync<WorkflowApprovalDocument>(cursorId, cancellationToken);
        if (doc is null)
        {
            return null;
        }

        await using var scope = scopes.CreateAsyncScope();
        var coordinator = scope.ServiceProvider.GetService<DurableCoordinator>();
        if (coordinator is null)
        {
            return null;
        }

        var result = await coordinator.DecideApprovalAsync(
            doc.Run,
            cursorId,
            new WorkflowApprovalDecision(decisionId, actor, approved, grants),
            cancellationToken);

        return result.Receipt is { } committed ? MapApproval(committed) : null;
    }

    private static WorkflowInspectedApproval MapApproval(WorkflowApprovalDocument doc)
    {
        string status = doc.Outcome switch
        {
            null => "Pending",
            DurableApprovalOutcome.Approved => "Approved",
            DurableApprovalOutcome.Rejected => "Rejected",
            DurableApprovalOutcome.TimedOut => "TimedOut",
            _ => "Pending",
        };

        return new WorkflowInspectedApproval(
            CursorId: doc.Id,
            RunId: WorkflowRunDocument.Key(doc.Run),
            Workflow: doc.Run.Workflow,
            NodeKey: doc.Node,
            Tenant: doc.Run.Tenant,
            Scope: doc.Run.Scope,
            Generation: doc.Run.Generation,
            OpenedAt: doc.OpenedAt,
            Status: status,
            DecisionId: doc.DecisionId,
            Actor: doc.Actor,
            DecidedAt: doc.DecidedAt);
    }

    private static IReadOnlyList<string> BuildVisitedNodes(WorkflowRunDocument doc, WorkflowHistoryEntry[]? entries)
    {
        var visited = new List<string>();
        if (entries is { Length: > 0 })
        {
            foreach (var entry in entries)
            {
                if (!string.IsNullOrWhiteSpace(entry.Node) &&
                    (visited.Count == 0 || !StringComparer.Ordinal.Equals(visited[^1], entry.Node)))
                {
                    visited.Add(entry.Node);
                }
            }
        }

        if (doc.NextNode is not null &&
            (visited.Count == 0 || !StringComparer.Ordinal.Equals(visited[^1], doc.NextNode)))
        {
            visited.Add(doc.NextNode);
        }

        return visited;
    }
}
