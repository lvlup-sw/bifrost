// =============================================================================
// <copyright file="PostgresWorkflowInspectionSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// PostgreSQL implementation of <see cref="IWorkflowInspectionSource"/> for durable workflow hosts.
/// </summary>
internal sealed class PostgresWorkflowInspectionSource(
    VisitAndResultStore documents,
    NpgsqlDataSource dataSource,
    IServiceScopeFactory scopes) : IWorkflowInspectionSource
{
    private const string PoolSlicesSql = """
        WITH slices AS (
            SELECT
                ow.pool,
                ow.tenant,
                COALESCE(ow.fairness_key, '(unkeyed)') AS fairness_key,
                CASE WHEN i.lease_id IS NOT NULL AND i.lease_expires_at > statement_timestamp() THEN 1 ELSE 0 END AS active_cnt,
                CASE WHEN i.lease_id IS NULL OR i.lease_expires_at <= statement_timestamp() THEN 1 ELSE 0 END AS pending_cnt,
                0::bigint AS completed_cnt,
                0::bigint AS failed_cnt
            FROM bifrost_allocation.open_work ow
            JOIN bifrost_allocation.intent i ON i.tenant = ow.tenant AND i.invocation_id = ow.invocation_id
            WHERE i.outcome_kind IS NULL AND i.pruned_at IS NULL
            UNION ALL
            SELECT
                sw.pool,
                sw.tenant,
                COALESCE(i.fairness_key, '(unkeyed)') AS fairness_key,
                CASE WHEN i.lease_id IS NOT NULL AND i.lease_expires_at > statement_timestamp() THEN 1 ELSE 0 END AS active_cnt,
                CASE WHEN i.lease_id IS NULL OR i.lease_expires_at <= statement_timestamp() THEN 1 ELSE 0 END AS pending_cnt,
                0::bigint AS completed_cnt,
                0::bigint AS failed_cnt
            FROM bifrost_allocation.shard_held_work sw
            JOIN bifrost_allocation.intent i ON i.tenant = sw.tenant AND i.invocation_id = sw.invocation_id
            WHERE i.outcome_kind IS NULL AND i.pruned_at IS NULL
            UNION ALL
            SELECT
                active_pta.pool,
                active_pta.tenant,
                '(unkeyed)' AS fairness_key,
                CASE WHEN i.lease_id IS NOT NULL AND i.lease_expires_at > statement_timestamp() THEN 1 ELSE 0 END AS active_cnt,
                CASE WHEN i.lease_id IS NULL OR i.lease_expires_at <= statement_timestamp() THEN 1 ELSE 0 END AS pending_cnt,
                0::bigint AS completed_cnt,
                0::bigint AS failed_cnt
            FROM (
                SELECT pta.pool, pta.tenant
                FROM bifrost_allocation.pool_tenant_active pta
                WHERE pta.active_count > 0
                OFFSET 0
            ) active_pta
            CROSS JOIN LATERAL (
                SELECT i.lease_id, i.lease_expires_at
                FROM bifrost_allocation.intent i
                WHERE i.tenant = active_pta.tenant AND i.pool = active_pta.pool
                  AND i.work_id IS NOT NULL AND i.pruned_at IS NULL AND i.outcome_kind IS NULL
                  AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL
            ) i
            UNION ALL
            SELECT
                q.pool,
                q.tenant,
                CASE WHEN q.dispatch_key = '' THEN '(unkeyed)' ELSE q.dispatch_key END AS fairness_key,
                0 AS active_cnt,
                1 AS pending_cnt,
                0::bigint AS completed_cnt,
                0::bigint AS failed_cnt
            FROM bifrost_allocation.workflow_pending q
            JOIN bifrost_allocation.intent i ON i.tenant = q.tenant AND i.invocation_id = q.invocation_id
            WHERE i.work_id IS NULL AND i.outcome_kind IS NULL AND i.pruned_at IS NULL
            UNION ALL
            SELECT
                i.pool,
                i.tenant,
                COALESCE(i.fairness_key, '(unkeyed)') AS fairness_key,
                0 AS active_cnt,
                0 AS pending_cnt,
                CASE WHEN i.outcome_kind = 1 THEN 1::bigint ELSE 0::bigint END AS completed_cnt,
                CASE WHEN i.outcome_kind IN (2, 4, 5) THEN 1::bigint ELSE 0::bigint END AS failed_cnt
            FROM bifrost_allocation.intent i
            WHERE i.work_id IS NOT NULL AND i.outcome_kind IS NOT NULL AND i.pruned_at IS NULL
        )
        SELECT
            s.pool,
            s.tenant,
            s.fairness_key,
            SUM(s.active_cnt)::integer AS active_count,
            SUM(s.pending_cnt)::integer AS pending_count,
            SUM(s.completed_cnt)::bigint AS completed_count,
            SUM(s.failed_cnt)::bigint AS failed_count
        FROM slices s
        GROUP BY s.pool, s.tenant, s.fairness_key
        ORDER BY s.pool, s.tenant, s.fairness_key;
        """;

    private const string KernelPoolSlicesSql = """
        SELECT
            k.pool,
            k.tenant,
            '(unkeyed)' AS fairness_key,
            SUM(k.active_cnt)::integer AS active_count,
            SUM(k.pending_cnt)::integer AS pending_count
        FROM (
            SELECT
                s.pool,
                s.tenant,
                CASE WHEN wr.lease_id IS NOT NULL AND wr.lease_expires_at > statement_timestamp() THEN 1 ELSE 0 END AS active_cnt,
                CASE WHEN wr.lease_id IS NULL OR wr.lease_expires_at <= statement_timestamp() THEN 1 ELSE 0 END AS pending_cnt
            FROM bifrost_server.workflow_slot AS s
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = s.tenant
             AND wr.workflow_name = s.workflow_name
             AND wr.workflow_version = s.workflow_version
             AND wr.scope = s.scope
            WHERE wr.active_work_id = s.work_id
              AND wr.status = 'Running'
            UNION ALL
            SELECT
                wq.pool,
                wq.tenant,
                0 AS active_cnt,
                1 AS pending_cnt
            FROM bifrost_server.workflow_queue AS wq
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wq.tenant
             AND wr.workflow_name = wq.workflow_name
             AND wr.workflow_version = wq.workflow_version
             AND wr.scope = wq.scope
            WHERE wr.status = 'Running'
              AND wr.active_work_id IS NULL
              AND wr.lease_id IS NULL
        ) AS k
        GROUP BY k.pool, k.tenant
        ORDER BY k.pool, k.tenant;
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
    public ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsAsync(
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default) =>
        this.ReadWorkflowRunsCoreAsync(tenant: null, workflow, maxRuns, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsForTenantAsync(
        string tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        return this.ReadWorkflowRunsCoreAsync(tenant, workflow, maxRuns, cancellationToken);
    }

    private async ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsCoreAsync(
        string? tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRuns);
        var (kernelOpen, kernelClosed) = await EmbeddedWorkflowKernelStore.ReadInspectedKernelRunsAsync(
            dataSource,
            documents.Options.DatabaseSchemaName,
            tenant,
            workflow,
            maxRuns,
            cancellationToken);
        var combinedOpen = kernelOpen.Take(maxRuns).ToList();
        if (combinedOpen.Count >= maxRuns)
        {
            return combinedOpen;
        }

        combinedOpen.AddRange(kernelClosed.OrderByDescending(r => r.StartedAt).Take(maxRuns - combinedOpen.Count));
        return combinedOpen;
    }

    /// <inheritdoc/>
    public async ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(
        CancellationToken cancellationToken = default)
    {
        var configs = new Dictionary<string, WorkflowInspectedPoolConfig>(StringComparer.Ordinal);
        var slices = new List<WorkflowInspectedPoolSlice>();

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using (var configCommand = new NpgsqlCommand(PoolConfigSql, connection))
        await using (var reader = await configCommand.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                string poolName = reader.GetString(0);
                int? cap = PgRowReader.Over(reader).Int32OrNull(1);
                int? tenantCap = PgRowReader.Over(reader).Int32OrNull(2);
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

        if (await EmbeddedWorkflowKernelStore.IsWorkflowSchemaPresentAsync(dataSource, connection, null, cancellationToken))
        {
            var sliceIndex = new Dictionary<(string Pool, string Tenant, string Key), int>(slices.Count);
            for (int i = 0; i < slices.Count; i++)
            {
                var s = slices[i];
                sliceIndex[(s.PoolKey, s.Tenant, s.FairnessKey)] = i;
            }

            await using var kernelSliceCommand = new NpgsqlCommand(KernelPoolSlicesSql, connection);
            await using var kReader = await kernelSliceCommand.ExecuteReaderAsync(cancellationToken);
            while (await kReader.ReadAsync(cancellationToken))
            {
                MergeKernelPoolSlice(slices, sliceIndex, kReader);
            }

            slices.Sort(static (a, b) =>
            {
                int c = string.CompareOrdinal(a.PoolKey, b.PoolKey);
                if (c != 0)
                {
                    return c;
                }

                c = string.CompareOrdinal(a.Tenant, b.Tenant);
                return c != 0 ? c : string.CompareOrdinal(a.FairnessKey, b.FairnessKey);
            });
        }

        return new WorkflowInspectedPoolStore(configs, slices);

        static void MergeKernelPoolSlice(
            List<WorkflowInspectedPoolSlice> slices,
            Dictionary<(string Pool, string Tenant, string Key), int> sliceIndex,
            NpgsqlDataReader kReader)
        {
            string poolKey = kReader.GetString(0);
            string tenantKey = kReader.GetString(1);
            string fairnessKey = kReader.GetString(2);
            int kActive = kReader.GetInt32(3);
            int kPending = kReader.GetInt32(4);
            if (sliceIndex.TryGetValue((poolKey, tenantKey, fairnessKey), out int idx))
            {
                var existing = slices[idx];
                slices[idx] = existing with
                {
                    Active = existing.Active + kActive,
                    Pending = existing.Pending + kPending,
                };
            }
            else
            {
                sliceIndex[(poolKey, tenantKey, fairnessKey)] = slices.Count;
                slices.Add(new WorkflowInspectedPoolSlice(
                    PoolKey: poolKey,
                    Tenant: tenantKey,
                    FairnessKey: fairnessKey,
                    Active: kActive,
                    Pending: kPending,
                    Completed: 0,
                    Failed: 0));
            }
        }
    }

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsAsync(
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default) =>
        this.ReadApprovalsCoreAsync(tenant: null, includeResolved, maxApprovals, cancellationToken);

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsForTenantAsync(
        string tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        return this.ReadApprovalsCoreAsync(tenant, includeResolved, maxApprovals, cancellationToken);
    }

    private async ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsCoreAsync(
        string? tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxApprovals);
        var kernelDocs = await EmbeddedWorkflowKernelStore.ReadKernelApprovalsAsync(
            dataSource,
            documents.Options.DatabaseSchemaName,
            tenant,
            includeResolved,
            maxApprovals,
            cancellationToken);
        return kernelDocs
            .OrderByDescending(static doc => doc.OpenedAt)
            .Take(maxApprovals)
            .Select(MapApproval)
            .ToArray();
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

        var doc = await EmbeddedWorkflowKernelStore.TryFindKernelApprovalDocumentAsync(
            dataSource,
            documents.Options.DatabaseSchemaName,
            cursorId,
            cancellationToken);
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
        var doc = await EmbeddedWorkflowKernelStore.TryFindKernelApprovalDocumentAsync(
            dataSource,
            documents.Options.DatabaseSchemaName,
            cursorId,
            cancellationToken);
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
            _ => throw new ArgumentOutOfRangeException(nameof(doc), doc.Outcome, "Unknown durable approval outcome."),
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
}
