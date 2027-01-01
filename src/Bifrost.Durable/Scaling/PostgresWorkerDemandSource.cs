using Npgsql;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Postgres;

namespace Bifrost.Durable;

internal sealed class PostgresWorkerDemandSource(NpgsqlDataSource source, string documentSchema, SupervisorLimits limits,
    DurableDispatchRoutes? routes = null) : IWorkerDemandSource
{
    private const string AllocationDemandSql =
        """
        WITH launched AS MATERIALIZED (
            SELECT work_id, budget_id AS budget,
                dependency_key AS key, dependency_held AS held,
                dependency_wake_until AS wake_until
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $4 AND phase <> 2
        ), candidates AS MATERIALIZED (
            SELECT tenant, invocation_id FROM bifrost_allocation.open_work WHERE pool = $1
            UNION
            SELECT tenant, invocation_id FROM bifrost_allocation.shard_held_work WHERE pool = $1
            UNION
            SELECT i.tenant, i.invocation_id
            FROM (
                SELECT pta.pool, pta.tenant
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = $1 AND pta.active_count > 0
                OFFSET 0
            ) AS active_pta
            CROSS JOIN LATERAL (
                SELECT i.tenant, i.invocation_id
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = active_pta.tenant AND i.pool = active_pta.pool
                  AND i.work_id IS NOT NULL AND i.pruned_at IS NULL AND i.outcome_kind IS NULL
                  AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL
            ) AS i
            UNION
            SELECT tenant, invocation_id FROM bifrost_allocation.workflow_pending WHERE pool = $1
        ), eligible AS MATERIALIZED (
            SELECT i.tenant, i.fairness_key, coalesce(i.lease_expires_at > statement_timestamp(), false) AS active,
                visit.route->>'Dependency' AS key, visit.route->'DependencyQuota' AS declared
            FROM candidates AS cand
            JOIN bifrost_allocation.intent i ON i.tenant = cand.tenant AND i.invocation_id = cand.invocation_id
            JOIN bifrost_allocation.visit_record v ON v.service_schema = $4 AND v.invocation_id = i.invocation_id
            LEFT JOIN launched l ON l.work_id=i.work_id
            CROSS JOIN LATERAL (
                SELECT CASE
                    WHEN NOT $3 AND i.lease_expires_at > statement_timestamp() THEN NULL
                    WHEN l.work_id IS NOT NULL AND (l.key IS NULL OR (l.held AND
                        (l.wake_until IS NULL OR l.wake_until > statement_timestamp()))) THEN NULL
                    ELSE convert_from(v.payload, 'UTF8')::jsonb->'Route'
                END AS route OFFSET 0
            ) AS visit
            WHERE i.pool=$1 AND i.outcome_kind IS NULL
                -- Check the unique generation for this intent. With stale statistics a join can
                -- pair every candidate with every scope of its tenant before reading the intent.
                AND i.generation = (
                    SELECT g.generation FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = i.tenant AND g.scope = i.scope)
                AND (i.first_grant_after IS NULL OR i.ever_leased IS TRUE OR i.first_grant_after <= statement_timestamp())
                AND (i.work_id IS NOT NULL OR i.deadline > statement_timestamp())
                AND (i.lease_expires_at > statement_timestamp() OR (
                    (i.external_recheck_at IS NULL OR i.external_recheck_at <= statement_timestamp()) AND
                    (i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= statement_timestamp())))
        ), tenants AS (
            SELECT tenant,
                count(*) FILTER (WHERE active) AS active_cnt,
                count(*) FILTER (WHERE NOT active) AS due_cnt,
                count(*) FILTER (WHERE NOT active AND key IS NULL) AS unkeyed_cnt
            FROM eligible GROUP BY tenant
        ), waiting AS (
            SELECT tenant, key, count(*) AS due FROM eligible WHERE NOT active AND key IS NOT NULL GROUP BY tenant, key
        ), configured AS (
            SELECT DISTINCT ON (e.key) e.key,
                coalesce(b.quota_json, nullif(e.declared, 'null'::jsonb)) AS quota,
                b.tokens AS tokens, b.refilled_at AS refilled
            FROM eligible e LEFT JOIN bifrost_allocation.dependency_bucket b
                ON b.service_schema = $4 AND b.dependency_key = e.key
            WHERE NOT e.active AND e.key IS NOT NULL
        ), resources AS (
            SELECT c.key, least(
                coalesce(floor(least((quota->>'Burst')::numeric,
                    coalesce(tokens, (quota->>'Burst')::numeric) + (quota->>'StartsPerSecond')::numeric *
                        greatest(0, extract(epoch from statement_timestamp()-refilled))))::bigint, $2),
                greatest(0, coalesce((quota->>'MaximumConcurrent')::bigint, $2) - (
                    SELECT count(*) FROM launched l WHERE (l.key=c.key AND l.held AND
                        (l.wake_until IS NULL OR l.wake_until > statement_timestamp())) OR (l.key IS NULL AND l.budget=c.key)
                ))) AS slots
            FROM configured c
        )
        SELECT t.tenant, NULL::text, t.active_cnt, t.due_cnt, t.unkeyed_cnt, NULL::text
        FROM tenants t WHERE NOT $3
        UNION ALL
        SELECT w.tenant, w.key, r.slots, w.due, 0::bigint, NULL::text
        FROM waiting w JOIN resources r USING (key)
        WHERE r.slots > 0 AND NOT $3
        UNION ALL
        SELECT e.tenant, e.key, coalesce(r.slots, 0), count(*) FILTER (WHERE NOT e.active),
            count(*) FILTER (WHERE e.active), coalesce(e.fairness_key, '')
        FROM eligible e LEFT JOIN resources r USING (key)
        WHERE $3 GROUP BY e.tenant, e.key, r.slots, e.fairness_key
        """;

    private const string KernelDemandSql =
        """
        WITH kernel_eligible AS (
            SELECT s.tenant,
                   (wr.lease_id IS NOT NULL AND wr.lease_expires_at > statement_timestamp()) AS active
            FROM bifrost_server.workflow_slot AS s
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = s.tenant
             AND wr.workflow_name = s.workflow_name
             AND wr.workflow_version = s.workflow_version
             AND wr.scope = s.scope
            WHERE s.pool = $1
              AND wr.service_schema = $2
              AND wr.active_work_id = s.work_id
              AND wr.status = 'Running'
            UNION ALL
            SELECT wq.tenant,
                   false AS active
            FROM bifrost_server.workflow_queue AS wq
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wq.tenant
             AND wr.workflow_name = wq.workflow_name
             AND wr.workflow_version = wq.workflow_version
             AND wr.scope = wq.scope
            WHERE wq.pool = $1
              AND wr.service_schema = $2
              AND wr.status = 'Running'
              AND wr.active_work_id IS NULL
              AND wr.lease_id IS NULL
        )
        SELECT tenant,
               count(*) FILTER (WHERE active),
               count(*) FILTER (WHERE NOT active)
        FROM kernel_eligible
        GROUP BY tenant
        """;

    // The host registration validates the schema identifier. PostgreSQL groups due rows before returning
    // them so demand includes the entire pool without fetching submitted payloads or using poller prefetch.
    public async Task<WorkerDemand> GetDemandAsync(string pool, int tenantConcurrency, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(tenantConcurrency);
        var allocationLimits = routes?.LimitsInPool(pool).FirstOrDefault() ?? default;
        var lanes = allocationLimits.Capacity is null ? null : new List<CapacityLane>();
        var tenantCounts = new Dictionary<string, (long Active, long Due, long Unkeyed)>(StringComparer.Ordinal);
        var keyedWaiting = new List<(string Tenant, string Key, long KeySlots, long Due)>();

        await using var scope = await WorkflowConnectionScope.OpenAsync(source, cancellationToken);
        var conn = scope.Connection;
        await this.ReadAllocationDemandAsync(conn, pool, lanes, tenantCounts, keyedWaiting, cancellationToken);

        if (lanes is not null) return new DependencyDemand().Measure(allocationLimits, tenantConcurrency, lanes, cancellationToken);

        await this.MergeKernelWorkflowDemandAsync(conn, pool, tenantCounts, cancellationToken);

        long active = 0;
        long due = 0;
        long unkeyedRunnable = 0;
        Dictionary<string, long>? remainingTenantFree = keyedWaiting.Count > 0
            ? new Dictionary<string, long>(tenantCounts.Count, StringComparer.Ordinal)
            : null;
        foreach (var (tenant, counts) in tenantCounts)
        {
            active += counts.Active;
            due += counts.Due;
            long free = Math.Max(0L, tenantConcurrency - counts.Active);
            long tenantUnkeyed = Math.Min(free, counts.Unkeyed);
            unkeyedRunnable += tenantUnkeyed;
            long leftForKeyed = free - tenantUnkeyed;
            if (remainingTenantFree is not null && leftForKeyed > 0)
            {
                remainingTenantFree[tenant] = leftForKeyed;
            }
        }

        long keyedRunnable = remainingTenantFree is { Count: > 0 }
            ? MeasureKeyedRunnable(remainingTenantFree, keyedWaiting, cancellationToken)
            : 0;

        long runnable = unkeyedRunnable + keyedRunnable;
        return new WorkerDemand(active, runnable, due - runnable);
    }

    private async Task ReadAllocationDemandAsync(
        NpgsqlConnection conn,
        string pool,
        List<CapacityLane>? lanes,
        Dictionary<string, (long Active, long Due, long Unkeyed)> tenantCounts,
        List<(string Tenant, string Key, long KeySlots, long Due)> keyedWaiting,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(AllocationDemandSql, conn);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .BigInt(limits.ProviderPermits)
            .Bool(lanes is not null)
            .Text(documentSchema);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            RecordAllocationDemandRow(PgRowReader.Over(rows), lanes, tenantCounts, keyedWaiting);
        }
    }

    private static void RecordAllocationDemandRow(
        PgRowReader row,
        List<CapacityLane>? lanes,
        Dictionary<string, (long Active, long Due, long Unkeyed)> tenantCounts,
        List<(string Tenant, string Key, long KeySlots, long Due)> keyedWaiting)
    {
        string tenant = row.String(0);
        if (lanes is not null)
        {
            lanes.Add(new(tenant, row.String(5), row.StringOrNull(1), row.Int64(2), row.Int64(4), row.Int64(3)));
            return;
        }

        if (row.IsNull(1))
        {
            tenantCounts[tenant] = (row.Int64(2), row.Int64(3), row.Int64(4));
            return;
        }

        keyedWaiting.Add((tenant, row.String(1), row.Int64(2), row.Int64(3)));
    }

    private async Task MergeKernelWorkflowDemandAsync(
        NpgsqlConnection conn,
        string pool,
        Dictionary<string, (long Active, long Due, long Unkeyed)> tenantCounts,
        CancellationToken cancellationToken)
    {
        await using var checkKernel = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_slot') IS NOT NULL", conn);
        if (await checkKernel.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return;
        }

        await using var kernelCmd = new NpgsqlCommand(KernelDemandSql, conn);
        PgParamBuilder.For(kernelCmd.Parameters)
            .Text(pool)
            .Text(documentSchema);
        await using var kReader = await kernelCmd.ExecuteReaderAsync(cancellationToken);
        while (await kReader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(kReader);
            string kTenant = row.String(0);
            long kActive = row.Int64(1);
            long kWaiting = row.Int64(2);
            tenantCounts.TryGetValue(kTenant, out var existing);
            tenantCounts[kTenant] = (
                existing.Active + kActive,
                existing.Due + kWaiting,
                existing.Unkeyed + kWaiting);
        }
    }

    private static long MeasureKeyedRunnable(
        Dictionary<string, long> remainingTenantFree,
        List<(string Tenant, string Key, long KeySlots, long Due)> keyedWaiting,
        CancellationToken cancellationToken)
    {
        var allocation = new DependencyDemand();
        foreach (var item in keyedWaiting)
        {
            if (remainingTenantFree.TryGetValue(item.Tenant, out long tenantFree) && tenantFree > 0)
            {
                allocation.Add(item.Tenant, item.Key, tenantFree, item.KeySlots, item.Due);
            }
        }

        return allocation.MaximumStarts(cancellationToken);
    }
}
