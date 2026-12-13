using Npgsql;
using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.Durable;

internal sealed class PostgresWorkerDemandSource(NpgsqlDataSource source, string documentSchema, SupervisorLimits limits) : IWorkerDemandSource
{
    // The host registration validates the schema identifier. PostgreSQL groups due rows before returning
    // them so demand includes the entire pool without fetching submitted payloads or using poller prefetch.
    public async Task<WorkerDemand> GetDemandAsync(string pool, int tenantConcurrency, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(tenantConcurrency);
        await using var command = source.CreateCommand($"""
            WITH launched AS MATERIALIZED (
                SELECT (data->>'WorkId')::uuid AS work_id, data->>'Budget' AS budget,
                    data->>'DependencyKey' AS key, coalesce((data->>'DependencyHeld')::boolean, false) AS held,
                    (data->>'DependencyWakeUntil')::timestamptz AS wake_until
                FROM "{documentSchema}".mt_doc_workflowsupervisorlaunch WHERE (data->>'Phase')::int <> 2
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
                SELECT i.tenant, coalesce(i.lease_expires_at > statement_timestamp(), false) AS active,
                    CASE WHEN l.work_id IS NOT NULL AND (l.key IS NULL OR (l.held AND
                        (l.wake_until IS NULL OR l.wake_until > statement_timestamp()))) THEN NULL
                        ELSE v.data->'Route'->>'Dependency' END AS key, v.data->'Route'->'DependencyQuota' AS declared
                FROM candidates AS cand
                JOIN bifrost_allocation.intent i ON i.tenant = cand.tenant AND i.invocation_id = cand.invocation_id
                JOIN bifrost_allocation.generation g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                JOIN "{documentSchema}".mt_doc_workflowvisitdocument v ON v.id=i.invocation_id
                LEFT JOIN launched l ON l.work_id=i.work_id
                WHERE i.pool=$1 AND i.outcome_kind IS NULL
                    AND (i.first_grant_after IS NULL OR i.ever_leased IS TRUE OR i.first_grant_after <= statement_timestamp())
                    AND (i.work_id IS NOT NULL OR i.deadline > statement_timestamp())
                    AND (i.lease_expires_at > statement_timestamp() OR (
                        (i.external_recheck_at IS NULL OR i.external_recheck_at <= statement_timestamp()) AND
                        (i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= statement_timestamp())))
            ), tenants AS (
                SELECT tenant, greatest(0, $2 - count(*) FILTER (WHERE active)) AS free,
                    count(*) FILTER (WHERE NOT active AND key IS NULL) AS unkeyed
                FROM eligible GROUP BY tenant
            ), waiting AS (
                SELECT tenant, key, count(*) AS due FROM eligible WHERE NOT active AND key IS NOT NULL GROUP BY tenant, key
            ), configured AS (
                SELECT DISTINCT ON (e.key) e.key,
                    coalesce(b.data->'Quota', nullif(e.declared, 'null'::jsonb)) AS quota,
                    (b.data->>'Tokens')::numeric AS tokens, (b.data->>'RefilledAt')::timestamptz AS refilled
                FROM eligible e LEFT JOIN "{documentSchema}".mt_doc_workflowdependencybucket b ON b.id=e.key
                WHERE NOT e.active AND e.key IS NOT NULL
            ), resources AS (
                SELECT c.key, least(
                    coalesce(floor(least((quota->>'Burst')::numeric,
                        coalesce(tokens, (quota->>'Burst')::numeric) + (quota->>'StartsPerSecond')::numeric *
                            greatest(0, extract(epoch from statement_timestamp()-refilled))))::bigint, $3),
                    greatest(0, coalesce((quota->>'MaximumConcurrent')::bigint, $3) - (
                        SELECT count(*) FROM launched l WHERE (l.key=c.key AND l.held AND
                            (l.wake_until IS NULL OR l.wake_until > statement_timestamp())) OR (l.key IS NULL AND l.budget=c.key)
                    ))) AS slots
                FROM configured c
            )
            SELECT NULL::text, NULL::text, count(*) FILTER (WHERE active), count(*) FILTER (WHERE NOT active),
                (SELECT coalesce(sum(least(free, unkeyed)),0)::bigint FROM tenants)
            FROM eligible
            UNION ALL
            SELECT w.tenant, w.key, t.free-t.unkeyed, r.slots, w.due
            FROM waiting w JOIN tenants t USING (tenant) JOIN resources r USING (key)
            WHERE t.free > t.unkeyed AND r.slots > 0
            """);
        command.Parameters.AddWithValue(pool);
        command.Parameters.AddWithValue(tenantConcurrency);
        command.Parameters.AddWithValue((long)limits.ProviderPermits);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        var allocation = new DependencyDemand();
        long active = 0, due = 0, unkeyed = 0;
        while (await rows.ReadAsync(cancellationToken))
        {
            if (await rows.IsDBNullAsync(0, cancellationToken))
            {
                active = rows.GetInt64(2);
                due = rows.GetInt64(3);
                unkeyed = rows.GetInt64(4);
            }
            else
            {
                allocation.Add(rows.GetString(0), rows.GetString(1), rows.GetInt64(2), rows.GetInt64(3), rows.GetInt64(4));
            }
        }

        var runnable = unkeyed + allocation.MaximumStarts(cancellationToken);
        long kernelActive = 0, kernelQueued = 0;
        await using (var checkKernel = source.CreateCommand("SELECT to_regclass('bifrost_server.workflow_slot') IS NOT NULL"))
        {
            if (await checkKernel.ExecuteScalarAsync(cancellationToken) is true)
            {
                await using var kernelCmd = source.CreateCommand("""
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
                    ),
                    kernel_tenants AS (
                        SELECT tenant,
                               greatest(0, $3 - count(*) FILTER (WHERE active)) AS free,
                               count(*) FILTER (WHERE NOT active) AS waiting_cnt
                        FROM kernel_eligible
                        GROUP BY tenant
                    )
                    SELECT count(*) FILTER (WHERE active),
                           count(*) FILTER (WHERE NOT active),
                           coalesce((SELECT sum(least(free, waiting_cnt))::bigint FROM kernel_tenants), 0)
                    FROM kernel_eligible
                    """);
                kernelCmd.Parameters.AddWithValue(pool);
                kernelCmd.Parameters.AddWithValue(documentSchema);
                kernelCmd.Parameters.AddWithValue(tenantConcurrency);
                await using var kReader = await kernelCmd.ExecuteReaderAsync(cancellationToken);
                if (await kReader.ReadAsync(cancellationToken))
                {
                    kernelActive = kReader.GetInt64(0);
                    long kernelDue = kReader.GetInt64(1);
                    long kernelRunnable = kReader.GetInt64(2);
                    active += kernelActive;
                    due += kernelDue;
                    runnable += kernelRunnable;
                    _ = kernelQueued;
                }
            }
        }

        return new WorkerDemand(active, runnable, due - runnable);
    }
}
