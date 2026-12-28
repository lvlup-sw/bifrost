// =============================================================================
// <copyright file="ServerWorkflowStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Services;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Classified server workflow persistence owner for run lifecycle, pool topology, carrier hydration, checkpoints,
/// standalone job queries, and inspection reads.
/// </summary>
internal sealed partial class ServerWorkflowStore
{
    private const string PoolConfigSql = """
        SELECT p.pool, p.workflow_capacity, p.workflow_tenant_capacity, p.relaxed_stripes
        FROM bifrost_allocation.pool p;
        """;

    private const string PoolSlicesSql = """
        SELECT w.pool, w.tenant, w.fairness_key,
               SUM(w.active)::integer, SUM(w.pending)::integer, SUM(w.completed)::bigint, SUM(w.failed)::bigint
        FROM (
            SELECT
                i.pool,
                i.tenant,
                COALESCE(i.fairness_key, '(unkeyed)') AS fairness_key,
                CASE WHEN i.outcome_kind IS NULL AND i.lease_id IS NOT NULL AND i.lease_expires_at > clock_timestamp() THEN 1 ELSE 0 END AS active,
                CASE WHEN i.outcome_kind IS NULL AND (i.lease_id IS NULL OR i.lease_expires_at <= clock_timestamp()) THEN 1 ELSE 0 END AS pending,
                CASE WHEN i.outcome_kind = 1 THEN 1::bigint ELSE 0::bigint END AS completed,
                CASE WHEN i.outcome_kind IN (2, 4, 5) THEN 1::bigint ELSE 0::bigint END AS failed
            FROM bifrost_allocation.intent i
            WHERE i.pruned_at IS NULL
            UNION ALL
            SELECT s.pool, s.tenant, '(unkeyed)', 1, 0, 0::bigint, 0::bigint
            FROM bifrost_server.workflow_slot s
        ) AS w
        GROUP BY w.pool, w.tenant, w.fairness_key
        ORDER BY w.pool, w.tenant, w.fairness_key;
        """;

    internal static async Task<string?> ReadSystemIdentifierAsync(
        NpgsqlConnection connection,
        CancellationToken cancellationToken)
    {
        await using var identity = new NpgsqlCommand("SELECT system_identifier::text FROM pg_control_system()", connection);
        return await identity.ExecuteScalarAsync(cancellationToken) as string;
    }

    internal static async Task SeedPoolAsync(
        NpgsqlConnection connection,
        string pool,
        int pendingCapacity,
        int tenantPendingCapacity,
        AllocationLimits? limits,
        CancellationToken cancellationToken)
    {
        AllocationLimits poolLimits = limits ?? new AllocationLimits
        {
            Pool = 128,
            PerTenant = 128,
            FirstInFirstOut = true,
        };
        var topology = poolLimits.RelaxedPriority?.Bind();
        int relaxedVersion = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion;
        int relaxedSizingInput = topology?.SizingInput ?? 0;
        bool relaxedExplicit = topology?.ExplicitSizing ?? false;
        int relaxedStripes = topology?.StripeCount ?? 0;
        string? virtualPolicy = string.IsNullOrEmpty(poolLimits.OrderingIdentity) ? null : poolLimits.OrderingIdentity;
        object fairnessPending = poolLimits.FairnessKey is { } fkPending ? fkPending.Pending : DBNull.Value;
        object fairnessConcurrency = poolLimits.FairnessKey is { } fkConc ? fkConc.Concurrency : DBNull.Value;

        await using var poolSeed = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.pool
                (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy, relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes, fairness_pending, fairness_concurrency)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (pool) DO UPDATE
            SET workflow_capacity = EXCLUDED.workflow_capacity,
                workflow_tenant_capacity = EXCLUDED.workflow_tenant_capacity,
                virtual_policy = EXCLUDED.virtual_policy,
                relaxed_version = EXCLUDED.relaxed_version,
                relaxed_sizing_input = EXCLUDED.relaxed_sizing_input,
                relaxed_explicit = EXCLUDED.relaxed_explicit,
                relaxed_stripes = EXCLUDED.relaxed_stripes,
                fairness_pending = EXCLUDED.fairness_pending,
                fairness_concurrency = EXCLUDED.fairness_concurrency
            WHERE bifrost_allocation.pool.workflow_capacity IS NULL
            """,
            connection);
        poolSeed.Parameters.AddWithValue(pool);
        poolSeed.Parameters.AddWithValue(pendingCapacity);
        poolSeed.Parameters.AddWithValue(tenantPendingCapacity);
        poolSeed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)virtualPolicy ?? DBNull.Value });
        poolSeed.Parameters.AddWithValue(relaxedVersion);
        poolSeed.Parameters.AddWithValue(relaxedSizingInput);
        poolSeed.Parameters.AddWithValue(relaxedExplicit);
        poolSeed.Parameters.AddWithValue(relaxedStripes);
        poolSeed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = fairnessPending });
        poolSeed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = fairnessConcurrency });
        if (await poolSeed.ExecuteNonQueryAsync(cancellationToken) == 0)
        {
            poolSeed.CommandText = """
                SELECT (virtual_policy, relaxed_version, relaxed_sizing_input, relaxed_explicit,
                        relaxed_stripes, fairness_pending, fairness_concurrency)
                    IS NOT DISTINCT FROM ($4, $5, $6, $7, $8, $9, $10)
                FROM bifrost_allocation.pool WHERE pool = $1
                """;
            if (await poolSeed.ExecuteScalarAsync(cancellationToken) is not true)
            {
                throw new InvalidOperationException(
                    $"Pool '{pool}' has a different stored dispatch topology. Restore the configured limits or use a new pool.");
            }
        }
    }

    internal static async ValueTask<bool> IsIdempotentStandaloneJobReplayAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string jobScope,
        string pool,
        Guid invocationId,
        string operationKey,
        byte[] expectedFingerprint,
        string? fairnessKey,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1
                FROM bifrost_allocation.intent
                WHERE tenant = $1
                  AND invocation_id = $2
                  AND scope = $3
                  AND generation = 1
                  AND pool = $4
                  AND operation_key = $5
                  AND request_fingerprint = $6
                  AND fairness_key IS NOT DISTINCT FROM $7
            )
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(invocationId);
        cmd.Parameters.AddWithValue(jobScope);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(operationKey);
        cmd.Parameters.AddWithValue(expectedFingerprint);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)fairnessKey ?? DBNull.Value });
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async ValueTask<StandaloneJobStatusRow?> ReadJobStatusRowAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid id,
        CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT i.invocation_id,
                   COALESCE(i.work_id, i.invocation_id),
                   i.payload,
                   i.outcome_kind,
                   COALESCE(
                       i.result_reference,
                       (SELECT o.result_reference
                        FROM bifrost_allocation.outcome AS o
                        WHERE o.tenant = i.tenant AND o.work_id = i.work_id
                        ORDER BY o.revision DESC
                        LIMIT 1)),
                   COALESCE(
                       i.outcome_reason,
                       (SELECT o.reason
                        FROM bifrost_allocation.outcome AS o
                        WHERE o.tenant = i.tenant AND o.work_id = i.work_id
                        ORDER BY o.revision DESC
                        LIMIT 1)),
                   i.lease_id,
                   i.lease_expires_at > clock_timestamp()
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = $1
              AND (i.invocation_id = $2 OR i.work_id = $2)
              AND (i.scope LIKE 'job:%' OR i.scope LIKE 'jobs:%')
              AND i.payload <> ''
            LIMIT 1
            """,
            connection);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(id);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        Guid invocationId = reader.GetGuid(0);
        Guid workId = reader.GetGuid(1);
        string payloadText = reader.GetString(2);
        short? outcomeKind = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetInt16(3);
        string? resultRef = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
        string? reason = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
        bool hasLease = !await reader.IsDBNullAsync(6, cancellationToken) && !await reader.IsDBNullAsync(7, cancellationToken) && reader.GetBoolean(7);
        return new StandaloneJobStatusRow(invocationId, workId, payloadText, outcomeKind, resultRef, reason, hasLease);
    }

    internal static async ValueTask<string?> ReadRunOperationKeyAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("""
            SELECT operation_key FROM bifrost_server.workflow_run WHERE tenant = $1 AND run_id = $2
            """);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(runId);
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    internal static async ValueTask<WorkflowRunReadRow?> ReadRunRowAsync(
        NpgsqlConnection connection,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.deployment_id, wr.graph_digest, wr.generation, wr.revision, wr.status, wr.current_node,
                   COALESCE(cp.state_envelope::text, '{}'), wr.started_at, wr.updated_at, wr.operation_key
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
            """,
            connection);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new WorkflowRunReadRow(
            RunId: reader.GetGuid(0),
            DeploymentId: reader.GetString(1),
            GraphDigest: reader.GetString(2),
            Generation: reader.GetInt64(3),
            Revision: reader.GetInt32(4),
            Status: Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(5), ignoreCase: true),
            CurrentNode: await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6),
            StateJson: reader.GetString(7),
            StartedAt: await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken),
            UpdatedAt: await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken),
            OperationKey: await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10));
    }

    internal static async ValueTask<CrossDomainForwardedRunRow?> ReadCrossDomainForwardedRunRowAsync(
        NpgsqlConnection connection,
        Guid sourceRunId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT state, request_payload::text, reply_payload::text, created_at, COALESCE(reply_applied_at, created_at)
            FROM bifrost_server.domain_invocation_outbox
            WHERE source_run_id = $1 AND source_visit_id = $1
            """,
            connection);
        cmd.Parameters.AddWithValue(sourceRunId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new CrossDomainForwardedRunRow(
            State: reader.GetInt16(0),
            RequestJson: reader.GetString(1),
            ReplyJson: await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2),
            CreatedAt: await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken),
            UpdatedAt: await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken));
    }

    internal static async Task YieldIntentLeaseAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        Guid leaseId,
        DateTimeOffset recheckAt,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var releaseCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.intent
            SET lease_id = NULL,
                lease_expires_at = NULL,
                first_grant_after = $4
            WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND outcome_kind IS NULL
            """,
            conn);
        releaseCmd.Parameters.AddWithValue(tenant);
        releaseCmd.Parameters.AddWithValue(workId);
        releaseCmd.Parameters.AddWithValue(leaseId);
        releaseCmd.Parameters.AddWithValue(recheckAt);
        await releaseCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Parks the delayed retry of a step whose lease is on a carrier intent, as the kernel parks one whose lease is on the
    /// run: the run waits in the queue of its pool, and the place of the intent is free in the same commit (U-14). Each
    /// host of the pool claims the queue row after the delay (U-12).
    /// </summary>
    /// <remarks>
    /// The transaction locks the run and then the intent, and samples the storage clock one time after both locks (U-10).
    /// An open intent holds a place, so the transaction ends it. The row stays, because the permits of the step refer to it.
    /// The retry gets an invocation and a work id of its own, as after an operator restart, and its next permit makes a new
    /// intent with the operation key that this one gives up. The run row keeps the effect scope, which is the identity of the
    /// effects and the memos of the step, so a confirmed effect does not run again.
    /// </remarks>
    /// <returns>
    /// The instant at which the retry is due, or null when nothing changed, because the claim is not current or an effect of
    /// the attempt is not confirmed.
    /// </returns>
    internal static async ValueTask<DateTimeOffset?> TryParkCarrierRetryAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        WorkflowKernel.Run run,
        int revision,
        string pool,
        Guid invocationId,
        Guid workId,
        Guid leaseId,
        int attempts,
        TimeSpan delay,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await using (var lockRun = new NpgsqlCommand(
            """
            SELECT 1
            FROM (
                SELECT k.*
                FROM bifrost_server.workflow_run AS k
                WHERE k.tenant = $1 AND k.workflow_name = $2 AND k.workflow_version = $3
                  AND k.scope >= $4 AND k.scope <= $4
                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                LIMIT 1
            ) AS wr
            WHERE wr.generation = $5 AND wr.revision = $6 AND wr.status = 'Running' AND wr.lease_id IS NULL
              AND (wr.active_work_id IS NULL OR wr.active_work_id = $7)
            FOR NO KEY UPDATE
            """,
            conn,
            tx))
        {
            lockRun.Parameters.AddWithValue(tenant);
            lockRun.Parameters.AddWithValue(run.WorkflowName);
            lockRun.Parameters.AddWithValue(run.WorkflowVersion);
            lockRun.Parameters.AddWithValue(run.Scope);
            lockRun.Parameters.AddWithValue(run.Generation);
            lockRun.Parameters.AddWithValue(revision);
            lockRun.Parameters.AddWithValue(workId);
            if (await lockRun.ExecuteScalarAsync(cancellationToken) is null)
            {
                return null;
            }
        }

        await using (var lockIntent = new NpgsqlCommand(
            """
            SELECT 1
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND outcome_kind IS NULL
            FOR UPDATE
            """,
            conn,
            tx))
        {
            lockIntent.Parameters.AddWithValue(tenant);
            lockIntent.Parameters.AddWithValue(workId);
            lockIntent.Parameters.AddWithValue(leaseId);
            if (await lockIntent.ExecuteScalarAsync(cancellationToken) is null ||
                await ServerStepStore.HasUnconfirmedExternalEffectsInTransactionAsync(tx, tenant, invocationId, workId, cancellationToken))
            {
                return null;
            }
        }

        await using var park = new NpgsqlCommand(
            """
            WITH sample AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            ended AS (
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 5,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    operation_key = i.operation_key || ':retried:' || i.work_id::text
                FROM sample AS t
                WHERE i.tenant = $1 AND i.work_id = $7 AND i.lease_id = $8 AND i.outcome_kind IS NULL AND i.lease_expires_at > t.now
                RETURNING i.revision, i.admitted_at, t.now
            ),
            recorded AS (
                INSERT INTO bifrost_allocation.outcome
                    (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                SELECT $1, $7, e.revision, 5, NULL, 'RetryDelayed', $8, e.now
                FROM ended AS e
            ),
            parked AS (
                UPDATE bifrost_server.workflow_run AS wr
                SET status = 'Waiting',
                    active_work_id = $12,
                    current_effect_scope = COALESCE(wr.current_effect_scope, replace($6::uuid::text, '-', '')),
                    attempt = $9,
                    updated_at = e.now
                FROM ended AS e
                WHERE wr.ctid = (
                    SELECT k.ctid
                    FROM bifrost_server.workflow_run AS k
                    WHERE k.tenant = $1 AND k.workflow_name = $2 AND k.workflow_version = $3
                      AND k.scope >= $4 AND k.scope <= $4
                    ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                    LIMIT 1
                )
                RETURNING e.admitted_at, e.now
            )
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT $5, $1, $2, $3, $4, $11, p.admitted_at, p.now + $10, 1
            FROM parked AS p
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = EXCLUDED.not_before,
                queue_kind = EXCLUDED.queue_kind
            RETURNING not_before
            """,
            conn,
            tx);
        park.Parameters.AddWithValue(tenant);
        park.Parameters.AddWithValue(run.WorkflowName);
        park.Parameters.AddWithValue(run.WorkflowVersion);
        park.Parameters.AddWithValue(run.Scope);
        park.Parameters.AddWithValue(pool);
        park.Parameters.AddWithValue(invocationId);
        park.Parameters.AddWithValue(workId);
        park.Parameters.AddWithValue(leaseId);
        park.Parameters.AddWithValue(attempts);
        park.Parameters.AddWithValue(NpgsqlDbType.Interval, delay);
        park.Parameters.AddWithValue(Guid.CreateVersion7());
        park.Parameters.AddWithValue(Guid.CreateVersion7());
        DateTimeOffset due;
        await using (var reader = await park.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            due = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
        return due;
    }

    /// <summary>
    /// Gives back the live lease of a carrier intent for <paramref name="delay"/>, which the statement adds to its own clock
    /// sample (U-10). The recovery sweep claims the intent after that instant and counts the attempt. The intent keeps its
    /// place, so this form is only for a pool that takes no work from the queue.
    /// </summary>
    internal static async ValueTask<bool> TryParkIntentRetryAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        Guid leaseId,
        TimeSpan delay,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var park = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.intent
            SET lease_id = NULL,
                lease_expires_at = NULL,
                first_grant_after = clock_timestamp() + $4
            WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND outcome_kind IS NULL
              AND lease_expires_at > clock_timestamp()
            """,
            conn);
        park.Parameters.AddWithValue(tenant);
        park.Parameters.AddWithValue(workId);
        park.Parameters.AddWithValue(leaseId);
        park.Parameters.AddWithValue(NpgsqlDbType.Interval, delay);
        return await park.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    internal static async ValueTask<IReadOnlyList<InspectedServerRunRow>> ReadServerInspectedRunRowsAsync(
        NpgsqlDataSource dataSource,
        string? tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken)
    {
        var runs = new List<InspectedServerRunRow>();
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            WITH open_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text
                                 FROM bifrost_server.workflow_checkpoint AS cp
                                 WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL), '[]') AS visited_json,
                       wr.started_at, wr.updated_at
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.workflow_name = $1 AND wr.workflow_version = $2
                  AND ($4::text IS NULL OR wr.tenant = $4::text)
                  AND wr.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
            ),
            closed_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text
                                 FROM bifrost_server.workflow_checkpoint AS cp
                                 WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL), '[]') AS visited_json,
                       wr.started_at, wr.updated_at
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.workflow_name = $1 AND wr.workflow_version = $2
                  AND ($4::text IS NULL OR wr.tenant = $4::text)
                  AND wr.status NOT IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
                ORDER BY wr.updated_at DESC
                LIMIT GREATEST(0, $3 - (SELECT count(*)::integer FROM open_runs))
            )
            SELECT run_id, tenant, scope, generation, status, current_node, visited_json, started_at, updated_at
            FROM (
                SELECT run_id, tenant, scope, generation, status, current_node, visited_json, started_at, updated_at
                FROM open_runs
                UNION ALL
                SELECT run_id, tenant, scope, generation, status, current_node, visited_json, started_at, updated_at
                FROM closed_runs
            ) AS combined
            ORDER BY (combined.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')) DESC, combined.updated_at DESC
            """,
            connection);
        cmd.Parameters.AddWithValue(workflow.Name);
        cmd.Parameters.AddWithValue(workflow.Version);
        cmd.Parameters.AddWithValue(maxRuns);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            runs.Add(new InspectedServerRunRow(
                RunId: reader.GetGuid(0),
                Tenant: reader.GetString(1),
                Scope: reader.GetString(2),
                Generation: reader.GetInt64(3),
                Status: Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(4), ignoreCase: true),
                CurrentNode: await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5),
                VisitedJson: reader.GetString(6),
                StartedAt: await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken),
                UpdatedAt: await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken)));
        }

        return runs;
    }

    internal static async Task EnsureGenerationScopesAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string[] scopes,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT $1, u.s, 1
            FROM unnest($2::text[]) AS u(s)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task EnsureGenerationInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        string allocatorScope,
        CancellationToken cancellationToken)
    {
        await using var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            tx.Connection,
            tx);
        genCmd.Parameters.AddWithValue(tenant);
        genCmd.Parameters.AddWithValue(allocatorScope);
        await genCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<bool> InsertNewWorkflowRunInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid runId,
        string deploymentId,
        string graphDigest,
        ServerWorkflowRunStatus status,
        string? nextNode,
        string? operationKey,
        CancellationToken cancellationToken)
    {
        await using var insertCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                operation_key, started_at, updated_at
            )
            VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, 1, 1, $8, $9,
                $10, clock_timestamp(), clock_timestamp()
            )
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            """,
            tx.Connection,
            tx);
        insertCmd.Parameters.AddWithValue(tenant);
        insertCmd.Parameters.AddWithValue(workflowName);
        insertCmd.Parameters.AddWithValue(workflowVersion);
        insertCmd.Parameters.AddWithValue(scope);
        insertCmd.Parameters.AddWithValue(runId);
        insertCmd.Parameters.AddWithValue(deploymentId);
        insertCmd.Parameters.AddWithValue(graphDigest);
        insertCmd.Parameters.AddWithValue(status.ToString());
        insertCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nextNode ?? DBNull.Value });
        insertCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)operationKey ?? DBNull.Value });
        return await insertCmd.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    internal static async Task<bool> InsertInitialSignalInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deduplicationId,
        string signalName,
        string payloadJson,
        string payloadSha256Hex,
        CancellationToken cancellationToken)
    {
        await using var sigCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_signal AS saved
                (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload, consumed, payload_sha256)
            VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, false, $8)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO UPDATE
            SET payload = saved.payload
            WHERE saved.payload = EXCLUDED.payload AND saved.signal_name = EXCLUDED.signal_name
            """,
            tx.Connection,
            tx);
        sigCmd.Parameters.AddWithValue(tenant);
        sigCmd.Parameters.AddWithValue(workflowName);
        sigCmd.Parameters.AddWithValue(workflowVersion);
        sigCmd.Parameters.AddWithValue(scope);
        sigCmd.Parameters.AddWithValue(deduplicationId);
        sigCmd.Parameters.AddWithValue(signalName);
        sigCmd.Parameters.AddWithValue(payloadJson);
        sigCmd.Parameters.AddWithValue(payloadSha256Hex);
        return await sigCmd.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    internal static async Task<int> QuarantineWorkflowStepLeaseAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var quarantineCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = $5,
                revision = revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $6
              AND ((active_work_id = $7 AND lease_id = $8 AND lease_expires_at > clock_timestamp())
                   OR EXISTS (
                       SELECT 1 FROM bifrost_allocation.intent AS ai
                       WHERE ai.tenant = $1 AND ai.work_id = $7 AND ai.lease_id = $8
                         AND ai.outcome_kind IS NULL AND ai.lease_expires_at > clock_timestamp()))
            """,
            conn);
        quarantineCmd.Parameters.AddWithValue(tenant);
        quarantineCmd.Parameters.AddWithValue(workflowName);
        quarantineCmd.Parameters.AddWithValue(workflowVersion);
        quarantineCmd.Parameters.AddWithValue(scope);
        quarantineCmd.Parameters.AddWithValue(ServerWorkflowRunStatus.ReviewRequired.ToString());
        quarantineCmd.Parameters.AddWithValue(expectedGeneration);
        quarantineCmd.Parameters.AddWithValue(requiredWorkId);
        quarantineCmd.Parameters.AddWithValue(requiredLeaseId);
        return await quarantineCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async ValueTask<bool> IsStepLeaseStillActiveAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        Guid leaseId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1 FROM bifrost_server.workflow_run
                WHERE tenant = $1 AND active_work_id = $2 AND lease_id = $3
                  AND lease_expires_at > clock_timestamp()
                UNION ALL
                SELECT 1
                FROM bifrost_allocation.intent
                WHERE tenant = $1
                  AND work_id = $2
                  AND lease_id = $3
                  AND outcome_kind IS NULL
                  AND lease_expires_at > clock_timestamp()
            )
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workId);
        cmd.Parameters.AddWithValue(leaseId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<int> MarkWorkflowFailedAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = 'Failed',
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                revision = revision + 1,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND ((active_work_id = $6 AND lease_id = $7 AND lease_expires_at > clock_timestamp())
                   OR EXISTS (
                       SELECT 1 FROM bifrost_allocation.intent AS ai
                       WHERE ai.tenant = $1 AND ai.work_id = $6 AND ai.lease_id = $7
                         AND ai.outcome_kind IS NULL AND ai.lease_expires_at > clock_timestamp()))
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(expectedGeneration);
        cmd.Parameters.AddWithValue(requiredWorkId);
        cmd.Parameters.AddWithValue(requiredLeaseId);
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task RecordCheckpointInTransactionAsync(
        NpgsqlTransaction tx,
        Guid runId,
        long generation,
        int revision,
        string? nodeKey,
        string? effectScope,
        string stateJson,
        string loopsJson,
        string? stagedJson,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            WITH upserted AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
                VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb)
                ON CONFLICT (run_id, revision) DO UPDATE
                SET generation = EXCLUDED.generation,
                    node_key = EXCLUDED.node_key,
                    effect_scope = EXCLUDED.effect_scope,
                    state_envelope = EXCLUDED.state_envelope,
                    loop_iterations = EXCLUDED.loop_iterations,
                    staged_dispatch = EXCLUDED.staged_dispatch
                RETURNING (staged_dispatch IS NOT NULL) AS has_staged
            )
            SELECT CASE WHEN u.has_staged THEN pg_notify('bifrost_pool_wake', 'bifrost_unadmitted_checkpoint') END
            FROM upserted AS u
            """,
            tx.Connection,
            tx);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue(revision);
        cmd.Parameters.AddWithValue(generation);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nodeKey ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)effectScope ?? DBNull.Value });
        cmd.Parameters.AddWithValue(stateJson);
        cmd.Parameters.AddWithValue(loopsJson);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)stagedJson ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async ValueTask<CarrierHydrationRow?> ReadCarrierStepHydrationRowAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        bool kernelLease,
        bool lookupByIntent,
        string? workflowName,
        int workflowVersion,
        string? workflowScope,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            kernelLease
                ? """
                  SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                         COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'), r.staged_dispatch::text,
                         r.scope, r.workflow_name, r.workflow_version
                  FROM bifrost_server.workflow_slot AS s
                  CROSS JOIN LATERAL (
                      SELECT k.*
                      FROM bifrost_server.workflow_run AS k
                      WHERE k.tenant = s.tenant
                        AND k.workflow_name = s.workflow_name
                        AND k.workflow_version = s.workflow_version
                        AND k.scope >= s.scope
                        AND k.scope <= s.scope
                      ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                      LIMIT 1
                  ) AS r
                  LEFT JOIN LATERAL (
                      SELECT wc.state_envelope, wc.loop_iterations
                      FROM bifrost_server.workflow_checkpoint AS wc
                      WHERE wc.run_id = r.run_id
                      ORDER BY wc.revision DESC
                      LIMIT 1
                  ) AS cp ON TRUE
                  WHERE s.tenant = $1
                    AND s.work_id = $2
                    AND r.status = 'Running'
                  """
                : lookupByIntent
                    ? """
                      SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                             COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                             COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text),
                             r.scope, r.workflow_name, r.workflow_version
                      FROM bifrost_allocation.intent AS i
                      CROSS JOIN LATERAL (
                          SELECT substr(i.scope, 4) AS after_prefix,
                                 strpos(substr(i.scope, 4), '@') AS at_pos
                          WHERE starts_with(i.scope, 'wf:')
                      ) AS p1
                      CROSS JOIN LATERAL (
                          SELECT substr(p1.after_prefix, 1, p1.at_pos - 1) AS wf_name,
                                 substr(p1.after_prefix, p1.at_pos + 1) AS after_at,
                                 strpos(substr(p1.after_prefix, p1.at_pos + 1), ':') AS colon_pos
                          WHERE p1.at_pos > 1
                      ) AS p2
                      CROSS JOIN LATERAL (
                          SELECT p2.wf_name,
                                 substr(p2.after_at, 1, p2.colon_pos - 1)::int AS wf_ver,
                                 substr(p2.after_at, p2.colon_pos + 1) AS wf_scope
                          WHERE p2.colon_pos > 1
                            AND substr(p2.after_at, 1, p2.colon_pos - 1) ~ '^-?[0-9]{1,9}$'
                      ) AS parsed
                      CROSS JOIN LATERAL (
                          SELECT k.*
                          FROM bifrost_server.workflow_run AS k
                          WHERE k.tenant = i.tenant
                            AND k.workflow_name = parsed.wf_name
                            AND k.workflow_version = parsed.wf_ver
                            AND k.scope >= parsed.wf_scope
                            AND k.scope <= parsed.wf_scope
                          ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                          LIMIT 1
                      ) AS r
                      LEFT JOIN LATERAL (
                          SELECT wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
                          FROM bifrost_server.workflow_checkpoint AS wc
                          WHERE wc.run_id = r.run_id
                          ORDER BY wc.revision DESC
                          LIMIT 1
                      ) AS cp ON TRUE
                      WHERE i.tenant = $1
                        AND i.work_id = $2
                        AND r.generation = i.generation
                        AND r.status = 'Running'
                      """
                    : """
                      SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                             COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                             COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text),
                             r.scope, r.workflow_name, r.workflow_version
                      FROM (
                          SELECT k.*
                          FROM bifrost_server.workflow_run AS k
                          WHERE k.tenant = $1
                            AND k.workflow_name = $2
                            AND k.workflow_version = $3
                            AND k.scope >= $4
                            AND k.scope <= $4
                          ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                          LIMIT 1
                      ) AS r
                      LEFT JOIN LATERAL (
                          SELECT wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
                          FROM bifrost_server.workflow_checkpoint AS wc
                          WHERE wc.run_id = r.run_id
                          ORDER BY wc.revision DESC
                          LIMIT 1
                      ) AS cp ON TRUE
                      WHERE r.status = 'Running'
                      """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        if (kernelLease || lookupByIntent)
        {
            cmd.Parameters.AddWithValue(workId);
        }
        else
        {
            cmd.Parameters.AddWithValue(workflowName ?? throw new ArgumentNullException(nameof(workflowName)));
            cmd.Parameters.AddWithValue(workflowVersion);
            cmd.Parameters.AddWithValue(workflowScope ?? throw new ArgumentNullException(nameof(workflowScope)));
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (await reader.IsDBNullAsync(4, cancellationToken) || await reader.IsDBNullAsync(8, cancellationToken))
        {
            return null;
        }

        return new CarrierHydrationRow(
            DeploymentId: reader.GetString(0),
            GraphDigest: reader.GetString(1),
            Generation: reader.GetInt64(2),
            Revision: reader.GetInt32(3),
            CurrentNode: reader.GetString(4),
            EffectScope: await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5),
            StateJson: reader.GetString(6),
            LoopsJson: reader.GetString(7),
            StagedJson: reader.GetString(8),
            Scope: reader.GetString(9),
            WorkflowName: reader.GetString(10),
            WorkflowVersion: reader.GetInt32(11));
    }

    internal static async ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken)
    {
        var configs = new Dictionary<string, WorkflowInspectedPoolConfig>(StringComparer.Ordinal);
        var slices = new List<WorkflowInspectedPoolSlice>();

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var cfgCmd = new NpgsqlCommand(PoolConfigSql, conn))
        await using (var reader = await cfgCmd.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                string pool = reader.GetString(0);
                int? cap = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetInt32(1);
                int? tenantCap = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetInt32(2);
                int stripes = reader.GetInt32(3);
                configs[pool] = new WorkflowInspectedPoolConfig(cap, tenantCap, stripes);
            }
        }

        await using (var sliceCmd = new NpgsqlCommand(PoolSlicesSql, conn))
        await using (var reader = await sliceCmd.ExecuteReaderAsync(cancellationToken))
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

    internal static async ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsAsync(
        NpgsqlDataSource dataSource,
        string? tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.approval_id, wr.run_id, wa.workflow_name, wa.workflow_version, wa.node_key,
                   wa.tenant, wa.scope, wa.generation, wa.opened_at, wa.status,
                   wa.decision_id, wa.actor, wa.decided_at
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.service_schema = ''
              AND ($1::text IS NULL OR wa.tenant = $1)
              AND ($2::boolean OR wa.status = 'Pending')
            ORDER BY wa.opened_at DESC
            LIMIT $3
            """,
            conn);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
        cmd.Parameters.AddWithValue(includeResolved);
        cmd.Parameters.AddWithValue(maxApprovals);

        var items = new List<WorkflowInspectedApproval>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(await ReadInspectedServerApprovalRowAsync(reader, cancellationToken));
        }

        return items;
    }

    internal static async ValueTask<WorkflowInspectedApproval?> FindApprovalAsync(
        NpgsqlDataSource dataSource,
        Guid cursorId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.approval_id, wr.run_id, wa.workflow_name, wa.workflow_version, wa.node_key,
                   wa.tenant, wa.scope, wa.generation, wa.opened_at, wa.status,
                   wa.decision_id, wa.actor, wa.decided_at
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
        cmd.Parameters.AddWithValue(cursorId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? await ReadInspectedServerApprovalRowAsync(reader, cancellationToken)
            : null;
    }

    private static async Task<WorkflowInspectedApproval> ReadInspectedServerApprovalRowAsync(
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        Guid cursorId = reader.GetGuid(0);
        Guid runId = reader.GetGuid(1);
        string wfName = reader.GetString(2);
        int wfVer = reader.GetInt32(3);
        string nodeKey = reader.GetString(4);
        string tenant = reader.GetString(5);
        string scope = reader.GetString(6);
        long generation = reader.GetInt64(7);
        DateTimeOffset openedAt = await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);
        string status = reader.GetString(9);
        Guid? decisionId = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetGuid(10);
        string? actor = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetString(11);
        DateTimeOffset? decidedAt = await reader.IsDBNullAsync(12, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(12, cancellationToken);

        return new WorkflowInspectedApproval(
            CursorId: cursorId,
            RunId: runId,
            Workflow: new VersionedKey(wfName, wfVer),
            NodeKey: nodeKey,
            Tenant: tenant,
            Scope: scope,
            Generation: generation,
            OpenedAt: openedAt,
            Status: status,
            DecisionId: decisionId,
            Actor: actor,
            DecidedAt: decidedAt);
    }

    internal readonly record struct StandaloneJobStatusRow(
        Guid InvocationId,
        Guid WorkId,
        string PayloadText,
        short? OutcomeKind,
        string? ResultRef,
        string? Reason,
        bool HasLease);

    internal readonly record struct WorkflowRunReadRow(
        Guid RunId,
        string DeploymentId,
        string GraphDigest,
        long Generation,
        int Revision,
        ServerWorkflowRunStatus Status,
        string? CurrentNode,
        string StateJson,
        DateTimeOffset StartedAt,
        DateTimeOffset UpdatedAt,
        string? OperationKey);

    internal readonly record struct CrossDomainForwardedRunRow(
        short State,
        string RequestJson,
        string? ReplyJson,
        DateTimeOffset CreatedAt,
        DateTimeOffset UpdatedAt);

    internal readonly record struct InspectedServerRunRow(
        Guid RunId,
        string Tenant,
        string Scope,
        long Generation,
        ServerWorkflowRunStatus Status,
        string? CurrentNode,
        string VisitedJson,
        DateTimeOffset StartedAt,
        DateTimeOffset UpdatedAt);

    internal readonly record struct CarrierHydrationRow(
        string DeploymentId,
        string GraphDigest,
        long Generation,
        int Revision,
        string CurrentNode,
        string? EffectScope,
        string StateJson,
        string LoopsJson,
        string StagedJson,
        string Scope,
        string WorkflowName,
        int WorkflowVersion);
}
