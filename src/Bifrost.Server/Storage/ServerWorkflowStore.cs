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
using Bifrost.Postgres;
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
        PgParamBuilder.For(poolSeed.Parameters)
            .Text(pool)
            .Int(pendingCapacity)
            .Int(tenantPendingCapacity)
            .Text(virtualPolicy)
            .Int(relaxedVersion)
            .Int(relaxedSizingInput)
            .Bool(relaxedExplicit)
            .Int(relaxedStripes)
            .Int(poolLimits.FairnessKey?.Pending)
            .Int(poolLimits.FairnessKey?.Concurrency);
        if (await poolSeed.ExecuteNonQueryAsync(cancellationToken) != 0)
        {
            return;
        }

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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(invocationId)
            .Text(jobScope)
            .Text(pool)
            .Text(operationKey)
            .Bytea(expectedFingerprint)
            .Text(fairnessKey);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async ValueTask<StandaloneJobStatusRow?> ReadJobStatusRowAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid id,
        CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(id);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        Guid invocationId = reader.GetGuid(0);
        Guid workId = reader.GetGuid(1);
        string payloadText = reader.GetString(2);
        short? outcomeKind = PgRowReader.Over(reader).Int16OrNull(3);
        string? resultRef = PgRowReader.Over(reader).StringOrNull(4);
        string? reason = PgRowReader.Over(reader).StringOrNull(5);
        bool hasLease = !PgRowReader.Over(reader).IsNull(6) && !PgRowReader.Over(reader).IsNull(7) && reader.GetBoolean(7);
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
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Uuid(runId);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope);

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
            CurrentNode: PgRowReader.Over(reader).StringOrNull(6),
            StateJson: reader.GetString(7),
            StartedAt: await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken),
            UpdatedAt: await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken),
            OperationKey: PgRowReader.Over(reader).StringOrNull(10));
    }

    internal static async ValueTask ReadRunRowsBatchAsync(
        NpgsqlDataSource dataSource,
        ReadOnlyMemory<WorkflowKernel.RunKey> keys,
        Memory<WorkflowRunReadRow?> outputs,
        CancellationToken cancellationToken)
    {
        outputs.Span.Clear();
        int count = keys.Length;
        if (count == 0)
        {
            return;
        }

        using var columns = PooledUnnestBatch.Open();
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        for (int i = 0; i < count; i++)
        {
            var key = keys.Span[i];
            ords[i] = i;
            tenants[i] = key.Tenant;
            wfNames[i] = key.WorkflowName;
            wfVers[i] = key.WorkflowVersion;
            scopes[i] = key.Scope;
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT u.ord, wr.run_id, wr.deployment_id, wr.graph_digest, wr.generation, wr.revision, wr.status, wr.current_node,
                   COALESCE(cp.state_envelope::text, '{}'), wr.started_at, wr.updated_at, wr.operation_key
            FROM unnest($1::integer[], $2::text[], $3::text[], $4::integer[], $5::text[])
                 AS u(ord, tenant, wf_name, wf_ver, scope)
            JOIN LATERAL (
                SELECT k.run_id, k.deployment_id, k.graph_digest, k.generation, k.revision, k.status, k.current_node,
                       k.started_at, k.updated_at, k.operation_key
                FROM bifrost_server.workflow_run AS k
                WHERE k.tenant = u.tenant
                  AND k.workflow_name = u.wf_name
                  AND k.workflow_version = u.wf_ver
                  AND k.scope >= u.scope
                  AND k.scope <= u.scope
                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                LIMIT 1
            ) AS wr ON TRUE
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            """,
            connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            outputs.Span[ord] = new WorkflowRunReadRow(
                RunId: row.Guid(1),
                DeploymentId: row.String(2),
                GraphDigest: row.String(3),
                Generation: row.Int64(4),
                Revision: row.Int32(5),
                Status: Enum.Parse<ServerWorkflowRunStatus>(row.String(6), ignoreCase: true),
                CurrentNode: row.StringOrNull(7),
                StateJson: row.String(8),
                StartedAt: row.DateTimeOffset(9),
                UpdatedAt: row.DateTimeOffset(10),
                OperationKey: row.StringOrNull(11));
        }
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
        PgParamBuilder.For(cmd.Parameters).Uuid(sourceRunId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new CrossDomainForwardedRunRow(
            State: reader.GetInt16(0),
            RequestJson: reader.GetString(1),
            ReplyJson: PgRowReader.Over(reader).StringOrNull(2),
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var releaseCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.intent
            SET lease_id = NULL,
                lease_expires_at = NULL,
                first_grant_after = $4
            WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND outcome_kind IS NULL
            """,
            conn);
        PgParamBuilder.For(releaseCmd.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .Uuid(leaseId)
            .TimestampTz(recheckAt);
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
    /// The second command in the batch sees permits committed while the first command waited for the intent lock.
    /// An unconfirmed effect rolls the transaction back before another worker can observe the queued retry.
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await using var batch = new NpgsqlBatch(conn, tx);
        var park = new NpgsqlBatchCommand(
            """
            WITH locked_run AS MATERIALIZED (
                SELECT wr.run_tid
                FROM (
                    SELECT k.ctid AS run_tid, k.generation, k.revision, k.status, k.lease_id, k.active_work_id
                    FROM bifrost_server.workflow_run AS k
                    WHERE k.tenant = $1 AND k.workflow_name = $2 AND k.workflow_version = $3
                      AND k.scope >= $4 AND k.scope <= $4
                    ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                    LIMIT 1
                ) AS wr
                WHERE wr.generation = $13 AND wr.revision = $14 AND wr.status = 'Running' AND wr.lease_id IS NULL
                  AND (wr.active_work_id IS NULL OR wr.active_work_id = $7)
                FOR NO KEY UPDATE
            ),
            locked_intent AS MATERIALIZED (
                SELECT i.tenant, i.work_id
                FROM locked_run
                JOIN bifrost_allocation.intent AS i
                  ON i.tenant = $1 AND i.invocation_id = $6 AND i.work_id = $7 AND i.lease_id = $8 AND i.outcome_kind IS NULL
                FOR UPDATE OF i
            ),
            sample AS MATERIALIZED (
                SELECT clock_timestamp() AS now
                FROM locked_intent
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
                CROSS JOIN locked_run AS lr
                WHERE wr.ctid = lr.run_tid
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
            """);
        PgParamBuilder.For(park.Parameters)
            .Text(tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Text(pool)
            .Uuid(invocationId)
            .Uuid(workId)
            .Uuid(leaseId)
            .Int(attempts)
            .Interval(delay)
            .Uuid(Guid.CreateVersion7())
            .Uuid(Guid.CreateVersion7())
            .BigInt(run.Generation)
            .Int(revision);
        batch.BatchCommands.Add(park);
        var unconfirmed = new NpgsqlBatchCommand(ServerStepStore.HasUnconfirmedEffectSql);
        PgParamBuilder.For(unconfirmed.Parameters).Text(tenant).Uuid(invocationId).Uuid(workId);
        batch.BatchCommands.Add(unconfirmed);

        DateTimeOffset due;
        await using (var reader = await batch.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            due = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
            if (!await reader.NextResultAsync(cancellationToken) || !await reader.ReadAsync(cancellationToken) || reader.GetBoolean(0))
            {
                return null;
            }
        }

        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
        PgParamBuilder.For(park.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .Uuid(leaseId)
            .Interval(delay);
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
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        const string tenantSql = """
            WITH open_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       wr.started_at, wr.updated_at, true AS is_open
                FROM (
                    (
                        SELECT wr.*
                        FROM (
                            SELECT pr.tenant, pr.workflow_name, pr.workflow_version, pr.scope, pr.started_at
                            FROM bifrost_server.workflow_parked_run AS pr
                            WHERE pr.tenant COLLATE "C" >= $4::text AND pr.tenant COLLATE "C" <= $4::text
                              AND pr.workflow_name COLLATE "C" = $1 AND pr.workflow_version = $2
                            ORDER BY pr.tenant COLLATE "C", pr.workflow_name COLLATE "C", pr.workflow_version, pr.started_at DESC
                        ) AS pr
                        JOIN bifrost_server.workflow_run AS wr
                          ON wr.tenant = pr.tenant
                         AND wr.workflow_name = pr.workflow_name
                         AND wr.workflow_version = pr.workflow_version
                         AND wr.scope >= pr.scope
                         AND wr.scope <= pr.scope
                        WHERE wr.status IN ('Waiting', 'Paused', 'ReviewRequired')
                        ORDER BY pr.started_at DESC
                        LIMIT $3
                    )
                    UNION ALL
                    (
                        SELECT wr.*
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant COLLATE "C" >= $4::text AND wr.tenant COLLATE "C" <= $4::text
                          AND wr.workflow_name COLLATE "C" = $1 AND wr.workflow_version = $2
                          AND wr.status = 'Running'
                          AND (EXISTS (SELECT 1 FROM bifrost_server.workflow_slot AS ws WHERE ws.tenant = $4::text LIMIT 1)
                               OR EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.tenant = $4::text AND wq.workflow_name = $1 AND wq.workflow_version = $2 LIMIT 1)
                               OR EXISTS (SELECT 1 FROM bifrost_allocation.open_work AS ow WHERE ow.tenant = $4::text LIMIT 1))
                        ORDER BY wr.tenant COLLATE "C" DESC, wr.workflow_name COLLATE "C" DESC, wr.workflow_version DESC, wr.started_at DESC
                        LIMIT $3
                    )
                ) AS wr
                ORDER BY wr.started_at DESC
                LIMIT $3
            ),
            closed_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       wr.started_at, wr.updated_at, false AS is_open
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant COLLATE "C" >= $4::text AND wr.tenant COLLATE "C" <= $4::text
                  AND wr.workflow_name COLLATE "C" = $1 AND wr.workflow_version = $2
                  AND wr.status NOT IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
                ORDER BY wr.tenant COLLATE "C" DESC, wr.workflow_name COLLATE "C" DESC, wr.workflow_version DESC, wr.started_at DESC
                LIMIT GREATEST(0, $3 - (SELECT count(*)::integer FROM open_runs))
            ),
            combined AS (
                SELECT run_id, tenant, scope, generation, status, current_node, started_at, updated_at, is_open
                FROM open_runs
                UNION ALL
                SELECT run_id, tenant, scope, generation, status, current_node, started_at, updated_at, is_open
                FROM closed_runs
            )
            SELECT c.run_id, c.tenant, c.scope, c.generation, c.status, c.current_node,
                   COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text
                             FROM bifrost_server.workflow_checkpoint AS cp
                             WHERE cp.run_id = c.run_id AND cp.node_key IS NOT NULL), '[]') AS visited_json,
                   c.started_at, c.updated_at
            FROM combined AS c
            ORDER BY c.is_open DESC, c.started_at DESC
            """;
        const string allTenantsSql = """
            WITH open_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       wr.started_at, wr.updated_at, true AS is_open
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.workflow_name COLLATE "C" = $1 AND wr.workflow_version = $2
                  AND wr.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
                ORDER BY wr.started_at DESC
                LIMIT $3
            ),
            closed_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       wr.started_at, wr.updated_at, false AS is_open
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.workflow_name = $1 AND wr.workflow_version = $2
                  AND wr.status NOT IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
                ORDER BY wr.started_at DESC
                LIMIT GREATEST(0, $3 - (SELECT count(*)::integer FROM open_runs))
            ),
            combined AS (
                SELECT run_id, tenant, scope, generation, status, current_node, started_at, updated_at, is_open
                FROM open_runs
                UNION ALL
                SELECT run_id, tenant, scope, generation, status, current_node, started_at, updated_at, is_open
                FROM closed_runs
            )
            SELECT c.run_id, c.tenant, c.scope, c.generation, c.status, c.current_node,
                   COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text
                             FROM bifrost_server.workflow_checkpoint AS cp
                             WHERE cp.run_id = c.run_id AND cp.node_key IS NOT NULL), '[]') AS visited_json,
                   c.started_at, c.updated_at
            FROM combined AS c
            ORDER BY c.is_open DESC, c.started_at DESC
            """;
        await using var cmd = new NpgsqlCommand(tenant is not null ? tenantSql : allTenantsSql, connection);
        var builder = PgParamBuilder.For(cmd.Parameters)
            .Text(workflow.Name)
            .Int(workflow.Version)
            .Int(maxRuns);
        if (tenant is not null)
        {
            builder.Text(tenant);
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            runs.Add(new InspectedServerRunRow(
                RunId: reader.GetGuid(0),
                Tenant: reader.GetString(1),
                Scope: reader.GetString(2),
                Generation: reader.GetInt64(3),
                Status: Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(4), ignoreCase: true),
                CurrentNode: PgRowReader.Over(reader).StringOrNull(5),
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT $1, u.s, 1
            FROM unnest($2::text[]) AS u(s)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            conn);
        using var scopeColumn = PooledUnnestColumn<string>.WrapBorrowed(scopes);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Array(NpgsqlDbType.Text, scopeColumn);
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
        PgParamBuilder.For(genCmd.Parameters)
            .Text(tenant)
            .Text(allocatorScope);
        await genCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task VerifyAdmissionDeadlineBeforeCommitAsync(
        NpgsqlTransaction tx,
        DateTimeOffset admissionDeadline,
        CancellationToken cancellationToken)
    {
        await using var check = new NpgsqlCommand("SELECT clock_timestamp() < $1", tx.Connection, tx);
        PgParamBuilder.For(check.Parameters).TimestampTz(admissionDeadline);
        if (await check.ExecuteScalarAsync(cancellationToken) is not true)
        {
            throw new TimeoutException("Workflow admission deadline elapsed before commit.");
        }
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
        PgParamBuilder.For(insertCmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .Uuid(runId)
            .Text(deploymentId)
            .Text(graphDigest)
            .Text(status.ToString())
            .Text(nextNode)
            .Text(operationKey);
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
            VALUES ($1, $2, $3, $4, $5, $6, $7, false, $8)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO UPDATE
            SET payload = saved.payload
            WHERE saved.signal_name = EXCLUDED.signal_name
              AND (saved.payload = EXCLUDED.payload OR saved.payload::jsonb = EXCLUDED.payload::jsonb)
            """,
            tx.Connection,
            tx);
        PgParamBuilder.For(sigCmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .Text(deduplicationId)
            .Text(signalName)
            .Text(payloadJson)
            .Text(payloadSha256Hex);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
        PgParamBuilder.For(quarantineCmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .Text(ServerWorkflowRunStatus.ReviewRequired.ToString())
            .BigInt(expectedGeneration)
            .Uuid(requiredWorkId)
            .Uuid(requiredLeaseId);
        return await quarantineCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async ValueTask<bool> IsStepLeaseStillActiveAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        Guid leaseId,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .Uuid(leaseId);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .BigInt(expectedGeneration)
            .Uuid(requiredWorkId)
            .Uuid(requiredLeaseId);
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
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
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
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(runId)
            .Int(revision)
            .BigInt(generation)
            .Text(nodeKey)
            .Text(effectScope)
            .Text(stateJson)
            .Text(loopsJson)
            .Text(stagedJson);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
                          SELECT regexp_match(i.scope, '^wf:(.+?)@([0-9]{1,10}):(.+)$') AS m
                          OFFSET 0
                      ) AS pc
                      CROSS JOIN LATERAL (
                          SELECT pc.m[1] COLLATE "C" AS wf_name,
                                 CASE WHEN pc.m[2]::bigint <= 2147483647 THEN pc.m[2]::int END AS wf_ver,
                                 pc.m[3] COLLATE "C" AS wf_scope
                          OFFSET 0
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
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        if (kernelLease || lookupByIntent)
        {
            PgParamBuilder.For(cmd.Parameters).Uuid(workId);
        }
        else
        {
            PgParamBuilder.For(cmd.Parameters)
                .Text(workflowName ?? throw new ArgumentNullException(nameof(workflowName)))
                .Int(workflowVersion)
                .Text(workflowScope ?? throw new ArgumentNullException(nameof(workflowScope)));
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (PgRowReader.Over(reader).IsNull(4) || PgRowReader.Over(reader).IsNull(8))
        {
            return null;
        }

        return new CarrierHydrationRow(
            DeploymentId: reader.GetString(0),
            GraphDigest: reader.GetString(1),
            Generation: reader.GetInt64(2),
            Revision: reader.GetInt32(3),
            CurrentNode: reader.GetString(4),
            EffectScope: PgRowReader.Over(reader).StringOrNull(5),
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

        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using (var cfgCmd = new NpgsqlCommand(PoolConfigSql, conn))
        await using (var reader = await cfgCmd.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                string pool = reader.GetString(0);
                int? cap = PgRowReader.Over(reader).Int32OrNull(1);
                int? tenantCap = PgRowReader.Over(reader).Int32OrNull(2);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Bool(includeResolved)
            .Int(maxApprovals);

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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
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
        PgParamBuilder.For(cmd.Parameters).Uuid(cursorId);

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
        Guid? decisionId = PgRowReader.Over(reader).GuidOrNull(10);
        string? actor = PgRowReader.Over(reader).StringOrNull(11);
        DateTimeOffset? decidedAt = PgRowReader.Over(reader).IsNull(12) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(12, cancellationToken);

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
