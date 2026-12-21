// =============================================================================
// <copyright file="ServerStepStore.Workflows.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Data;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

public sealed partial class ServerStepStore
{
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

    private const string PoolConfigSql = """
        SELECT p.pool, p.workflow_capacity, p.workflow_tenant_capacity, p.relaxed_stripes
        FROM bifrost_allocation.pool p;
        """;

    internal sealed class WorkflowCommand(NpgsqlCommand command) : IAsyncDisposable
    {
        internal Task<NpgsqlDataReader> ExecuteReaderAsync(CancellationToken token) => command.ExecuteReaderAsync(token);

        internal Task<int> ExecuteNonQueryAsync(CancellationToken token) => command.ExecuteNonQueryAsync(token);

        internal Task<object?> ExecuteScalarAsync(CancellationToken token) => command.ExecuteScalarAsync(token);

        public ValueTask DisposeAsync() => command.DisposeAsync();
    }

    /// <summary>
    /// Writes the pool row of one served pool with its capacities and dispatch topology, once. A stored pool with
    /// another topology stops the host.
    /// </summary>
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

    internal static WorkflowCommand ReadSystemIdentifier(NpgsqlConnection connection)
    {
        var identity = new NpgsqlCommand("SELECT system_identifier::text FROM pg_control_system()", connection);
        return new WorkflowCommand(identity);
    }

    internal static WorkflowCommand CheckStandaloneReplay(
        NpgsqlConnection conn,
        string tenant,
        Guid invocationId,
        string jobScope,
        string defaultPool,
        string operationKey,
        byte[] expectedFingerprint,
        string? fairnessKey)
    {
        var cmd = new NpgsqlCommand(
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
        cmd.Parameters.AddWithValue(defaultPool);
        cmd.Parameters.AddWithValue(operationKey);
        cmd.Parameters.AddWithValue(expectedFingerprint);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)fairnessKey ?? DBNull.Value });
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadJobStatus(NpgsqlConnection connection, string tenant, Guid id)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadStartKey(NpgsqlDataSource dataSource, string tenant, Guid runId)
    {
        var command = dataSource.CreateCommand("""
            SELECT operation_key FROM bifrost_server.workflow_run WHERE tenant = $1 AND run_id = $2
            """);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(runId);
        return new WorkflowCommand(command);
    }

    internal static WorkflowCommand ReadRunHead(
        NpgsqlConnection connection,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReleaseDeferredIntent(NpgsqlConnection conn, string tenant, Guid workId, Guid leaseId, DateTimeOffset recheckAt)
    {
        var releaseCmd = new NpgsqlCommand(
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
        return new WorkflowCommand(releaseCmd);
    }

    internal static WorkflowCommand InspectRuns(
        NpgsqlConnection connection,
        string workflowName,
        int workflowVersion,
        int maxRuns,
        string? tenant)
    {
        var cmd = new NpgsqlCommand(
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
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(maxRuns);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand EnsureGenerationScopes(NpgsqlConnection conn, string tenant, string[] scopes)
    {
        var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT $1, u.s, 1
            FROM unnest($2::text[]) AS u(s)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand SeedGeneration(NpgsqlConnection connection, NpgsqlTransaction tx, string tenant, string allocatorScope)
    {
        var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            connection,
            tx);
        genCmd.Parameters.AddWithValue(tenant);
        genCmd.Parameters.AddWithValue(allocatorScope);
        return new WorkflowCommand(genCmd);
    }

    internal static WorkflowCommand InsertWorkflowRun(
        NpgsqlConnection connection,
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid runId,
        string deploymentId,
        string graphDigest,
        string status,
        string? nextNode,
        string? operationKey,
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? records)
    {
        var insertCmd = new NpgsqlCommand(
            """
            WITH stamp AS MATERIALIZED (SELECT clock_timestamp() AS sampled_at),
            seeded AS (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id,
                    deployment_id, graph_digest, generation, revision, status, current_node,
                    operation_key, started_at, updated_at
                )
                SELECT $1, $2, $3, $4, $5, $6, $7, 1, 1, $8, $9, $10, sampled_at, sampled_at
                FROM stamp
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                RETURNING *
            )
            SELECT true, CASE WHEN $11 IS NOT NULL THEN bifrost_server.kernel_side_records_v1(
                started_at, ARRAY[0], ARRAY[run_id], ARRAY[0], ARRAY[tenant], ARRAY[workflow_name],
                ARRAY[workflow_version], ARRAY[scope], ARRAY[generation], ARRAY[0],
                $11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22) END
            FROM seeded
            """,
            connection,
            tx);
        insertCmd.Parameters.AddWithValue(tenant);
        insertCmd.Parameters.AddWithValue(workflowName);
        insertCmd.Parameters.AddWithValue(workflowVersion);
        insertCmd.Parameters.AddWithValue(scope);
        insertCmd.Parameters.AddWithValue(runId);
        insertCmd.Parameters.AddWithValue(deploymentId);
        insertCmd.Parameters.AddWithValue(graphDigest);
        insertCmd.Parameters.AddWithValue(status);
        insertCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nextNode ?? DBNull.Value });
        insertCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)operationKey ?? DBNull.Value });
        var sides = new WorkflowKernel.KernelSideArrays();
        sides.Add(0, records);
        sides.AddTo(insertCmd);
        return new WorkflowCommand(insertCmd);
    }

    internal static WorkflowCommand InsertInitialSignal(
        NpgsqlConnection connection,
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deliveryId,
        string signalName,
        string initialPayload,
        string payloadDigest)
    {
        var sigCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_signal AS saved
                (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload, consumed, payload_sha256)
            VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, false, $8)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO UPDATE
            SET payload = saved.payload
            WHERE saved.payload = EXCLUDED.payload AND saved.signal_name = EXCLUDED.signal_name
            """,
            connection,
            tx);
        sigCmd.Parameters.AddWithValue(tenant);
        sigCmd.Parameters.AddWithValue(workflowName);
        sigCmd.Parameters.AddWithValue(workflowVersion);
        sigCmd.Parameters.AddWithValue(scope);
        sigCmd.Parameters.AddWithValue(deliveryId);
        sigCmd.Parameters.AddWithValue(signalName);
        sigCmd.Parameters.AddWithValue(initialPayload);
        sigCmd.Parameters.AddWithValue(payloadDigest);
        return new WorkflowCommand(sigCmd);
    }

    internal static WorkflowCommand QuarantineStep(
        NpgsqlConnection conn,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId)
    {
        var quarantineCmd = new NpgsqlCommand(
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
        return new WorkflowCommand(quarantineCmd);
    }

    internal static WorkflowCommand CheckActiveLease(NpgsqlConnection conn, string tenant, Guid workId, Guid leaseId)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand FailWorkflow(
        NpgsqlConnection conn,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand AppendCheckpoint(
        NpgsqlTransaction tx,
        Guid runId,
        int revision,
        long generation,
        string? nodeKey,
        string? effectScope,
        string stateJson,
        string loopsJson,
        string? stagedJson)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadCarrierPayload(
        NpgsqlConnection conn,
        string tenant,
        bool kernelLease,
        bool lookupByIntent,
        Guid workId,
        ServerWorkflowRuntime.DispatchedGrantPayload? stub)
    {
        var cmd = new NpgsqlCommand(
            kernelLease
                ? """
                  SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                         COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'), r.staged_dispatch::text,
                         r.scope, r.workflow_name, r.workflow_version
                  FROM bifrost_server.workflow_slot AS s
                  JOIN bifrost_server.workflow_run AS r
                    ON r.tenant = s.tenant
                   AND r.workflow_name = s.workflow_name
                   AND r.workflow_version = s.workflow_version
                   AND r.scope = s.scope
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
                      JOIN bifrost_server.workflow_run AS r
                        ON r.tenant = i.tenant
                       AND ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) = i.scope
                       AND r.generation = i.generation
                      LEFT JOIN LATERAL (
                          SELECT wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
                          FROM bifrost_server.workflow_checkpoint AS wc
                          WHERE wc.run_id = r.run_id
                          ORDER BY wc.revision DESC
                          LIMIT 1
                      ) AS cp ON TRUE
                      WHERE i.tenant = $1
                        AND i.work_id = $2
                        AND r.status = 'Running'
                      """
                    : """
                      SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                             COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                             COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text),
                             r.scope, r.workflow_name, r.workflow_version
                      FROM bifrost_server.workflow_run AS r
                      LEFT JOIN LATERAL (
                          SELECT wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
                          FROM bifrost_server.workflow_checkpoint AS wc
                          WHERE wc.run_id = r.run_id
                          ORDER BY wc.revision DESC
                          LIMIT 1
                      ) AS cp ON TRUE
                      WHERE r.tenant = $1
                        AND r.workflow_name = $2
                        AND r.workflow_version = $3
                        AND r.scope = $4
                        AND r.status = 'Running'
                      """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        if (kernelLease || lookupByIntent)
        {
            cmd.Parameters.AddWithValue(workId);
        }
        else
        {
            cmd.Parameters.AddWithValue(stub!.WorkflowName!);
            cmd.Parameters.AddWithValue(stub.EffectiveWorkflowVersion);
            cmd.Parameters.AddWithValue(stub.WorkflowScope!);
        }

        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadPoolConfiguration(NpgsqlConnection conn)
    {
        var cfgCmd = new NpgsqlCommand(PoolConfigSql, conn);
        return new WorkflowCommand(cfgCmd);
    }

    internal static WorkflowCommand ReadPoolSlices(NpgsqlConnection conn)
    {
        var sliceCmd = new NpgsqlCommand(PoolSlicesSql, conn);
        return new WorkflowCommand(sliceCmd);
    }

    internal static WorkflowCommand ReadApprovalQueue(NpgsqlConnection conn, string? tenant, bool includeResolved, int maxApprovals)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }

    internal static WorkflowCommand ReadApproval(NpgsqlConnection conn, Guid cursorId)
    {
        var cmd = new NpgsqlCommand(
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
        return new WorkflowCommand(cmd);
    }
}
