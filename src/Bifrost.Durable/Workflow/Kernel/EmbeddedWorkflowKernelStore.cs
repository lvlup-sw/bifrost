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
using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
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
    Guid? StopDecisionId,
    bool DerivedHistory = true);

internal sealed record StoredKernelCheckpointRow(
    int Revision,
    long Generation,
    string NodeKey,
    string EffectScope,
    string StateJson,
    string LoopsJson,
    EmbeddedKernelStagedDispatch? StagedDispatch,
    DateTimeOffset RecordedAt);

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
    private const string SeedPoolSql = """
        WITH upserted AS (
            INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ($1, $2, $3, NULLIF($4, ''))
            ON CONFLICT (pool) DO UPDATE
            SET workflow_capacity = EXCLUDED.workflow_capacity,
                workflow_tenant_capacity = EXCLUDED.workflow_tenant_capacity,
                virtual_policy = EXCLUDED.virtual_policy
            WHERE bifrost_allocation.pool.workflow_capacity IS NULL
               OR (bifrost_allocation.pool.active_count = 0
                   AND bifrost_allocation.pool.relaxed_version = 0
                   AND coalesce(bifrost_allocation.pool.fairness_pending, 0) = 0
                   AND coalesce(bifrost_allocation.pool.fairness_concurrency, 0) = 0
                   AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.open_work WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_slot WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue WHERE pool = $1))
            RETURNING workflow_capacity,
                      workflow_tenant_capacity,
                      COALESCE(virtual_policy, '') AS virtual_policy,
                      relaxed_version::integer AS relaxed_version,
                      coalesce(fairness_pending, 0)::integer AS fairness_pending,
                      coalesce(fairness_concurrency, 0)::integer AS fairness_concurrency
        )
        SELECT u.workflow_capacity,
               u.workflow_tenant_capacity,
               u.virtual_policy,
               u.relaxed_version,
               u.fairness_pending,
               u.fairness_concurrency
        FROM upserted AS u
        UNION ALL
        SELECT p.workflow_capacity,
               p.workflow_tenant_capacity,
               COALESCE(p.virtual_policy, ''),
               p.relaxed_version::integer,
               coalesce(p.fairness_pending, 0)::integer,
               coalesce(p.fairness_concurrency, 0)::integer
        FROM bifrost_allocation.pool AS p
        WHERE p.pool = $1
          AND NOT EXISTS (SELECT 1 FROM upserted)
        """;

    private const string LockKernelLeasesForRenewalSql = """
        WITH input AS (
            SELECT DISTINCT tenant COLLATE "C" AS tenant, wf_name COLLATE "C" AS wf_name, wf_ver, scope COLLATE "C" AS scope, work_id, lease_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id)
            ORDER BY 1, 2, 3, 4
        )
        SELECT 1
        FROM input AS inp
        CROSS JOIN LATERAL (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.status = 'Running'
              AND wr.active_work_id = inp.work_id
              AND wr.lease_id = inp.lease_id
            FOR NO KEY UPDATE
        ) AS locked
        """;

    private const string RenewKernelLeasesSql = """
        WITH input AS (
            SELECT tenant, wf_name, wf_ver, scope, work_id, lease_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id)
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_expires_at = clock_timestamp() + $7
        FROM input AS inp
        WHERE wr.tenant = inp.tenant
          AND wr.workflow_name = inp.wf_name
          AND wr.workflow_version = inp.wf_ver
          AND wr.scope = inp.scope
          AND wr.status = 'Running'
          AND wr.active_work_id = inp.work_id
          AND wr.lease_id = inp.lease_id
          AND wr.lease_expires_at > clock_timestamp()
          AND EXISTS (
              SELECT 1
              FROM bifrost_allocation.generation AS g
              WHERE g.tenant = wr.tenant
                AND g.scope = wr.scope
                AND g.generation = wr.generation)
        RETURNING wr.active_work_id
        """;

    private const string ExpireOwnedKernelLeasesSql = """
        WITH input AS (
            SELECT tenant, wf_name, wf_ver, scope, work_id, lease_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id)
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_expires_at = clock_timestamp() - interval '1 millisecond'
        FROM input AS inp
        WHERE wr.tenant = inp.tenant
          AND wr.workflow_name = inp.wf_name
          AND wr.workflow_version = inp.wf_ver
          AND wr.scope = inp.scope
          AND wr.status = 'Running'
          AND wr.active_work_id = inp.work_id
          AND wr.lease_id = inp.lease_id
        """;

    private const string IsRunClosedOrSupersededSql = """
        SELECT NOT EXISTS (
            SELECT 1
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = $1
              AND g.scope = $2
              AND g.generation = $3)
        OR NOT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = $4
              AND wr.workflow_version = $5
              AND wr.scope = $2
              AND wr.generation = $3
              AND wr.status IN ('Running', 'Waiting', 'Paused'))
        """;

    internal const string KernelRunRerunRefusalReason = "kernel-run-rerun-unsupported";

    /// <summary>The message when a stopped run names no activation. A pinned run never takes the current activation in its place.</summary>
    private const string StoppedRunNamesNoActivation = "The stopped workflow run names no activation, and a pinned run never takes the current activation.";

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
            (NULLIF(wr.run_origin, '')::jsonb->'initial')::text,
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

    /// <summary>
    /// Reads one run by its key. A start in the transaction of the caller reads it before each insert. The scope range,
    /// the order and the limit pin <c>workflow_run_pkey</c> on a store without statistics, as the kernel functions do.
    /// </summary>
    internal const string ReadKernelRunByKeySql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope >= $4
          AND wr.scope <= $4
        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
        LIMIT 1
        """;

    private const string ReadKernelRunByRunIdSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.tenant = $2
          AND wr.scope = $3
          AND wr.run_id = $4
        """;

    /// <summary>
    /// Reads the run of a delivery id through <c>workflow_run_delivery_idx</c>. The partial index requires a non-null origin,
    /// and <c>OFFSET 0</c> keeps owner conditions out of the subquery. Without the fence, a store without statistics gives
    /// <c>workflow_run_by_workflow_idx</c> the same estimated cost, and the read then visits each run of the workflow.
    /// </summary>
    internal const string ReadKernelRunByDeliveryIdSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM (
            SELECT delivered.*
            FROM bifrost_server.workflow_run AS delivered
            WHERE delivered.run_origin IS NOT NULL
              AND (NULLIF(delivered.run_origin, '')::jsonb->>'d') COLLATE "C" = $5
            OFFSET 0) AS wr
        WHERE wr.service_schema = $1
          AND wr.tenant = $2
          AND wr.workflow_name = $3
          AND wr.workflow_version = $4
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

    private const string ReadOpenInspectedKernelRunsByTenantSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM (
            (
                SELECT wr.*
                FROM (
                    SELECT pr.tenant, pr.workflow_name, pr.workflow_version, pr.scope, pr.started_at
                    FROM bifrost_server.workflow_parked_run AS pr
                    WHERE pr.tenant COLLATE "C" >= $4
                      AND pr.tenant COLLATE "C" <= $4
                      AND pr.workflow_name COLLATE "C" = $2
                      AND pr.workflow_version = $3
                      AND pr.scope NOT LIKE E'%\x1ffork:%'
                    ORDER BY pr.tenant COLLATE "C", pr.workflow_name COLLATE "C", pr.workflow_version, pr.started_at DESC
                ) AS pr
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = pr.tenant
                 AND wr.workflow_name = pr.workflow_name
                 AND wr.workflow_version = pr.workflow_version
                 AND wr.scope >= pr.scope
                 AND wr.scope <= pr.scope
                WHERE wr.service_schema = $1
                  AND wr.status IN ('Waiting', 'Paused')
                ORDER BY pr.started_at DESC
                LIMIT $5
            )
            UNION ALL
            (
                SELECT wr.*
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant COLLATE "C" >= $4
                  AND wr.tenant COLLATE "C" <= $4
                  AND wr.workflow_name COLLATE "C" = $2
                  AND wr.workflow_version = $3
                  AND wr.service_schema = $1
                  AND wr.scope NOT LIKE E'%\x1ffork:%'
                  AND wr.status = 'Running'
                  AND (EXISTS (SELECT 1 FROM bifrost_server.workflow_slot AS ws WHERE ws.tenant = $4 LIMIT 1)
                       OR EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.tenant = $4 AND wq.workflow_name = $2 AND wq.workflow_version = $3 LIMIT 1)
                       OR EXISTS (SELECT 1 FROM bifrost_allocation.open_work AS ow WHERE ow.tenant = $4 LIMIT 1))
                ORDER BY wr.tenant COLLATE "C" DESC, wr.workflow_name COLLATE "C" DESC, wr.workflow_version DESC, wr.started_at DESC
                LIMIT $5
            )
        ) AS wr
        ORDER BY wr.started_at DESC
        LIMIT $5
        """;

    private const string ReadOpenInspectedKernelRunsAllTenantsSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.service_schema = $1
          AND wr.scope NOT LIKE E'%\x1ffork:%'
          AND wr.status IN ('Running', 'Waiting', 'Paused')
        ORDER BY wr.started_at DESC
        LIMIT $4
        """;

    private const string ReadClosedInspectedKernelRunsByTenantSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.tenant COLLATE "C" >= $4
          AND wr.tenant COLLATE "C" <= $4
          AND wr.workflow_name COLLATE "C" = $2
          AND wr.workflow_version = $3
          AND wr.service_schema = $1
          AND wr.scope NOT LIKE E'%\x1ffork:%'
          AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
        ORDER BY wr.tenant COLLATE "C" DESC, wr.workflow_name COLLATE "C" DESC, wr.workflow_version DESC, wr.started_at DESC
        LIMIT $5
        """;

    private const string ReadClosedInspectedKernelRunsAllTenantsSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.service_schema = $1
          AND wr.scope NOT LIKE E'%\x1ffork:%'
          AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
        ORDER BY wr.started_at DESC
        LIMIT $4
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
          AND ((wr.staged_dispatch IS NOT NULL AND NULLIF(wr.staged_dispatch, '')::jsonb->>'i' = $4)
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
          AND (wq.invocation_id = $3 OR NULLIF(wr.staged_dispatch, '')::jsonb->>'i' = $4)
        LIMIT 1
        """;

    private const string ReadCheckpointKernelWorkByInvocationIdSql =
        "SELECT wc.revision, wc.node_key, wc.state_envelope::text, wc.staged_dispatch::text, wc.recorded_at, " +
        "(SELECT later_cp.node_key FROM bifrost_server.workflow_checkpoint AS later_cp WHERE later_cp.run_id = wr.run_id AND later_cp.revision > wc.revision AND later_cp.node_key IS NOT NULL ORDER BY later_cp.revision ASC LIMIT 1) AS next_step_node, " +
        "(SELECT (NULLIF(next_cp.staged_dispatch, '')::jsonb->>'po')::int FROM bifrost_server.workflow_checkpoint AS next_cp WHERE next_cp.run_id = wr.run_id AND next_cp.revision = wc.revision + 1) AS recorded_prev_outcome, " +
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
          AND NULLIF(wc.staged_dispatch, '')::jsonb->>'i' = $3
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

    /// <summary>
    /// Reads one <c>clock_timestamp()</c> sample at the start of the embedded host. The host plans with the database
    /// clock (U-16), and this sample is the first one it has before any kernel call returns a later sample.
    /// </summary>
    internal static async Task<DateTimeOffset> ReadDatabaseTimeAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT clock_timestamp()", connection);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        _ = await reader.ReadAsync(cancellationToken);
        return PgRowReader.Over(reader).DateTimeOffset(0);
    }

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

        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await IsWorkflowSchemaPresentAsync(dataSource, connScope.Connection, null, cancellationToken);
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

        return ReadStoredKernelRunColumns(reader, 0);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await TryReadKernelRunAsync(dataSource, connScope.Connection, null, tenant, workflowName, workflowVersion, scope, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(tenant)
            .Text(scope)
            .Uuid(runId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ReadStoredKernelRunColumns(reader, 0);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await TryReadKernelRunByDeliveryIdOnConnectionAsync(
            dataSource, connScope.Connection, null, serviceSchema, tenant, workflowName, workflowVersion, deliveryId, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(deliveryId.ToString("D"));

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ReadStoredKernelRunColumns(reader, 0);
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
        var conn = transaction.Connection ?? throw new InvalidOperationException("Transaction has no open connection.");
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        var locked = await TryLockKernelRunForCancelAsync(conn, transaction, run, serviceSchema, cancellationToken);
        if (locked is not { } row)
        {
            return null;
        }

        if (row.RunId != WorkflowRunDocument.Key(run) ||
            row.Generation != run.Generation ||
            !string.Equals(row.GraphDigest, run.GraphDigest, StringComparison.Ordinal) ||
            !string.Equals(row.DeploymentId, run.ActivationId, StringComparison.Ordinal))
        {
            return null;
        }

        bool canCancel = activeGeneration == run.Generation &&
            (string.Equals(row.Status, "Running", StringComparison.Ordinal) || string.Equals(row.Status, "Waiting", StringComparison.Ordinal));
        if (canCancel)
        {
            await ApplyKernelRunCancellationAsync(
                conn,
                transaction,
                run,
                row.Generation,
                row.Revision,
                row.DeploymentId,
                row.ActiveWorkId,
                decisionId,
                actor,
                reason,
                cancellationToken);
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

    private static async ValueTask<(Guid RunId, long Generation, int Revision, string Status, Guid? ActiveWorkId, string GraphDigest, string DeploymentId)?> TryLockKernelRunForCancelAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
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
        PgParamBuilder.For(lockCmd.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .Text(serviceSchema);

        await using var reader = await lockCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return (row.Guid(0), row.Int64(1), row.Int32(2), row.String(3), row.GuidOrNull(4), row.String(5), row.String(6));
    }

    private static async Task ApplyKernelRunCancellationAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        long generation,
        int revision,
        string deploymentId,
        Guid? activeWorkId,
        Guid decisionId,
        string actor,
        string reason,
        CancellationToken cancellationToken)
    {
        if (activeWorkId is { } workId)
        {
            await ReleaseSingleKernelSlotAsync(conn, transaction, run.Tenant, workId, cancellationToken);
        }

        await DeleteRunQueueEntriesAsync(conn, transaction, run, cancellationToken);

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
                       COALESCE(prev.state_envelope, '{}'),
                       COALESCE(prev.loop_iterations, '{}'),
                       NULL,
                       c.updated_at
                FROM closed AS c
                LEFT JOIN bifrost_server.workflow_checkpoint AS prev
                  ON prev.run_id = c.run_id
                 AND prev.revision = $9
            ),
            ev AS (
                INSERT INTO bifrost_server.workflow_operator_event
                    (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision, target_node, target_deployment_id, recorded_at, history_rev)
                SELECT $1, $2, $3, $4, 'Cancel', $6, $7, $8, $8, $11, NULL, $10, c.updated_at, $9
                FROM closed AS c
            )
            SELECT 1 FROM closed
            """,
            conn,
            transaction);
        PgParamBuilder.For(cancelCmd.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .Uuid(decisionId)
            .Text(actor)
            .Text(reason)
            .BigInt(generation)
            .Int(revision)
            .Text(deploymentId)
            .Int(nextRevision);
        await cancelCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task ReleaseSingleKernelSlotAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken)
    {
        using var tenantCol = PooledUnnestColumn<string>.Rent(1);
        tenantCol[0] = tenant;
        using var workCol = PooledUnnestColumn<Guid>.Rent(1);
        workCol[0] = workId;
        using var leaseCol = PooledUnnestColumn<Guid>.Rent(1);
        leaseCol[0] = Guid.Empty;
        await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v2($1, $2, $3, true)", conn, transaction);
        PgParamBuilder.For(releaseCmd.Parameters)
            .Array(NpgsqlDbType.Text, tenantCol)
            .Array(NpgsqlDbType.Uuid, workCol)
            .Array(NpgsqlDbType.Uuid, leaseCol);
        _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
    }

    private static async Task DeleteRunQueueEntriesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        CancellationToken cancellationToken)
    {
        await using var deleteQueue = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
            """,
            conn,
            transaction);
        PgParamBuilder.For(deleteQueue.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope);
        await deleteQueue.ExecuteNonQueryAsync(cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(scope)
            .BigInt(minGeneration);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(tenant)
            .Text(scope)
            .BigInt(generation);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<int> ProbeObservedScopeModesAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string workflowName,
        int workflowVersion,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        int modes = 0;
        if (await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            await using var cmd = new NpgsqlCommand(ProbeObservedScopeModesSql, conn);
            PgParamBuilder.For(cmd.Parameters)
                .Text(serviceSchema)
                .Text(workflowName)
                .Int(workflowVersion);
            modes = Convert.ToInt32(await cmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
        }

        if (!string.IsNullOrWhiteSpace(serviceSchema) &&
            await HasDeliveryReceiptForServiceSchemaAsync(conn, serviceSchema, cancellationToken))
        {
            modes |= 8;
        }

        return modes;
    }

    private static async ValueTask<bool> HasDeliveryReceiptForServiceSchemaAsync(
        NpgsqlConnection conn,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        await using var docTableCmd = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_delivery_receipt') IS NOT NULL",
            conn);
        if (await docTableCmd.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return false;
        }

        await using var hasDocCmd = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM bifrost_server.workflow_delivery_receipt WHERE service_schema = $1 LIMIT 1)",
            conn);
        PgParamBuilder.For(hasDocCmd.Parameters).Text(serviceSchema);
        return await hasDocCmd.ExecuteScalarAsync(cancellationToken) is true;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .Int((int)Math.Clamp(afterRevision, 0L, int.MaxValue))
            .Int(maxRows);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            var staged = DeserializeStagedDispatch(row.StringOrNull(6));
            rows.Add(new StoredKernelCheckpointRow(
                row.Int32(0),
                row.Int64(1),
                row.String(2),
                row.String(3),
                row.String(4),
                row.String(5),
                staged,
                row.DateTimeOffset(7)));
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connScope.Connection, null, cancellationToken))
        {
            return [];
        }

        return await ReadKernelCheckpointsAsync(connScope.Connection, null, tenant, workflowName, workflowVersion, scope, 0, 10_000, cancellationToken);
    }

    internal static async Task<(List<WorkflowInspectedRun> Open, List<WorkflowInspectedRun> Closed)> ReadInspectedKernelRunsAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string? tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return ([], []);
        }

        await using var tx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var open = await ReadInspectedKernelRunPageAsync(
            conn,
            tx.Transaction,
            tenant is not null ? ReadOpenInspectedKernelRunsByTenantSql : ReadOpenInspectedKernelRunsAllTenantsSql,
            serviceSchema,
            workflow,
            tenant,
            maxRuns,
            cancellationToken);
        var closed = open.Count < maxRuns
            ? await ReadInspectedKernelRunPageAsync(
                conn,
                tx.Transaction,
                tenant is not null ? ReadClosedInspectedKernelRunsByTenantSql : ReadClosedInspectedKernelRunsAllTenantsSql,
                serviceSchema,
                workflow,
                tenant,
                maxRuns - open.Count,
                cancellationToken)
            : [];

        await FencedCommit.CommitAsync(tx, cancellationToken);
        return (open, closed);
    }

    private static async Task<List<WorkflowInspectedRun>> ReadInspectedKernelRunPageAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string sql,
        string serviceSchema,
        VersionedKey workflow,
        string? tenant,
        int limit,
        CancellationToken cancellationToken)
    {
        var page = new List<WorkflowInspectedRun>();
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        var parameters = PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(workflow.Name)
            .Int(workflow.Version);
        if (tenant is not null)
        {
            parameters.Text(tenant);
        }

        parameters.Int(limit);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            page.Add(MapInspectedRun(ReadStoredKernelRunColumns(reader, 0)));
        }

        return page;
    }

    internal static async Task<List<(string ActivationId, string GraphDigest, VersionedKey Workflow, string NextNode)>> ReadUnfinishedKernelRunsForCensusAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string? tenant,
        string? activationId,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        var rows = new List<(string, string, VersionedKey, string)>();
        await using var cmd = new NpgsqlCommand(ReadUnfinishedKernelRunsForCensusSql, conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(tenant)
            .Text(activationId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            rows.Add((
                row.String(0),
                row.String(1),
                new VersionedKey(row.String(2), row.Int32(3)),
                row.String(4)));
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        if (!await IsAttemptEventTablePresentAsync(conn, cancellationToken))
        {
            return result;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(workId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            result.TryAdd(row.Int32(0), row.DateTimeOffset(1));
        }

        return result;
    }

    private static async ValueTask<bool> IsAttemptEventTablePresentAsync(
        NpgsqlConnection conn,
        CancellationToken cancellationToken)
    {
        await using var checkCmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_attempt_event') IS NOT NULL", conn);
        return await checkCmd.ExecuteScalarAsync(cancellationToken) is true;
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await TryResolveKernelWorkByWorkIdAsync(
            dataSource,
            connScope.Connection,
            null,
            serviceSchema,
            tenant,
            workId,
            cancellationToken,
            includeRetriedHistory);
    }

    internal static async ValueTask<ResolvedKernelWork?> TryResolveKernelWorkByWorkIdAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken,
        bool includeRetriedHistory = false)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        if (await TryReadActiveSlotByWorkIdAsync(conn, transaction, tenant, workId, serviceSchema, cancellationToken) is { } activeWork)
        {
            return activeWork;
        }

        if (await TryReadParkedRetryByWorkIdAsync(conn, transaction, tenant, serviceSchema, workId, cancellationToken) is { } parkedWork)
        {
            return parkedWork;
        }

        if (await TryReadStoppedWorkByWorkIdAsync(conn, transaction, tenant, workId, serviceSchema, cancellationToken) is { } stoppedWork)
        {
            return stoppedWork;
        }

        if (includeRetriedHistory &&
            await TryReadRetriedHistoryByWorkIdAsync(conn, transaction, tenant, workId, serviceSchema, cancellationToken) is { } historyWork)
        {
            return historyWork;
        }

        return await TryReadSettledWorkByWorkIdAsync(conn, transaction, tenant, serviceSchema, workId, cancellationToken);
    }

    private static async ValueTask<ResolvedKernelWork?> TryReadActiveSlotByWorkIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        Guid workId,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        await using var slotCmd = new NpgsqlCommand(ReadActiveKernelSlotByWorkIdSql, conn, transaction);
        PgParamBuilder.For(slotCmd.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .Text(serviceSchema);

        await using var reader = await slotCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ReadActiveSlotWork(reader);
    }

    private static async ValueTask<ResolvedKernelWork?> TryReadParkedRetryByWorkIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        string serviceSchema,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var parkedCmd = new NpgsqlCommand(ReadParkedRetryKernelWorkByWorkIdSql, conn, transaction);
        PgParamBuilder.For(parkedCmd.Parameters)
            .Text(tenant)
            .Text(serviceSchema)
            .Uuid(workId);

        await using var parkedReader = await parkedCmd.ExecuteReaderAsync(cancellationToken);
        if (!await parkedReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(parkedReader);
        string pPool = row.String(0);
        Guid pInvId = row.Guid(1);
        DateTimeOffset pQueuedAt = row.DateTimeOffset(2);
        int pAttempt = row.Int32(3);
        var pRun = ReadStoredKernelRunColumns(parkedReader, 4);
        var pStaged = DeserializeStagedDispatch(pRun.StagedDispatchJson);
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

    private static async ValueTask<ResolvedKernelWork?> TryReadStoppedWorkByWorkIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        Guid workId,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        string? stopActor;
        string? stopReason;
        DateTimeOffset stopRecordedAt;
        int stoppedRevision;
        string? metaText;
        int stoppedAttempt;
        StoredKernelRunRow runRow;

        await using (var stopCmd = new NpgsqlCommand(ReadStoppedKernelWorkByWorkIdSql, conn, transaction))
        {
            PgParamBuilder.For(stopCmd.Parameters)
                .Text(tenant)
                .Text(workId.ToString("N"))
                .Text(serviceSchema);

            await using var stopReader = await stopCmd.ExecuteReaderAsync(cancellationToken);
            if (!await stopReader.ReadAsync(cancellationToken))
            {
                return null;
            }

            var row = PgRowReader.Over(stopReader);
            stopActor = row.StringOrNull(0);
            stopReason = row.StringOrNull(1);
            stopRecordedAt = row.DateTimeOffset(2);
            stoppedRevision = row.Int32(3);
            metaText = row.StringOrNull(4);
            stoppedAttempt = row.Int32(5);
            runRow = ReadStoredKernelRunColumns(stopReader, 6);
        }

        (string pool, DateTimeOffset admittedAt, Guid? metaDecisionId, int? metaStoppedAttempt) = ReadStopMeta(metaText, runRow.StartedAt);
        var checkpoints = await ReadKernelCheckpointsAsync(
            conn,
            transaction,
            runRow.Tenant,
            runRow.WorkflowName,
            runRow.WorkflowVersion,
            runRow.Scope,
            stoppedRevision - 1,
            1,
            cancellationToken);
        if (checkpoints.Count == 0)
        {
            return null;
        }

        var cp = checkpoints[0];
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

    private static async ValueTask<ResolvedKernelWork?> TryReadRetriedHistoryByWorkIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        Guid workId,
        string serviceSchema,
        CancellationToken cancellationToken)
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
        await using var history = new NpgsqlCommand(historySql, conn, transaction);
        PgParamBuilder.For(history.Parameters)
            .Text(tenant)
            .Uuid(workId)
            .Text(serviceSchema);
        await using var reader = await history.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var r = PgRowReader.Over(reader);
        var staged = JsonSerializer.Deserialize(r.String(3), DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        if (staged is null)
        {
            return null;
        }

        var row = ReadStoredKernelRunColumns(reader, 8);
        return new ResolvedKernelWork(
            tenant,
            string.Empty,
            workId,
            staged.InvocationId,
            r.DateTimeOffset(6),
            null,
            null,
            false,
            r.Int32(5),
            row,
            r.Int32(0),
            r.String(1),
            r.String(2),
            staged,
            StepEffectScope: r.StringOrNull(4),
            HandoffAt: r.DateTimeOffset(7));
    }

    private static async ValueTask<ResolvedKernelWork?> TryReadSettledWorkByWorkIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        string serviceSchema,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var settledCmd = new NpgsqlCommand(ReadSettledKernelWorkByWorkIdSql, conn, transaction);
        PgParamBuilder.For(settledCmd.Parameters)
            .Text(tenant)
            .Text(serviceSchema)
            .Uuid(workId);

        await using var settledReader = await settledCmd.ExecuteReaderAsync(cancellationToken);
        if (!await settledReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(settledReader);
        int settledRev = row.Int32(0);
        string settledNode = row.String(1);
        string settledStateJson = row.String(2);
        string? settledStagedJson = row.StringOrNull(3);
        string? settledEffectScope = row.StringOrNull(4);
        int settledAttempt = row.Int32(5);
        var settledRun = ReadStoredKernelRunColumns(settledReader, 6);
        if (MapTerminalOutcomeKind(settledRun.Status) is not { } terminalOutcome)
        {
            return null;
        }

        var settledStaged = DeserializeStagedDispatch(settledStagedJson);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await TryResolveKernelWorkByInvocationIdAsync(
            dataSource,
            connScope.Connection,
            null,
            serviceSchema,
            tenant,
            invocationId,
            cancellationToken);
    }

    internal static async ValueTask<ResolvedKernelWork?> TryResolveKernelWorkByInvocationIdAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        Guid invocationId,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        string invocationText = invocationId.ToString("D");
        if (await TryReadActiveSlotByInvocationIdAsync(conn, transaction, tenant, serviceSchema, invocationId, invocationText, cancellationToken) is { } activeWork)
        {
            return activeWork;
        }

        if (await TryReadQueuedWorkByInvocationIdAsync(conn, transaction, tenant, serviceSchema, invocationId, invocationText, cancellationToken) is { } queuedWork)
        {
            return queuedWork;
        }

        return await TryReadCheckpointWorkByInvocationIdAsync(conn, transaction, tenant, serviceSchema, invocationId, invocationText, cancellationToken);
    }

    private static async ValueTask<ResolvedKernelWork?> TryReadActiveSlotByInvocationIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        string serviceSchema,
        Guid invocationId,
        string invocationText,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(ReadActiveKernelSlotByInvocationIdSql, conn, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(serviceSchema)
            .Uuid(invocationId)
            .Text(invocationText);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ReadActiveSlotWork(reader);
    }

    private static async ValueTask<ResolvedKernelWork?> TryReadQueuedWorkByInvocationIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        string serviceSchema,
        Guid invocationId,
        string invocationText,
        CancellationToken cancellationToken)
    {
        await using var qCmd = new NpgsqlCommand(ReadQueuedKernelWorkByInvocationIdSql, conn, transaction);
        PgParamBuilder.For(qCmd.Parameters)
            .Text(tenant)
            .Text(serviceSchema)
            .Uuid(invocationId)
            .Text(invocationText);

        await using var qReader = await qCmd.ExecuteReaderAsync(cancellationToken);
        if (!await qReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(qReader);
        string qPool = row.String(0);
        Guid qInvId = row.Guid(1);
        DateTimeOffset queuedAt = row.DateTimeOffset(2);
        short qKind = row.Int16(3);
        int qAttempt = row.Int32(4);
        var qRun = ReadStoredKernelRunColumns(qReader, 5);
        var qStaged = DeserializeStagedDispatch(qRun.StagedDispatchJson);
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

    private static async ValueTask<ResolvedKernelWork?> TryReadCheckpointWorkByInvocationIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        string serviceSchema,
        Guid invocationId,
        string invocationText,
        CancellationToken cancellationToken)
    {
        await using var cpCmd = new NpgsqlCommand(ReadCheckpointKernelWorkByInvocationIdSql, conn, transaction);
        PgParamBuilder.For(cpCmd.Parameters)
            .Text(tenant)
            .Text(serviceSchema)
            .Text(invocationText);

        await using var cpReader = await cpCmd.ExecuteReaderAsync(cancellationToken);
        if (!await cpReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(cpReader);
        int cpRev = row.Int32(0);
        string cpNode = row.String(1);
        string cpStateJson = row.String(2);
        string? cpStagedJson = row.StringOrNull(3);
        DateTimeOffset cpRecordedAt = row.DateTimeOffset(4);
        string? nextStepNode = row.StringOrNull(5);
        int? recordedPrevOutcome = row.Int32OrNull(6);
        string? stopActor = row.StringOrNull(7);
        string? stopReason = row.StringOrNull(8);
        DateTimeOffset? stopRecordedAt = row.DateTimeOffsetOrNull(9);
        string? stopMeta = row.StringOrNull(10);
        var runRow2 = ReadStoredKernelRunColumns(cpReader, 11);

        var cpStaged = DeserializeStagedDispatch(cpStagedJson);
        Guid resolvedWorkId = runRow2.ActiveWorkId ?? invocationId;
        bool hasStopMeta = stopMeta is not null;
        bool explicitOutcome = recordedPrevOutcome.HasValue || hasStopMeta;
        AllocationOutcomeKind? cpTerminal = ResolveCheckpointWorkOutcome(hasStopMeta, recordedPrevOutcome, nextStepNode is not null, runRow2.Status);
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
            StopActor: hasStopMeta ? stopActor : null,
            StopReason: hasStopMeta ? stopReason : null,
            StopRecordedAt: hasStopMeta ? stopRecordedAt : null,
            NextStepNode: nextStepNode,
            StopDecisionId: metaDec2,
            ExplicitStepOutcome: explicitOutcome);
    }

    private static AllocationOutcomeKind? ResolveCheckpointWorkOutcome(
        bool hasStopMeta,
        int? recordedPrevOutcome,
        bool hasLaterStep,
        string runStatus)
    {
        if (hasStopMeta)
        {
            return AllocationOutcomeKind.Cancelled;
        }

        if (recordedPrevOutcome is { } prevOut)
        {
            return (AllocationOutcomeKind)prevOut;
        }

        return hasLaterStep ? AllocationOutcomeKind.Succeeded : MapTerminalOutcomeKind(runStatus);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        var items = new List<ResolvedKernelWork>();
        await using var cmd = new NpgsqlCommand(SearchKernelSlotsSql, conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(serviceSchema)
            .TimestampTz(admittedFrom)
            .TimestampTz(admittedBefore)
            .Text(scope)
            .BigInt(generation)
            .Text(physicalPool)
            .Int(limit)
            .TimestampTz(afterAdmittedAt)
            .Uuid(afterWorkId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(ReadActiveSlotWork(reader));
        }

        return items;
    }

    /// <summary>The state of a run that a work stop reads with no lock, before it plans (DR-8 (e)).</summary>
    internal sealed record KernelWorkStopSnapshot(
        long Generation,
        int Revision,
        string Status,
        Guid? ActiveWorkId,
        Guid? StopDecisionId,
        string? Pool,
        DateTimeOffset? TakenAt,
        bool HasLiveSlot,
        string? EffectScope,
        string? RunOriginJson,
        string StateJson,
        string LoopsJson,
        int Attempt,
        KernelWorkStopAudit? Audit,
        string? CurrentNode = null);

    /// <summary>The operator event of an earlier stop of the same work.</summary>
    internal sealed record KernelWorkStopAudit(string? Actor, string? Reason, DateTimeOffset RecordedAt, int Revision, string? Meta);

    /// <summary>The plan of a work stop, made from a snapshot with no transaction open.</summary>
    internal abstract record KernelWorkStopPlan
    {
        private KernelWorkStopPlan()
        {
        }

        /// <summary>The stop needs no write: the run is missing, the stop is a replay, or the stop conflicts.</summary>
        internal sealed record Answered(RemoteJobWorkStopStatus Status, DateTimeOffset RecordedAt, long CommittedRevision, string? Actor, string? Reason)
            : KernelWorkStopPlan;

        /// <summary>The stop commits <see cref="Commit"/> in one kernel call.</summary>
        internal sealed record Commit(
            WorkflowKernel Kernel,
            WorkflowKernel.TransitionCommit Command,
            DurableCoordinator.EmbeddedKernelTransition? Transition,
            string Pool,
            string? TargetPool,
            (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake, Guid EmissionId, string Schema)? Message)
            : KernelWorkStopPlan;
    }

    /// <summary>
    /// Reads the run of a work stop with no lock: the run row, its slot or retry queue row, its newest checkpoint, and the
    /// newest stop event of the same work. The stop plans from this snapshot, and its kernel call checks the revision.
    /// </summary>
    /// <returns>The snapshot, or null when the run is missing.</returns>
    internal static async Task<KernelWorkStopSnapshot?> ReadKernelWorkStopSnapshotAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.generation, wr.revision, wr.status, wr.active_work_id, wr.stop_decision_id,
                   COALESCE(s.pool, wq.pool), COALESCE(s.taken_at, wq.queued_at), (s.pool IS NOT NULL),
                   wr.current_effect_scope, wr.run_origin::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'), wr.attempt,
                   oe.actor, oe.reason, oe.recorded_at, oe.revision, oe.target_deployment_id, wr.current_node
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
            LEFT JOIN LATERAL (
                SELECT e.actor, e.reason, e.recorded_at, e.revision, e.target_deployment_id
                FROM bifrost_server.workflow_operator_event AS e
                WHERE e.tenant = wr.tenant
                  AND e.workflow_name = wr.workflow_name
                  AND e.workflow_version = wr.workflow_version
                  AND e.scope = wr.scope
                  AND e.action = 'WorkStop'
                  AND e.target_node = $6
                ORDER BY e.event_id DESC
                LIMIT 1
            ) AS oe ON TRUE
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.service_schema = $5
            """,
            connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .Text(serviceSchema)
            .Text(workId.ToString("N"));
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        KernelWorkStopAudit? audit = row.IsNull(15)
            ? null
            : new KernelWorkStopAudit(
                row.StringOrNull(13),
                row.StringOrNull(14),
                row.DateTimeOffset(15),
                row.Int32(16),
                row.StringOrNull(17));
        return new KernelWorkStopSnapshot(
            row.Int64(0),
            row.Int32(1),
            row.String(2),
            row.GuidOrNull(3),
            row.GuidOrNull(4),
            row.StringOrNull(5),
            row.DateTimeOffsetOrNull(6),
            row.Boolean(7),
            row.StringOrNull(8),
            row.StringOrNull(9),
            row.String(10),
            row.String(11),
            row.Int32(12),
            audit,
            row.StringOrNull(18));
    }

    /// <summary>
    /// Plans a work stop from a snapshot, with no transaction open (DR-8 (e)). The planner runs the continuation of the
    /// stopped step for the outcome <c>Cancelled</c>, and the terminal message of an end is projected here too. So no
    /// planner and no binding runs while a kernel row lock is held.
    /// </summary>
    /// <remarks>
    /// The plan commits through <c>commit_transition_v1</c> in its stop mode. A continuation that is a dispatch commits
    /// with its staged dispatch. A continuation that is a wait or a composition rests at its node, and the pool that claims
    /// its queue row plans that position under the lease (DR-8 (b)). An end raises the generation in the same commit.
    /// </remarks>
    /// <returns>The answer with no write, or the one kernel call to send.</returns>
    internal static KernelWorkStopPlan PlanKernelWorkStop(
        KernelWorkStopSnapshot? snapshot,
        string serviceSchema,
        string tenant,
        Guid workId,
        Guid decisionId,
        long expectedRevision,
        string actor,
        string reason,
        DispatchIntent stoppedIntent,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DurableTerminalMessages? terminalMessages,
        DateTimeOffset nowUtc,
        string? expectedEffectScope = null)
    {
        if (snapshot is null)
        {
            return new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.NotFound, default, 0, null, null);
        }

        if (snapshot.Audit is { } audit)
        {
            Guid? savedDecision = ReadStopMeta(audit.Meta, audit.RecordedAt).DecisionId ?? snapshot.StopDecisionId;
            return savedDecision == decisionId && expectedRevision == 0 && audit.Actor == actor && audit.Reason == reason
                ? new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.Recorded, audit.RecordedAt, audit.Revision, audit.Actor, audit.Reason)
                : new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
        }

        if (expectedRevision != 0
            || snapshot.Status is not ("Running" or "Waiting")
            || snapshot.ActiveWorkId != workId
            || (snapshot.CurrentNode is not null && !string.Equals(snapshot.CurrentNode, stoppedIntent.Node, StringComparison.Ordinal))
            || (expectedEffectScope is not null && !string.Equals(snapshot.EffectScope, expectedEffectScope, StringComparison.Ordinal))
            || snapshot.Pool is not { } pool)
        {
            return new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
        }

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(snapshot.RunOriginJson)
            ? null
            : JsonSerializer.Deserialize(snapshot.RunOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(snapshot.TakenAt ?? nowUtc, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        JsonElement currentState = ParseState(snapshot.StateJson);
        var currentLoops = ParseLoops(snapshot.LoopsJson);
        Guid effectGuid = Guid.TryParse(snapshot.EffectScope, out Guid parsedEff) ? parsedEff : Guid.Empty;
        int stoppedAttempt = snapshot.HasLiveSlot ? Math.Max(0, snapshot.Attempt) : Math.Max(0, snapshot.Attempt - 1);
        var stepPayload = new EmbeddedKernelStepPayload(
            stoppedIntent.Run,
            inputs,
            origin?.IngressActor,
            workClass,
            snapshot.Revision,
            currentState,
            currentLoops,
            stoppedIntent,
            effectGuid,
            snapshot.EffectScope ?? string.Empty,
            Attempt: Math.Max(1, stoppedAttempt + 1));
        string canonicalStopReason = snapshot.HasLiveSlot
            ? "An authorized stop withdrew work before its first worker launch."
            : "An authorized stop withdrew work before its first worker lease.";
        var (transition, _) = DurableCoordinator.PlanEmbeddedKernelContinuationOrReview(
            activations,
            routes,
            stepPayload,
            workId,
            new AllocationOutcome(AllocationOutcomeKind.Cancelled, Reason: canonicalStopReason),
            result: null,
            nowUtc,
            resultAlreadyCloned: false);

        string depId = stoppedIntent.Run.ActivationId ?? throw new InvalidOperationException(StoppedRunNamesNoActivation);
        var run = new WorkflowKernel.Run(
            stoppedIntent.Run.Workflow.Name, stoppedIntent.Run.Workflow.Version, stoppedIntent.Run.Scope, depId, stoppedIntent.Run.GraphDigest, snapshot.Generation);
        DateTimeOffset effectiveTakenAt = snapshot.TakenAt ?? nowUtc;
        string stopMeta = string.Create(CultureInfo.InvariantCulture, $"{pool}|{effectiveTakenAt:O}|{decisionId:N}|{stoppedAttempt}");
        var stop = new WorkflowKernel.WorkStopRecord(
            WorkflowKernel.WorkId.From(workId), WorkflowKernel.DecisionId.From(decisionId), actor, reason, stopMeta, stoppedAttempt);
        (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake, Guid EmissionId, string Schema)? message = null;
        if (transition is { NextNode: null, Failure: null })
        {
            (transition, message) = ProjectWorkStopTerminalMessage(
                terminalMessages, activations, transition, snapshot.RunOriginJson, snapshot.Revision, stoppedIntent.InvocationId, nowUtc);
        }

        string? node = transition?.NextNode;
        bool dispatch = node is not null && transition is { HasDispatch: true } && !EntersComposition(transition);
        Guid invocation = dispatch && transition?.PreparedInvocationId is { } prepInv ? prepInv : Guid.CreateVersion7();
        string targetPool = dispatch && transition?.TargetPool is { } tp ? tp : pool;
        IReadOnlyList<WorkflowKernel.KernelSideRecord> records = transition?.SideRecords ?? [];
        if (message is { } projected)
        {
            records = [.. records, projected.Record];
        }

        string? transitionStagedJson = transition?.StagedDispatch.ToStoredJson();
        bool keepStaged = dispatch || (node is null && !string.IsNullOrEmpty(transitionStagedJson));
        var command = new WorkflowKernel.TransitionCommit
        {
            Run = KeyOf(tenant, run),
            Generation = WorkflowKernel.RunGeneration.From(snapshot.Generation),
            Revision = snapshot.Revision == 0 ? WorkflowKernel.RunRevision.Seeded : WorkflowKernel.RunRevision.From(snapshot.Revision),
            Status = node is null ? transition?.Status ?? "Cancelled" : "Running",
            Node = node,
            EffectScope = node is null ? null : invocation.ToString("N"),
            StateJson = transition?.StateJson ?? snapshot.StateJson,
            LoopsJson = transition?.LoopsJson ?? snapshot.LoopsJson,
            StagedJson = keepStaged ? transitionStagedJson : null,
            Pool = node is null ? null : targetPool,
            Invocation = node is null ? null : WorkflowKernel.InvocationId.From(invocation),
            SideRecords = records,
            Stop = stop,
        };
        return new KernelWorkStopPlan.Commit(ControlKernelFor(null, serviceSchema, pool), command, transition, pool, node is null ? null : targetPool, message);
    }

    private static (
        DurableCoordinator.EmbeddedKernelTransition Transition,
        (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake, Guid EmissionId, string Schema)? Message)
        ProjectWorkStopTerminalMessage(
            DurableTerminalMessages? terminalMessages,
            WorkflowActivationCatalog activations,
            DurableCoordinator.EmbeddedKernelTransition transition,
            string? runOriginJson,
            int expectedRevision,
            Guid invocationId,
            DateTimeOffset nowUtc)
    {
        var (projectedMsg, projectionFailure) = WorkflowCodeGateway.Run(
            (TerminalMessages: terminalMessages, Activations: activations, Transition: transition, OriginJson: runOriginJson, NextRev: checked(expectedRevision + 1)),
            static ctx => ProjectKernelTerminalMessage(ctx.TerminalMessages, ctx.Activations, ctx.Transition, ctx.OriginJson, ctx.NextRev),
            "terminal-projection").Match(
            static value => (value, (WorkflowCodeFailure?)null),
            static err => (((WorkflowKernel.KernelSideRecord, IOutboxFlushHandle, Guid, string)?)null, (WorkflowCodeFailure?)err));
        if (projectionFailure is null)
        {
            return (transition, projectedMsg);
        }

        var review = transition.ToReviewDecision(
            expectedRevision,
            runOriginJson,
            WorkflowKernel.DecisionFailure.Of(
                projectionFailure.Exception,
                WorkflowKernel.DecisionInputKind.Job,
                transition.TerminalEndNode ?? string.Empty,
                invocationId.ToString("D")),
            nowUtc);
        return (review, null);
    }

    /// <summary>The result of a work stop: its status and, for a stop that this call committed, its plan and outcome.</summary>
    internal sealed record KernelWorkStopResult(
        RemoteJobWorkStopStatus Status,
        DateTimeOffset RecordedAt,
        long CommittedRevision,
        string? Actor,
        string? Reason,
        KernelWorkStopPlan.Commit? Committed = null,
        KernelAppliedTransitionOutcome? Applied = null);

    /// <summary>
    /// Stops an in-flight kernel run (#533 DR-4, DR-8 (e)). Each attempt reads a snapshot with no lock, plans with no
    /// transaction open, and commits in one kernel call in a transaction that <paramref name="commitInTransaction"/> opens.
    /// A run that moved between the snapshot and the commit is planned again from a new snapshot.
    /// </summary>
    /// <returns>The status of the stop, and the plan and outcome of a stop that this call committed.</returns>
    internal static async Task<KernelWorkStopResult> StopKernelWorkAsync<TState>(
        NpgsqlDataSource dataSource,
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
        DurableTerminalMessages? terminalMessages,
        TimeProvider clock,
        TState state,
        Func<TState, KernelWorkStopPlan.Commit, CancellationToken, Task<(WorkflowKernel.WaitInputCode Code, DateTimeOffset RecordedAt, KernelAppliedTransitionOutcome? Applied)>> commitInTransaction,
        CancellationToken cancellationToken,
        string? expectedEffectScope = null)
    {
        for (int attempt = 0; attempt < KernelWorkStopAttemptLimit; attempt++)
        {
            var snapshot = await ReadKernelWorkStopSnapshotAsync(dataSource, serviceSchema, tenant, workflowName, workflowVersion, scope, workId, cancellationToken);
            var plan = PlanKernelWorkStop(
                snapshot, serviceSchema, tenant, workId, decisionId, expectedRevision, actor, reason, stoppedIntent, activations, routes, terminalMessages, clock.GetUtcNow(), expectedEffectScope);
            if (plan is KernelWorkStopPlan.Answered answered)
            {
                return new KernelWorkStopResult(answered.Status, answered.RecordedAt, answered.CommittedRevision, answered.Actor, answered.Reason);
            }

            var commit = (KernelWorkStopPlan.Commit)plan;
            var (code, recordedAt, applied) = await commitInTransaction(state, commit, cancellationToken);
            switch (code)
            {
                case WorkflowKernel.WaitInputCode.Applied:
                    return new KernelWorkStopResult(RemoteJobWorkStopStatus.Recorded, recordedAt, commit.Command.Revision.Value, actor, reason, commit, applied);
                case WorkflowKernel.WaitInputCode.Stale:
                case WorkflowKernel.WaitInputCode.Superseded:
                    continue;
                case WorkflowKernel.WaitInputCode.NotFound:
                    return new KernelWorkStopResult(RemoteJobWorkStopStatus.NotFound, default, 0, null, null);
                case WorkflowKernel.WaitInputCode.Duplicate:
                case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
                case WorkflowKernel.WaitInputCode.Buffered:
                case WorkflowKernel.WaitInputCode.WaitingForDecision:
                case WorkflowKernel.WaitInputCode.Busy:
                case WorkflowKernel.WaitInputCode.Conflict:
                case WorkflowKernel.WaitInputCode.Forbidden:
                case WorkflowKernel.WaitInputCode.Terminal:
                case WorkflowKernel.WaitInputCode.Expired:
                case WorkflowKernel.WaitInputCode.NotDue:
                case WorkflowKernel.WaitInputCode.Invalid:
                    return new KernelWorkStopResult(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
                default:
                    throw new InvalidOperationException("The store returned a transition code outside its closed set.");
            }
        }

        return new KernelWorkStopResult(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
    }

    /// <summary>Gets the number of times that a work stop plans again after its run moved between the snapshot and the commit.</summary>
    private const int KernelWorkStopAttemptLimit = 4;

    /// <summary>
    /// Commits a planned work stop in one kernel call in the transaction of the operator (DR-8 (e)). The call takes the
    /// generation row and then the run row, checks the expected revision and the stopped work, and writes the stop.
    /// </summary>
    /// <returns>The status, the time of the commit and the outcome to notify, or <c>Stale</c> when the run moved since the snapshot.</returns>
    internal static async Task<(WorkflowKernel.WaitInputCode Code, DateTimeOffset RecordedAt, KernelAppliedTransitionOutcome? Applied)> CommitKernelWorkStopAsync(
        NpgsqlTransaction transaction,
        KernelWorkStopPlan.Commit plan,
        CancellationToken cancellationToken)
    {
        var result = await plan.Kernel.CommitTransitionAsync(plan.Command with { CallerTransaction = transaction }, cancellationToken);
        var committed = result.Match<WorkflowKernel.CommittedTransition?>(
            applied: static value => value,
            stale: static () => null,
            busy: static () => null,
            notFound: static () => null,
            superseded: static () => null,
            terminal: static () => null,
            invalid: static invalid => throw new InvalidOperationException("The kernel refused the work stop: " + invalid.Reason),
            carrierRefused: static _ => throw new InvalidOperationException("A work stop sends no carrier."));
        if (committed is null)
        {
            return (result.Code, default, null);
        }

        var applied = BuildStopAppliedOutcome(plan, committed.Now);
        return (WorkflowKernel.WaitInputCode.Applied, committed.Now, applied);
    }

    private static KernelAppliedTransitionOutcome? BuildStopAppliedOutcome(
        KernelWorkStopPlan.Commit plan,
        DateTimeOffset committedNow)
    {
        if (plan.Command.Node is not null)
        {
            var nextIntent = plan.Command.StagedJson is null ? null : plan.Transition?.NextIntent;
            return new KernelAppliedTransitionOutcome(true, nextIntent, plan.TargetPool, null, true);
        }

        if (SettlementOf(plan.Command.Run.Scope, plan.Command.Status) is not null)
        {
            return new KernelAppliedTransitionOutcome(
                true,
                null,
                null,
                null,
                false,
                [new KernelPoolNotification(plan.Pool, QueuedDispatch: false, ScheduledWakeAtUtc: committedNow)]);
        }

        return null;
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
        var conn = transaction.Connection ?? throw new InvalidOperationException("Transaction has no open connection.");
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return;
        }

        await ReleasePriorGenerationSlotsAsync(conn, transaction, tenant, scope, serviceSchema, newGeneration, cancellationToken);
        await DeletePriorGenerationQueueEntriesAsync(conn, transaction, tenant, scope, serviceSchema, newGeneration, cancellationToken);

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
        PgParamBuilder.For(closeRuns.Parameters)
            .Text(tenant)
            .Text(scope)
            .Text(serviceSchema)
            .BigInt(newGeneration);
        await closeRuns.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task ReleasePriorGenerationSlotsAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        string tenant,
        string scope,
        string serviceSchema,
        long newGeneration,
        CancellationToken cancellationToken)
    {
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
            PgParamBuilder.For(findSlots.Parameters)
                .Text(tenant)
                .Text(scope)
                .Text(serviceSchema)
                .BigInt(newGeneration);

            await using var reader = await findSlots.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var row = PgRowReader.Over(reader);
                slotTenants.Add(row.String(0));
                slotWorkIds.Add(row.Guid(1));
                slotLeaseIds.Add(Guid.Empty);
            }
        }

        if (slotWorkIds.Count == 0)
        {
            return;
        }

        using var tenantCol = PooledUnnestColumn<string>.CopyFrom(slotTenants);
        using var workCol = PooledUnnestColumn<Guid>.CopyFrom(slotWorkIds);
        using var leaseCol = PooledUnnestColumn<Guid>.CopyFrom(slotLeaseIds);
        await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v2($1, $2, $3, true)", conn, transaction);
        PgParamBuilder.For(releaseCmd.Parameters)
            .Array(NpgsqlDbType.Text, tenantCol)
            .Array(NpgsqlDbType.Uuid, workCol)
            .Array(NpgsqlDbType.Uuid, leaseCol);
        _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
    }

    private static async Task DeletePriorGenerationQueueEntriesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        string tenant,
        string scope,
        string serviceSchema,
        long newGeneration,
        CancellationToken cancellationToken)
    {
        await using var deleteQueue = new NpgsqlCommand(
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
            transaction);
        PgParamBuilder.For(deleteQueue.Parameters)
            .Text(tenant)
            .Text(scope)
            .Text(serviceSchema)
            .BigInt(newGeneration);
        await deleteQueue.ExecuteNonQueryAsync(cancellationToken);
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
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(row.StartedAt, "{}");
        JsonElement state = ParseState(row.StateJson);
        var loops = ParseLoops(row.LoopsJson);
        var staged = DeserializeStagedDispatch(row.StagedDispatchJson);

        WorkflowWorkClass? workClass = row.Origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        WorkflowProducerOrigin? producerOrigin = row.OperationKey is { Length: > 0 } opKey && row.Origin?.StateSchema is { Length: > 0 } stateSchema
            ? new WorkflowProducerOrigin(opKey, stateSchema)
            : null;

        Guid? stagedInvId = staged?.InvocationId is { } stInv && stInv != Guid.Empty ? stInv : null;
        WorkflowRollbackState? rollbackState = BuildRollbackState(staged, row.CurrentNode, stagedInvId);
        EdgeKind? terminalOutcome = MapTerminalStatus(row.Status);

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
            TerminalOutcome = terminalOutcome,
            LastTerminalInvocation = terminalOutcome is not null ? stagedInvId ?? row.Origin?.FirstInvocationId ?? row.RunId : null,
            Rollback = rollbackState,
        };
    }

    private static WorkflowRollbackState? BuildRollbackState(
        EmbeddedKernelStagedDispatch? staged,
        string? currentNode,
        Guid? stagedInvId)
    {
        if (staged?.RollbackId is not { } rbId)
        {
            return null;
        }

        EdgeKind finalOutcome = staged.RollbackFinalOutcome switch
        {
            "Failed" or "Failure" => EdgeKind.Failure,
            "Superseded" => EdgeKind.Superseded,
            _ => EdgeKind.Cancelled,
        };
        Guid? activeCompensationInvocation = currentNode is not null && staged.CompensationStepOrd.HasValue
            ? stagedInvId
            : null;
        return new WorkflowRollbackState(
            rbId,
            staged.RollbackReason ?? string.Empty,
            staged.RollbackActor,
            finalOutcome,
            staged.QuiescingForkId,
            staged.CompensationStepOrd,
            activeCompensationInvocation,
            staged.CompensationAttempt ?? 0,
            staged.RollbackCompleted);
    }

    private static EmbeddedKernelStagedDispatch? DeserializeStagedDispatch(string? stagedJson) =>
        string.IsNullOrWhiteSpace(stagedJson)
            ? null
            : JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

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

    private static ResolvedKernelWork ReadActiveSlotWork(NpgsqlDataReader reader)
    {
        var r = PgRowReader.Over(reader);
        string pool = r.String(0);
        Guid workId = r.Guid(1);
        Guid slotInvId = r.Guid(2);
        DateTimeOffset takenAt = r.DateTimeOffset(3);
        Guid? leaseId = r.GuidOrNull(4);
        DateTimeOffset? leaseExpiresAt = r.DateTimeOffsetOrNull(5);
        bool liveLease = r.Boolean(6);
        int attempt = r.Int32(7);
        var runRow = ReadStoredKernelRunColumns(reader, 8);
        var staged = DeserializeStagedDispatch(runRow.StagedDispatchJson);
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

    private static ValueTask<StoredKernelRunRow> ReadStoredKernelRunColumnsAsync(
        NpgsqlDataReader reader,
        int offset,
        CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        return ValueTask.FromResult(ReadStoredKernelRunColumns(reader, offset));
    }

    private static StoredKernelRunRow ReadStoredKernelRunColumns(
        NpgsqlDataReader reader,
        int offset)
    {
        var r = PgRowReader.Over(reader);
        Guid runId = r.Guid(offset + 0);
        string rowTenant = r.String(offset + 1);
        string rowWfName = r.String(offset + 2);
        int rowWfVer = r.Int32(offset + 3);
        string rowScope = r.String(offset + 4);
        string activationId = r.String(offset + 5);
        string graphDigest = r.String(offset + 6);
        long generation = r.Int64(offset + 7);
        int revision = r.Int32(offset + 8);
        string status = r.String(offset + 9);
        string? currentNode = r.StringOrNull(offset + 10);
        string stateJson = r.String(offset + 11);
        string initialStateJson = r.String(offset + 12);
        string loopsJson = r.String(offset + 13);
        string visitedJson = r.String(offset + 14);
        string? operationKey = r.StringOrNull(offset + 15);
        string? effectScope = r.StringOrNull(offset + 16);
        string? stagedJson = r.StringOrNull(offset + 17);
        Guid? activeWorkId = r.GuidOrNull(offset + 18);
        DateTimeOffset startedAt = r.DateTimeOffset(offset + 19);
        DateTimeOffset updatedAt = r.DateTimeOffset(offset + 20);
        string serviceSchema = r.String(offset + 21);
        string? originJson = r.StringOrNull(offset + 22);
        Guid? stopDecisionId = r.GuidOrNull(offset + 23);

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

    /// <summary>
    /// Seeds the kernel capacity of a pool, or reads the capacity that is already there, in one statement. It tells
    /// whether the stored capacity, tenant capacity and ordering policy equal the configured ones and no relaxed or fair
    /// admission is open. The embedded host calls it once for each pool when it starts.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="conn">An open connection.</param>
    /// <param name="pool">The pool.</param>
    /// <param name="pendingLimits">The configured capacity.</param>
    /// <param name="allocLimits">The configured allocation limits.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns><see langword="true"/> when the stored pool matches the configuration.</returns>
    internal static async ValueTask<bool> TrySeedKernelPoolAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocLimits,
        CancellationToken cancellationToken)
    {
        string expectedPolicy = allocLimits.OrderingIdentity ?? string.Empty;
        await using var seedCmd = new NpgsqlCommand(SeedPoolSql, conn);
        PgParamBuilder.For(seedCmd.Parameters)
            .Text(pool)
            .Int(pendingLimits.Pool)
            .Int(pendingLimits.PerTenant)
            .Text(expectedPolicy);
        await using var call = await EnterFenceAsync(dataSource, cancellationToken);
        await using var fenced = await call.ReadStatementAsync(seedCmd, cancellationToken);
        var seedReader = fenced.Reader;
        if (!await seedReader.ReadAsync(cancellationToken))
        {
            return false;
        }

        var row = PgRowReader.Over(seedReader);
        int? actualCap = row.Int32OrNull(0);
        int? actualTenantCap = row.Int32OrNull(1);
        string actualPolicy = row.String(2);
        int relaxedVersion = row.Int32(3);
        int fairnessPending = row.Int32(4);
        int fairnessConcurrency = row.Int32(5);
        return actualCap == pendingLimits.Pool &&
            actualTenantCap == pendingLimits.PerTenant &&
            string.Equals(actualPolicy, expectedPolicy, StringComparison.Ordinal) &&
            relaxedVersion == 0 &&
            fairnessPending == 0 &&
            fairnessConcurrency == 0;
    }

    /// <summary>
    /// Configures the pool row of a pool that needs a carrier, as the first reservation of the allocator does, so the
    /// carried start and the carrier hand-off find the configuration that they check (DR-8). The embedded host calls it
    /// once for each such pool when it starts. One transaction: the fence goes with its first statement, then the
    /// configuration of the allocator. A pool with another configuration writes nothing and gives false.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="conn">An open connection.</param>
    /// <param name="pool">The pool.</param>
    /// <param name="pendingLimits">The configured pending limits.</param>
    /// <param name="allocLimits">The configured allocation limits and dispatch policy.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns><see langword="true"/> when the pool row has the configuration.</returns>
    internal static async ValueTask<bool> TryConfigureCarrierPoolAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocLimits,
        CancellationToken cancellationToken)
    {
        await using var call = await EnterFenceAsync(dataSource, cancellationToken);
        await using var transaction = await conn.BeginTransactionAsync(cancellationToken);
        await call.StageAsync(transaction, cancellationToken);
        await using (var first = new NpgsqlCommand("SELECT 1", conn, transaction))
        {
            _ = await call.ScalarInTransactionAsync(first, cancellationToken);
        }

        try
        {
            await new PostgresAllocator().ConfigureWorkflowPoolAsync(transaction, pool, pendingLimits, allocLimits, cancellationToken);
        }
        catch (InvalidOperationException)
        {
            await transaction.RollbackAsync(cancellationToken);
            await call.NoMutationAsync();
            return false;
        }

        await call.CommitAsync(transaction, cancellationToken);
        return true;
    }

    /// <summary>
    /// Tells whether the generation of a kernel run is gone, or the run is no longer open in it. A host calls it after a
    /// fenced transition, before it releases the slot of the run. One statement on its own connection.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="tenant">The tenant of the grant.</param>
    /// <param name="run">The run.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns><see langword="true"/> when the run is closed or superseded.</returns>
    internal static async ValueTask<bool> IsKernelRunClosedOrSupersededAsync(
        NpgsqlDataSource dataSource, string tenant, WorkflowKernel.Run run, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var checkCmd = new NpgsqlCommand(IsRunClosedOrSupersededSql, connScope.Connection);
        PgParamBuilder.For(checkCmd.Parameters)
            .Text(tenant)
            .Text(run.Scope)
            .BigInt(run.Generation)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion);
        return await checkCmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// Renews the kernel leases that a host holds, in one statement. A lease is renewed only while it is live and its
    /// generation exists; the new expiry derives from the clock of the database.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="tenants">The tenant of each lease.</param>
    /// <param name="workflowNames">The workflow name of each lease.</param>
    /// <param name="workflowVersions">The workflow version of each lease.</param>
    /// <param name="scopes">The scope of each lease.</param>
    /// <param name="workIds">The work of each lease.</param>
    /// <param name="leaseIds">The lease of each item.</param>
    /// <param name="leaseDuration">The length of the renewed lease.</param>
    /// <param name="cancellationToken">A token that cancels the renewal.</param>
    /// <returns>The work ids whose lease was renewed.</returns>
    internal static async ValueTask<HashSet<Guid>> RenewKernelLeasesAsync(
        NpgsqlDataSource dataSource,
        string[] tenants,
        string[] workflowNames,
        int[] workflowVersions,
        string[] scopes,
        Guid[] workIds,
        Guid[] leaseIds,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var renewed = new HashSet<Guid>(tenants.Length);
        using var columns = LeaseArrayColumns.Wrap(tenants, workflowNames, workflowVersions, scopes, workIds, leaseIds);
        await using var call = await EnterFenceAsync(dataSource, cancellationToken);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);
        await call.StageAsync(tx, cancellationToken);
        await using (var lockCmd = new NpgsqlCommand(LockKernelLeasesForRenewalSql, conn, tx))
        {
            _ = columns.BindTo(lockCmd.Parameters);
            _ = await call.ScalarInTransactionAsync(lockCmd, cancellationToken);
        }

        await using (var cmd = new NpgsqlCommand(RenewKernelLeasesSql, conn, tx))
        {
            _ = columns.BindTo(cmd.Parameters).Interval(leaseDuration);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                renewed.Add(PgRowReader.Over(reader).Guid(0));
            }
        }

        await call.CommitAsync(tx, cancellationToken);
        return renewed;
    }

    /// <summary>
    /// Opens the recovery fence of one store write through <paramref name="dataSource"/> (DR-10). A data source with no
    /// enrolled fence gets the call that sends each command as it is.
    /// </summary>
    private static ValueTask<WorkflowKernel.FencedCall> EnterFenceAsync(NpgsqlDataSource? dataSource, CancellationToken cancellationToken) =>
        WorkflowKernel.EnterFenceAsync(KernelRecoveryFence.Of(dataSource), cancellationToken);

    /// <summary>
    /// Ends the kernel leases that a stopping host still owns, in one statement, so a fresh host can claim the runs at
    /// once. It does not wait for cancellation, so a stopping host always releases what it holds.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="tenants">The tenant of each lease.</param>
    /// <param name="workflowNames">The workflow name of each lease.</param>
    /// <param name="workflowVersions">The workflow version of each lease.</param>
    /// <param name="scopes">The scope of each lease.</param>
    /// <param name="workIds">The work of each lease.</param>
    /// <param name="leaseIds">The lease of each item.</param>
    /// <returns>A task that completes after the statement.</returns>
    internal static async Task ExpireOwnedKernelLeasesAsync(
        NpgsqlDataSource dataSource,
        string[] tenants,
        string[] workflowNames,
        int[] workflowVersions,
        string[] scopes,
        Guid[] workIds,
        Guid[] leaseIds)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        using var columns = LeaseArrayColumns.Wrap(tenants, workflowNames, workflowVersions, scopes, workIds, leaseIds);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, CancellationToken.None);
        await using var cmd = new NpgsqlCommand(ExpireOwnedKernelLeasesSql, connScope.Connection);
        _ = columns.BindTo(cmd.Parameters);
        await using var call = await EnterFenceAsync(dataSource, CancellationToken.None);
        await call.ExecuteStatementAsync(cmd, CancellationToken.None);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private struct LeaseArrayColumns(
        PooledUnnestColumn<string> tenants,
        PooledUnnestColumn<string> workflowNames,
        PooledUnnestColumn<int> workflowVersions,
        PooledUnnestColumn<string> scopes,
        PooledUnnestColumn<Guid> workIds,
        PooledUnnestColumn<Guid> leaseIds) : IDisposable
    {
        private PooledUnnestColumn<string> tenants = tenants;
        private PooledUnnestColumn<string> workflowNames = workflowNames;
        private PooledUnnestColumn<int> workflowVersions = workflowVersions;
        private PooledUnnestColumn<string> scopes = scopes;
        private PooledUnnestColumn<Guid> workIds = workIds;
        private PooledUnnestColumn<Guid> leaseIds = leaseIds;

        public static LeaseArrayColumns Wrap(
            string[] tenants,
            string[] workflowNames,
            int[] workflowVersions,
            string[] scopes,
            Guid[] workIds,
            Guid[] leaseIds) =>
            new(
                PooledUnnestColumn<string>.WrapBorrowed(tenants, tenants.Length),
                PooledUnnestColumn<string>.WrapBorrowed(workflowNames, workflowNames.Length),
                PooledUnnestColumn<int>.WrapBorrowed(workflowVersions, workflowVersions.Length),
                PooledUnnestColumn<string>.WrapBorrowed(scopes, scopes.Length),
                PooledUnnestColumn<Guid>.WrapBorrowed(workIds, workIds.Length),
                PooledUnnestColumn<Guid>.WrapBorrowed(leaseIds, leaseIds.Length));

        public readonly PgParamBuilder BindTo(NpgsqlParameterCollection parameters) =>
            PgParamBuilder.For(parameters)
                .Array(NpgsqlDbType.Text, this.tenants)
                .Array(NpgsqlDbType.Text, this.workflowNames)
                .Array(NpgsqlDbType.Integer, this.workflowVersions)
                .Array(NpgsqlDbType.Text, this.scopes)
                .Array(NpgsqlDbType.Uuid, this.workIds)
                .Array(NpgsqlDbType.Uuid, this.leaseIds);

        public void Dispose()
        {
            this.tenants.Dispose();
            this.workflowNames.Dispose();
            this.workflowVersions.Dispose();
            this.scopes.Dispose();
            this.workIds.Dispose();
            this.leaseIds.Dispose();
        }
    }
}
