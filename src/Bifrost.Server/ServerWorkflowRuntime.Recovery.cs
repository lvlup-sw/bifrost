// =============================================================================
// <copyright file="ServerWorkflowRuntime.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Post-crash, physical PITR, and <c>pg_promote</c> primary-failover recovery sweeper for <see cref="ServerWorkflowRuntime"/>.
/// Reclaims expired or yielded workflow step leases with inline memo hydration, quarantines unconfirmed external
/// effects into <see cref="ServerWorkflowRunStatus.ReviewRequired"/> (<c>I-4</c>), and re-enqueues committed
/// <c>Running</c> workflow checkpoints whose dispatch transaction was interrupted before admission.
/// </summary>
public sealed partial class ServerWorkflowRuntime
{
    private const string ScanRecoverableRunningWorkflowsSql = """
        SELECT * FROM (
        SELECT r.tenant,
               r.workflow_name,
               r.workflow_version,
               r.scope,
               r.deployment_id,
               r.graph_digest,
               r.generation,
               r.revision,
               r.updated_at <= clock_timestamp() - $2 AS checkpoint_stale,
               i.invocation_id,
               i.work_id,
               i.lease_id,
               i.admitted_at,
               i.payload,
               (i.work_id IS NOT NULL
                AND i.outcome_kind IS NULL
                AND ((i.lease_id IS NOT NULL AND i.lease_expires_at <= clock_timestamp())
                     OR (i.lease_id IS NULL AND (i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp())))
                AND NOT EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.workflow_pending AS wp
                    WHERE wp.tenant = r.tenant AND wp.invocation_id = i.invocation_id)) AS lease_recoverable,
               (i.work_id IS NOT NULL AND i.outcome_kind IS NULL) AS has_open_intent,
               COALESCE(r.current_node, cp.node_key),
               COALESCE(r.current_effect_scope, cp.effect_scope),
               cp.state_envelope::text,
               cp.loop_iterations::text,
               COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text) AS staged_json,
               r.updated_at AS run_updated_at,
               i.lease_expires_at,
               i.first_grant_after,
               i.pool
        FROM bifrost_server.workflow_run AS r
        LEFT JOIN LATERAL (
            SELECT li.invocation_id,
                   li.work_id,
                   li.lease_id,
                   li.lease_expires_at,
                   li.first_grant_after,
                   li.outcome_kind,
                   li.admitted_at,
                   li.payload,
                   li.pool
            FROM bifrost_allocation.intent AS li
            WHERE li.tenant = r.tenant
              AND li.scope = ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope)
              AND li.generation = r.generation
              AND li.pool = ANY($1::text[])
              AND li.work_id IS NOT NULL
              AND li.pruned_at IS NULL
            ORDER BY (li.work_id = r.active_work_id) DESC NULLS LAST, li.admitted_at DESC
            LIMIT 1
        ) AS i ON TRUE
        LEFT JOIN LATERAL (
            SELECT wc.node_key, wc.effect_scope, wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = r.run_id
            ORDER BY wc.revision DESC
            LIMIT 1
        ) AS cp ON TRUE
        WHERE r.status = 'Running'
          AND ($3::text IS NULL OR (r.tenant COLLATE "C", r.workflow_name COLLATE "C", r.workflow_version, r.scope COLLATE "C") > ($3 COLLATE "C", $4 COLLATE "C", $5::int, $6 COLLATE "C"))
          AND NOT EXISTS (
              SELECT 1
              FROM bifrost_server.workflow_slot AS s
              WHERE s.tenant = r.tenant
                AND s.work_id = r.active_work_id)
          AND NOT EXISTS (
              SELECT 1
              FROM bifrost_server.workflow_queue AS wq
              WHERE wq.tenant = r.tenant
                AND wq.workflow_name = r.workflow_name
                AND wq.workflow_version = r.workflow_version
                AND wq.scope = r.scope)
        ) AS q
        WHERE q.lease_recoverable IS TRUE
           OR (q.has_open_intent IS NOT TRUE AND q.checkpoint_stale AND q.staged_json IS NOT NULL)
        ORDER BY q.tenant COLLATE "C", q.workflow_name COLLATE "C", q.workflow_version, q.scope COLLATE "C"
        LIMIT $7
        """;

    private const string RotateLeaseForRetrySql = """
        WITH locked_run AS MATERIALIZED (
            SELECT 1 AS ok
            FROM bifrost_server.workflow_run
            WHERE $6::text IS NOT NULL
              AND tenant = $1
              AND workflow_name = $6
              AND workflow_version = $7
              AND scope = $8
              AND generation = $9
              AND status = 'Running'
            FOR NO KEY UPDATE
        ),
        rotated AS (
            UPDATE bifrost_allocation.intent AS i
            SET lease_id = $4,
                fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN $4 ELSE i.fast_lease_id END,
                lease_expires_at = clock_timestamp() + $5
            FROM (
                SELECT 1 AS ok WHERE $6::text IS NULL
                UNION ALL
                SELECT ok FROM locked_run
            ) AS gate
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.lease_id = $3
              AND i.outcome_kind IS NULL
            RETURNING i.lease_expires_at
        ),
        bumped AS (
            UPDATE bifrost_server.workflow_run
            SET attempt = attempt + 1
            FROM rotated
            WHERE $6::text IS NOT NULL
              AND tenant = $1
              AND workflow_name = $6
              AND workflow_version = $7
              AND scope = $8
              AND generation = $9
              AND status = 'Running'
        )
        SELECT lease_expires_at FROM rotated
        """;

    private const string LockExpiredOrYieldedIntentForRecoverySql = """
        SELECT admitted_at
        FROM bifrost_allocation.intent AS i
        WHERE i.tenant = $1
          AND i.work_id = $2
          AND i.outcome_kind IS NULL
          AND (
              (i.lease_id IS NOT NULL AND i.lease_expires_at <= clock_timestamp() AND ($3::uuid IS NOT NULL AND i.lease_id = $3))
              OR (i.lease_id IS NULL AND $3::uuid IS NULL AND (i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp())
                  AND NOT EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.workflow_pending AS wp
                      WHERE wp.tenant = i.tenant AND wp.invocation_id = i.invocation_id))
          )
        FOR NO KEY UPDATE
        """;

    private const string RotateLockedRecoveredIntentSql = """
        UPDATE bifrost_allocation.intent
        SET lease_id = $3,
            fast_lease_id = CASE WHEN fast_claim AND fast_lease_id IS NOT NULL THEN $3 ELSE fast_lease_id END,
            lease_expires_at = clock_timestamp() + $4,
            first_grant_after = NULL,
            payload = $5,
            ever_leased = TRUE
        WHERE tenant = $1
          AND work_id = $2
          AND outcome_kind IS NULL
        RETURNING admitted_at, lease_expires_at
        """;

    private const string CompleteRecoveredIntentSql = """
        WITH updated AS (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = $4,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.lease_id = $3
              AND i.outcome_kind IS NULL
            RETURNING i.tenant, i.work_id, i.revision
        )
        INSERT INTO bifrost_allocation.outcome
            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
        SELECT u.tenant, u.work_id, u.revision, $4, $5, $6, $3, clock_timestamp()
        FROM updated AS u
        """;

    private readonly ConcurrentDictionary<Guid, Task> activeRecoveredTasks = new();

    internal async Task WaitForRecoveredTasksAsync(CancellationToken cancellationToken)
    {
        Task[] snapshot = this.activeRecoveredTasks.Values.ToArray();
        if (snapshot.Length == 0)
        {
            return;
        }

        await Task.WhenAll(snapshot).WaitAsync(cancellationToken);
    }

    internal Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken) =>
        this.RecoverInFlightWorkflowsAsync(cancellationToken, pageSize: 64);

    internal async Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken, int pageSize)
    {
        int effectivePageSize = Math.Max(1, pageSize);
        await this.RecoverKernelLeasesAsync(cancellationToken, effectivePageSize);
        if (this.kernel.QueueDeniedStarts)
        {
            await this.DrainQueuedKernelRunsAsync(cancellationToken);
        }

        var candidates = new List<RecoverableWorkflowCandidate>();
        TimeSpan checkpointGrace = TimeSpan.FromMilliseconds(Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds, 250.0, 2000.0));
        string[] pools = [.. this.kernel.GetRegisteredPools()];

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            string? afterTenant = null;
            string? afterWfName = null;
            int? afterWfVer = null;
            string? afterScope = null;

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await using var cmd = new NpgsqlCommand(ScanRecoverableRunningWorkflowsSql, conn);
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pools });
                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = checkpointGrace });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterTenant ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterWfName ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = afterWfVer is { } v ? v : DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterScope ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = effectivePageSize });

                int pageRows = 0;
                await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
                {
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        pageRows++;
                        string tenant = reader.GetString(0);
                        string workflowName = reader.GetString(1);
                        int workflowVersion = reader.GetInt32(2);
                        string scope = reader.GetString(3);
                        string deploymentId = reader.GetString(4);
                        string graphDigest = reader.GetString(5);
                        long generation = reader.GetInt64(6);
                        int revision = reader.GetInt32(7);
                        bool checkpointStale = reader.GetBoolean(8);
                        Guid? invocationId = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
                        Guid? workId = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetGuid(10);
                        Guid? priorLeaseId = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetGuid(11);
                        DateTimeOffset? admittedAt = await reader.IsDBNullAsync(12, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(12, cancellationToken);
                        string? intentPayloadJson = await reader.IsDBNullAsync(13, cancellationToken) ? null : reader.GetString(13);
                        bool leaseRecoverable = !await reader.IsDBNullAsync(14, cancellationToken) && reader.GetBoolean(14);
                        bool hasOpenIntent = !await reader.IsDBNullAsync(15, cancellationToken) && reader.GetBoolean(15);
                        string? checkpointNodeKey = await reader.IsDBNullAsync(16, cancellationToken) ? null : reader.GetString(16);
                        string? checkpointEffectScope = await reader.IsDBNullAsync(17, cancellationToken) ? null : reader.GetString(17);
                        string? checkpointStateJson = await reader.IsDBNullAsync(18, cancellationToken) ? null : reader.GetString(18);
                        string? checkpointLoopsJson = await reader.IsDBNullAsync(19, cancellationToken) ? null : reader.GetString(19);
                        bool hasStagedCheckpoint = !await reader.IsDBNullAsync(20, cancellationToken);
                        string? checkpointStagedJson = hasStagedCheckpoint ? reader.GetString(20) : null;
                        string? intentPool = await reader.IsDBNullAsync(24, cancellationToken) ? null : reader.GetString(24);

                        afterTenant = tenant;
                        afterWfName = workflowName;
                        afterWfVer = workflowVersion;
                        afterScope = scope;

                        if (!leaseRecoverable && (hasOpenIntent || !checkpointStale || !hasStagedCheckpoint))
                        {
                            continue;
                        }

                        candidates.Add(new RecoverableWorkflowCandidate(
                            Tenant: tenant,
                            WorkflowName: workflowName,
                            WorkflowVersion: workflowVersion,
                            Scope: scope,
                            DeploymentId: deploymentId,
                            GraphDigest: graphDigest,
                            Generation: generation,
                            Revision: revision,
                            InvocationId: invocationId,
                            WorkId: workId,
                            PriorLeaseId: priorLeaseId,
                            AdmittedAt: admittedAt,
                            IntentPayloadJson: intentPayloadJson,
                            IntentPool: intentPool,
                            LeaseRecoverable: leaseRecoverable,
                            CheckpointNodeKey: checkpointNodeKey,
                            CheckpointEffectScope: checkpointEffectScope,
                            CheckpointStateJson: checkpointStateJson,
                            CheckpointLoopsJson: checkpointLoopsJson,
                            CheckpointStagedJson: checkpointStagedJson));
                    }
                }

                if (pageRows < effectivePageSize)
                {
                    break;
                }
            }
        }

        foreach (var candidate in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (candidate.LeaseRecoverable &&
                candidate.InvocationId is { } invocationId &&
                candidate.WorkId is { } workId)
            {
                if (this.activeRecoveredTasks.TryGetValue(workId, out var activeTask))
                {
                    if (!activeTask.IsCompleted)
                    {
                        continue;
                    }

                    this.activeRecoveredTasks.TryRemove(new KeyValuePair<Guid, Task>(workId, activeTask));
                }

                await this.RecoverExpiredOrYieldedIntentAsync(candidate, invocationId, workId, cancellationToken);
            }
            else if (!string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointEffectScope) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointStateJson))
            {
                await this.RecoverUnadmittedCheckpointAsync(candidate, cancellationToken);
            }
        }
    }

    /// <summary>
    /// Takes over kernel leases that expired or whose yield time passed, and runs their steps (#533 DR-10).
    /// </summary>
    /// <remarks>
    /// The store takes each lease over in place: it sets a new lease id on the run row and leaves the slot row, so the
    /// pool place does not move. The step is rebuilt from the run row. A run with a kernel lease never has an effect
    /// permit, because a permit first gives the run a carrier lease; this path therefore needs no quarantine test.
    /// A run row that has no step to run gets no resident payload: its grant finds none and gives the pool place
    /// back. The attempt count of the store seeds the count in memory, and the executor adds one for the attempt it
    /// starts.
    /// </remarks>
    private async Task RecoverKernelLeasesAsync(CancellationToken cancellationToken, int pageSize)
    {
        _ = await this.kernel.ClaimExpiredLeasesAsync(
            cancellationToken,
            pageSize,
            onClaimed: step =>
            {
                var grant = step.Grant;
                grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: true);
                Guid leaseId = grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, grant, leaseId, cancellationToken);
            });
    }

    private async Task DrainQueuedKernelRunsAsync(CancellationToken cancellationToken)
    {
        if (this.AdmitThroughAllocatorOnly)
        {
            return;
        }

        int freeSlots = this.dispatcher.AvailableDirectSlots;
        if (freeSlots == 0)
        {
            return;
        }

        object? reservedRunToken = null;
        int reserved = 0;
        int claimLimit = freeSlots < 0 ? 64 : Math.Min(64, freeSlots);
        if (freeSlots > 0)
        {
            reserved = this.dispatcher.TryReserveDirectSlots(claimLimit, out reservedRunToken);
            if (reserved <= 0)
            {
                return;
            }

            claimLimit = reserved;
        }

        int used = 0;
        try
        {
            var claimed = await this.kernel.ClaimQueuedLeasesAsync(
                this.pendingLimits,
                this.allocationLimits,
                claimLimit,
                cancellationToken);
            foreach (var step in claimed)
            {
                step.Grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: false);
                if (reservedRunToken is not null && used < reserved)
                {
                    used++;
                    _ = this.dispatcher.TryDispatchReservedDirectGrant(reservedRunToken, step.Grant);
                    continue;
                }

                Guid leaseId = step.Grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, step.Grant, leaseId, cancellationToken);
            }
        }
        finally
        {
            int unused = reserved - used;
            if (unused > 0 && reservedRunToken is not null)
            {
                this.dispatcher.ReleaseReservedDirectSlots(reservedRunToken, unused);
            }
        }
    }

    private void StartRecoveredGrantTask(
        Guid taskKey,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        Task? workerTask = null;
        var pending = new Task<Task>(
            async () =>
            {
                try
                {
                    await this.RunRecoveredGrantAsync(grant, initialLeaseId, cancellationToken);
                }
                finally
                {
                    this.activeRecoveredTasks.TryRemove(new KeyValuePair<Guid, Task>(taskKey, workerTask!));
                }
            },
            CancellationToken.None);
        workerTask = pending.Unwrap();
        this.activeRecoveredTasks[taskKey] = workerTask;
        pending.Start(TaskScheduler.Default);
    }

    internal DispatchedGrantPayload? TryHydrateClaimedKernelStepPayload(
        Bifrost.Durable.Workflow.Kernel.WorkflowKernel.RecoveredStep step,
        bool hydratePriorMemos)
    {
        var (workflowName, workflowVersion, scope, deploymentId, graphDigest, generation) = step.Run;
        var (currentNode, effectScope, revision) = (step.CurrentNode, step.EffectScope, step.Revision);
        Guid invocationId = step.Grant.InvocationId;
        var state = DeserializeStoredStateEnvelope(step.StateJson);
        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(step.LoopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var staged = step.StagedJson is { } json ? DeserializeStoredStagedDispatch(json) : null;
        if (currentNode is null || state is null || staged is null)
        {
            return null;
        }

        return new DispatchedGrantPayload
        {
            Kind = "workflow-step",
            DeploymentId = deploymentId,
            GraphDigest = graphDigest,
            WorkflowName = workflowName,
            WorkflowVersion = workflowVersion,
            WorkflowScope = scope,
            Generation = generation,
            JobName = staged.JobName,
            JobVersion = staged.JobVersion,
            OperationKey = staged.OperationKey,
            RequestSchemaId = staged.RequestSchemaId,
            EffectScope = effectScope ?? invocationId.ToString("N"),
            HydratePriorMemos = hydratePriorMemos,
            Input = ToJsonElement(staged.Request),
            ContinuationContext = new StepContinuationContextV1
            {
                WorkflowName = workflowName,
                WorkflowVersion = workflowVersion,
                Scope = scope,
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                CurrentNode = currentNode,
                ExpectedRunRevision = revision,
                CurrentState = state,
                LoopIterations = loops,
            },
        };
    }

    private async ValueTask<AllocationLease?> TryRotateStepLeaseForRetryAsync(
        string tenant,
        Guid workId,
        Guid currentLeaseId,
        string payloadJson,
        DispatchedGrantPayload? workflowPayload,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        string? wfName = null;
        int wfVersion = 0;
        string? wfScope = null;
        long wfGeneration = 0;
        if (workflowPayload is { WorkflowName: { } candidateName } &&
            (workflowPayload.WorkflowScope ?? workflowPayload.ContinuationContext?.Scope) is { } candidateScope)
        {
            wfName = candidateName;
            wfVersion = workflowPayload.EffectiveWorkflowVersion;
            wfScope = candidateScope;
            wfGeneration = Math.Max(1L, workflowPayload.EffectiveGeneration);
        }

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateLeaseForRetrySql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = tenant });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = workId });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = currentLeaseId });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = nextLeaseId });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.options.StepLeaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)wfName ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = wfName is not null ? wfVersion : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)wfScope ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = wfName is not null ? wfGeneration : DBNull.Value });

        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
        return scalar switch
        {
            DateTimeOffset expiresAt => new AllocationLease(workId, nextLeaseId, expiresAt, payloadJson),
            DateTime dt => new AllocationLease(workId, nextLeaseId, new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)), payloadJson),
            _ => null,
        };
    }

    private async Task RecoverExpiredOrYieldedIntentAsync(
        RecoverableWorkflowCandidate candidate,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken)
    {
        bool wasEmptyPayload = string.IsNullOrWhiteSpace(candidate.IntentPayloadJson);
        DispatchedGrantPayload? parsed;
        if (wasEmptyPayload)
        {
            parsed = new DispatchedGrantPayload
            {
                Kind = "workflow-step",
                WorkflowName = candidate.WorkflowName,
                WorkflowVersion = candidate.WorkflowVersion,
                WorkflowScope = candidate.Scope,
                DeploymentId = candidate.DeploymentId,
                GraphDigest = candidate.GraphDigest,
                Generation = candidate.Generation,
            };
        }
        else
        {
            try
            {
                parsed = DeserializeAndHydrateGrantPayload(candidate.IntentPayloadJson!, invocationId, candidate.Scope);
            }
            catch (JsonException)
            {
                return;
            }
        }

        if (parsed is null)
        {
            return;
        }

        if (string.Equals(parsed.Kind, "workflow-step", StringComparison.Ordinal))
        {
            if (string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointStateJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey))
            {
                if (wasEmptyPayload)
                {
                    return;
                }
            }
            else
            {
                var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson);
                var state = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson);
                var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
                    ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
                    : new Dictionary<string, int>(StringComparer.Ordinal);
                if (staged is not null && state is not null)
                {
                    parsed = parsed with
                    {
                        DeploymentId = candidate.DeploymentId,
                        GraphDigest = candidate.GraphDigest,
                        WorkflowName = candidate.WorkflowName,
                        WorkflowVersion = candidate.WorkflowVersion,
                        WorkflowScope = candidate.Scope,
                        Generation = candidate.Generation,
                        JobName = staged.JobName,
                        JobVersion = staged.JobVersion,
                        OperationKey = staged.OperationKey,
                        RequestSchemaId = staged.RequestSchemaId,
                        EffectScope = candidate.CheckpointEffectScope ?? invocationId.ToString("N"),
                        HydratePriorMemos = true,
                        Input = ToJsonElement(staged.Request),
                        ContinuationContext = new StepContinuationContextV1
                        {
                            WorkflowName = candidate.WorkflowName,
                            WorkflowVersion = candidate.WorkflowVersion,
                            Scope = candidate.Scope,
                            DeploymentId = candidate.DeploymentId,
                            GraphDigest = candidate.GraphDigest,
                            CurrentNode = candidate.CheckpointNodeKey,
                            ExpectedRunRevision = candidate.Revision,
                            CurrentState = state,
                            LoopIterations = loops,
                        },
                    };
                }
                else if (wasEmptyPayload)
                {
                    return;
                }
            }
        }

        string updatedPayload;
        if (wasEmptyPayload)
        {
            updatedPayload = string.Empty;
        }
        else
        {
            var compactRecovered = CreateCompactGrantPayload(
                kind: parsed.Kind,
                deploymentId: parsed.DeploymentId,
                graphDigest: parsed.EffectiveGraphDigest,
                workflowName: parsed.WorkflowName,
                workflowVersion: parsed.EffectiveWorkflowVersion,
                workflowScope: parsed.WorkflowScope,
                generation: parsed.EffectiveGeneration,
                jobName: parsed.JobName,
                jobVersion: parsed.JobVersion,
                operationKey: parsed.OperationKey,
                requestSchemaId: parsed.RequestSchemaId,
                effectScope: parsed.EffectScope,
                hydratePriorMemos: true,
                input: parsed.Input,
                continuationContext: parsed.ContinuationContext,
                invocationId: invocationId,
                intentScope: candidate.Scope) with
            {
                WorkflowStart = parsed.WorkflowStart,
            };
            updatedPayload = JsonSerializer.Serialize(compactRecovered, WireOptions);
        }

        Guid newLeaseId = Guid.CreateVersion7();
        DateTimeOffset admittedAt;
        DateTimeOffset expiresAt;
        int recoveredAttempt = 1;

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await using (var lockRunCmd = new NpgsqlCommand(
                """
                SELECT 1
                FROM bifrost_server.workflow_run
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                  AND generation = $5
                  AND revision = $6
                  AND status = 'Running'
                FOR NO KEY UPDATE
                """,
                conn,
                tx))
            {
                lockRunCmd.Parameters.AddWithValue(candidate.Tenant);
                lockRunCmd.Parameters.AddWithValue(candidate.WorkflowName);
                lockRunCmd.Parameters.AddWithValue(candidate.WorkflowVersion);
                lockRunCmd.Parameters.AddWithValue(candidate.Scope);
                lockRunCmd.Parameters.AddWithValue(candidate.Generation);
                lockRunCmd.Parameters.AddWithValue(candidate.Revision);
                if (await lockRunCmd.ExecuteScalarAsync(cancellationToken) is null)
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }
            }

            await using (var lockCmd = new NpgsqlCommand(LockExpiredOrYieldedIntentForRecoverySql, conn, tx))
            {
                lockCmd.Parameters.AddWithValue(candidate.Tenant);
                lockCmd.Parameters.AddWithValue(workId);
                lockCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, Value = (object?)candidate.PriorLeaseId ?? DBNull.Value });
                await using var lockReader = await lockCmd.ExecuteReaderAsync(cancellationToken);
                if (!await lockReader.ReadAsync(cancellationToken))
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }
            }

            bool unconfirmed = await ServerStepStore.HasUnconfirmedExternalEffectsInTransactionAsync(
                tx,
                candidate.Tenant,
                invocationId,
                workId,
                cancellationToken);
            if (unconfirmed)
            {
                await this.QuarantineRecoveredWorkflowInTransactionAsync(tx, candidate, workId, cancellationToken);
                await tx.CommitAsync(cancellationToken);
                this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
                return;
            }

            await using (var claimCmd = new NpgsqlCommand(RotateLockedRecoveredIntentSql, conn, tx))
            {
                claimCmd.Parameters.AddWithValue(candidate.Tenant);
                claimCmd.Parameters.AddWithValue(workId);
                claimCmd.Parameters.AddWithValue(newLeaseId);
                claimCmd.Parameters.AddWithValue(this.options.StepLeaseDuration);
                claimCmd.Parameters.AddWithValue(updatedPayload);

                await using var reader = await claimCmd.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken))
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }

                admittedAt = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
                expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            }

            await using (var bumpRunAttemptCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_run
                SET attempt = attempt + 1
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                  AND generation = $5
                  AND revision = $6
                  AND status = 'Running'
                RETURNING attempt
                """,
                conn,
                tx))
            {
                bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Tenant);
                bumpRunAttemptCmd.Parameters.AddWithValue(candidate.WorkflowName);
                bumpRunAttemptCmd.Parameters.AddWithValue(candidate.WorkflowVersion);
                bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Scope);
                bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Generation);
                bumpRunAttemptCmd.Parameters.AddWithValue(candidate.Revision);
                if (await bumpRunAttemptCmd.ExecuteScalarAsync(cancellationToken) is int storedAttempt)
                {
                    recoveredAttempt = storedAttempt;
                }
            }

            await tx.CommitAsync(cancellationToken);
        }

        var grant = new AllocatedWorkGrant(
            candidate.Tenant,
            invocationId,
            workId,
            admittedAt,
            new AllocationLease(workId, newLeaseId, expiresAt, updatedPayload))
        {
            ResidentPayload = wasEmptyPayload ? parsed : null,
            RecoveredAttempt = recoveredAttempt,
        };

        this.StartRecoveredGrantTask(workId, grant, newLeaseId, cancellationToken);
    }

    private async Task RunRecoveredGrantAsync(
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        AllocationOutcome outcome;
        try
        {
            outcome = await this.ExecuteDispatchedGrantAsync(grant, cancellationToken, fromDispatcherWorker: false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        if (grant.CompletedInline || outcome.Kind == AllocationOutcomeKind.None)
        {
            return;
        }

        var (doneWorkId, doneLeaseId) = grant.ActiveLeaseOverride ?? (grant.WorkId, initialLeaseId);
        short kindCode = (short)outcome.Kind;
        string? resultRef = outcome.Kind == AllocationOutcomeKind.Succeeded
            ? (string.IsNullOrEmpty(outcome.ResultReference) ? "{}" : outcome.ResultReference)
            : null;
        string? reason = outcome.Kind == AllocationOutcomeKind.Succeeded
            ? null
            : (string.IsNullOrWhiteSpace(outcome.Reason) ? "RecoveredStepFailed" : outcome.Reason);

        await using var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(CompleteRecoveredIntentSql, conn);
        cmd.Parameters.AddWithValue(grant.Tenant);
        cmd.Parameters.AddWithValue(doneWorkId);
        cmd.Parameters.AddWithValue(doneLeaseId);
        cmd.Parameters.AddWithValue(kindCode);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)resultRef ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)reason ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }

    private async Task QuarantineRecoveredWorkflowInTransactionAsync(
        NpgsqlTransaction tx,
        RecoverableWorkflowCandidate candidate,
        Guid workId,
        CancellationToken cancellationToken)
    {
        var conn = tx.Connection!;

        await using (var quarantineIntent = new NpgsqlCommand(
            """
            WITH updated AS (
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 4,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL
                WHERE i.tenant = $1
                  AND i.work_id = $2
                  AND i.outcome_kind IS NULL
                RETURNING i.tenant, i.work_id, i.revision, $3::uuid AS lid
            )
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT u.tenant, u.work_id, u.revision, 4, NULL, 'UnconfirmedExternalEffectPermit', u.lid, clock_timestamp()
            FROM updated AS u
            """,
            conn,
            tx))
        {
            quarantineIntent.Parameters.AddWithValue(candidate.Tenant);
            quarantineIntent.Parameters.AddWithValue(workId);
            quarantineIntent.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, Value = (object?)candidate.PriorLeaseId ?? DBNull.Value });
            await quarantineIntent.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var quarantineRun = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = 'ReviewRequired',
                revision = revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND status = 'Running'
            """,
            conn,
            tx))
        {
            quarantineRun.Parameters.AddWithValue(candidate.Tenant);
            quarantineRun.Parameters.AddWithValue(candidate.WorkflowName);
            quarantineRun.Parameters.AddWithValue(candidate.WorkflowVersion);
            quarantineRun.Parameters.AddWithValue(candidate.Scope);
            quarantineRun.Parameters.AddWithValue(candidate.Generation);
            await quarantineRun.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private async Task RecoverUnadmittedCheckpointAsync(
        RecoverableWorkflowCandidate candidate,
        CancellationToken cancellationToken)
    {
        var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson!);
        var stateEnvelope = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson!);
        if (staged is null || stateEnvelope is null)
        {
            return;
        }

        var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
            ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
            : new Dictionary<string, int>(StringComparer.Ordinal);

        string allocatorOperationKey = candidate.Generation > 1
            ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{candidate.Generation}")
            : staged.OperationKey;
        string allocatorScope = FormatWorkflowAllocatorScope(candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var existsCmd = candidate.IntentPool is { } explicitPool
                ? new NpgsqlCommand(
                    """
                    SELECT i.pool
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = $1
                      AND i.pool = $2
                      AND i.scope = $3
                      AND i.operation_key = $4
                    LIMIT 1
                    """,
                    conn)
                : new NpgsqlCommand(
                    """
                    SELECT i.pool
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = $1
                      AND i.pool = ANY($2::text[])
                      AND i.scope = $3
                      AND i.operation_key = $4
                    LIMIT 1
                    """,
                    conn);
            existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = candidate.Tenant });
            if (candidate.IntentPool is { } poolParam)
            {
                existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = poolParam });
            }
            else
            {
                string[] registeredPools = [.. this.kernel.GetRegisteredPools()];
                existsCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = registeredPools });
            }

            existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = allocatorScope });
            existsCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = allocatorOperationKey });
            if (await existsCmd.ExecuteScalarAsync(cancellationToken) is string matchedPool)
            {
                await this.CheckForStrandedSuccessAsync(
                    conn,
                    candidate,
                    candidate.IntentPool ?? matchedPool,
                    allocatorScope,
                    allocatorOperationKey,
                    cancellationToken);
                return;
            }
        }

        await this.EnsureScopeCachedAsync(candidate.Tenant, allocatorScope, cancellationToken);
        await this.EnqueueWorkflowDispatchAsync(
            candidate.Tenant,
            candidate.WorkflowName,
            candidate.WorkflowVersion,
            candidate.Scope,
            candidate.DeploymentId,
            candidate.GraphDigest,
            candidate.Generation,
            candidate.Revision,
            candidate.CheckpointNodeKey!,
            candidate.CheckpointEffectScope!,
            stateEnvelope,
            loops,
            staged,
            cancellationToken,
            hydratePriorMemos: true);
    }

    // A pre-commit HTTP/2 wake could finish the intent before the remote continuation saw
    // its lease. The result alone cannot reconstruct the worker's speculative continuation.
    // Preserve the successful intent and the checkpoint, and surface one operator decision.
    private async Task CheckForStrandedSuccessAsync(
        NpgsqlConnection connection,
        RecoverableWorkflowCandidate candidate,
        string pool,
        string allocatorScope,
        string operationKey,
        CancellationToken cancellationToken)
    {
        if (candidate.WorkId is not Guid workId || candidate.InvocationId is not Guid invocationId ||
            candidate.IntentPayloadJson is null)
        {
            return;
        }

        await using var command = new NpgsqlCommand(
            """
            WITH matched AS MATERIALIZED (
                SELECT i.work_id, i.generation, i.payload AS raw_payload,
                       CASE WHEN pg_input_is_valid(i.payload, 'jsonb') THEN i.payload::jsonb END AS payload
                FROM bifrost_allocation.intent i
                JOIN bifrost_allocation.generation g
                  ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                WHERE i.tenant = $1 AND i.pool = $2 AND i.scope = $3 AND i.operation_key = $4
                  AND i.generation = $5 AND i.invocation_id = $6 AND i.work_id = $7
                  AND i.outcome_kind = 1 AND i.lease_id IS NULL AND i.pruned_at IS NULL
                FOR SHARE OF i, g
            ), quarantined AS (
                UPDATE bifrost_server.workflow_run AS r
                SET status = 'ReviewRequired', revision = r.revision + 1, updated_at = clock_timestamp()
                FROM matched m, bifrost_server.workflow_checkpoint cp
                WHERE r.tenant = $1 AND r.workflow_name = $8 AND r.workflow_version = $9 AND r.scope = $10
                  AND r.generation = m.generation AND r.revision = $11 AND r.status = 'Running'
                  AND cp.run_id = r.run_id AND cp.generation = r.generation AND cp.revision = r.revision
                  AND cp.node_key = r.current_node AND cp.effect_scope = $12
                  AND (m.raw_payload = '' OR (
                      m.payload->>'kind' = 'workflow-step'
                      AND COALESCE(NULLIF(m.payload->>'effectScope', ''), replace($6::uuid::text, '-', '')) = cp.effect_scope
                      AND m.payload->>'workflowName' = r.workflow_name
                      AND COALESCE(m.payload->>'workflowVersion', '1') = r.workflow_version::text
                      AND COALESCE(NULLIF(m.payload->>'workflowScope', ''), m.payload->'continuationContext'->>'scope') = r.scope
                      AND COALESCE(m.payload->>'generation', '1') = r.generation::text
                      AND COALESCE(m.payload->>'deploymentId', '') = r.deployment_id
                      AND COALESCE(NULLIF(m.payload->>'graphDigest', ''), repeat('0', 64)) = CASE WHEN r.graph_digest IN ('', 'sha256:' || repeat('0', 64)) THEN repeat('0', 64) ELSE r.graph_digest END
                      AND m.payload->>'operationKey' = COALESCE(cp.staged_dispatch->>'k', cp.staged_dispatch->>'operationKey')
                      AND m.payload->'continuationContext'->>'currentNode' = cp.node_key
                      AND m.payload->'continuationContext'->>'expectedRunRevision' = r.revision::text))
                RETURNING r.tenant, r.workflow_name, r.workflow_version, r.scope, r.generation, r.revision, r.current_node
            )
            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision, target_node)
            SELECT tenant, workflow_name, workflow_version, scope, 'ReviewRequired', 'recovery',
                   'Missing continuation after successful work ' || $7::uuid::text, generation, generation, revision, current_node
            FROM quarantined
            """, connection);
        command.Parameters.AddWithValue(candidate.Tenant);
        command.Parameters.AddWithValue(string.IsNullOrEmpty(pool) ? (candidate.IntentPool ?? this.options.DefaultPool) : pool);
        command.Parameters.AddWithValue(allocatorScope);
        command.Parameters.AddWithValue(operationKey);
        command.Parameters.AddWithValue(candidate.Generation);
        command.Parameters.AddWithValue(invocationId);
        command.Parameters.AddWithValue(workId);
        command.Parameters.AddWithValue(candidate.WorkflowName);
        command.Parameters.AddWithValue(candidate.WorkflowVersion);
        command.Parameters.AddWithValue(candidate.Scope);
        command.Parameters.AddWithValue(candidate.Revision);
        command.Parameters.AddWithValue(candidate.CheckpointEffectScope!);
        if (await command.ExecuteNonQueryAsync(cancellationToken) == 1)
        {
            this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
        }
    }

    private sealed record RecoverableWorkflowCandidate(
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string DeploymentId,
        string GraphDigest,
        long Generation,
        int Revision,
        Guid? InvocationId,
        Guid? WorkId,
        Guid? PriorLeaseId,
        DateTimeOffset? AdmittedAt,
        string? IntentPayloadJson,
        string? IntentPool,
        bool LeaseRecoverable,
        string? CheckpointNodeKey,
        string? CheckpointEffectScope,
        string? CheckpointStateJson,
        string? CheckpointLoopsJson,
        string? CheckpointStagedJson);
}
