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
               cp.node_key,
               cp.effect_scope,
               cp.state_envelope::text,
               cp.loop_iterations::text,
               cp.staged_dispatch::text AS staged_json,
               r.updated_at AS run_updated_at,
               i.lease_expires_at,
               i.first_grant_after
        FROM bifrost_server.workflow_run AS r
        LEFT JOIN LATERAL (
            SELECT li.invocation_id,
                   li.work_id,
                   li.lease_id,
                   li.lease_expires_at,
                   li.first_grant_after,
                   li.outcome_kind,
                   li.admitted_at,
                   li.payload
            FROM bifrost_allocation.intent AS li
            WHERE li.tenant = r.tenant
              AND li.scope = ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope)
              AND li.generation = r.generation
              AND li.pool = $1
              AND li.work_id IS NOT NULL
              AND li.pruned_at IS NULL
            ORDER BY li.admitted_at DESC
            LIMIT 1
        ) AS i ON TRUE
        LEFT JOIN bifrost_server.workflow_checkpoint AS cp
          ON cp.tenant = r.tenant
         AND cp.workflow_name = r.workflow_name
         AND cp.workflow_version = r.workflow_version
         AND cp.scope = r.scope
         AND cp.revision = r.revision
         AND cp.generation = r.generation
        WHERE r.status = 'Running'
        ) AS q
        WHERE q.lease_recoverable IS TRUE
           OR (q.has_open_intent IS NOT TRUE AND q.checkpoint_stale AND q.staged_json IS NOT NULL)
        ORDER BY COALESCE(q.lease_expires_at, q.first_grant_after, q.run_updated_at) ASC, q.tenant, q.scope
        LIMIT 64
        """;

    private const string RotateLeaseForRetrySql = """
        UPDATE bifrost_allocation.intent
        SET lease_id = $4,
            lease_expires_at = clock_timestamp() + $5
        WHERE tenant = $1
          AND work_id = $2
          AND lease_id = $3
          AND outcome_kind IS NULL
        RETURNING lease_expires_at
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
        ),
        removed_open AS (
            DELETE FROM bifrost_allocation.open_work AS ow
            USING updated AS u
            WHERE ow.pool = $7 AND ow.tenant = u.tenant AND ow.work_id = u.work_id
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

    internal async Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken)
    {
        var candidates = new List<RecoverableWorkflowCandidate>();
        TimeSpan checkpointGrace = TimeSpan.FromMilliseconds(Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds, 250.0, 2000.0));

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var cmd = new NpgsqlCommand(ScanRecoverableRunningWorkflowsSql, conn);
            cmd.Parameters.AddWithValue(this.options.DefaultPool);
            cmd.Parameters.AddWithValue(checkpointGrace);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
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
                    LeaseRecoverable: leaseRecoverable,
                    CheckpointNodeKey: checkpointNodeKey,
                    CheckpointEffectScope: checkpointEffectScope,
                    CheckpointStateJson: checkpointStateJson,
                    CheckpointLoopsJson: checkpointLoopsJson,
                    CheckpointStagedJson: checkpointStagedJson));
            }
        }

        foreach (var candidate in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (candidate.LeaseRecoverable &&
                candidate.InvocationId is { } invocationId &&
                candidate.WorkId is { } workId &&
                !string.IsNullOrWhiteSpace(candidate.IntentPayloadJson))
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

    private async ValueTask<AllocationLease?> TryRotateStepLeaseForRetryAsync(
        string tenant,
        Guid workId,
        Guid currentLeaseId,
        string payloadJson,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateLeaseForRetrySql, conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workId);
        cmd.Parameters.AddWithValue(currentLeaseId);
        cmd.Parameters.AddWithValue(nextLeaseId);
        cmd.Parameters.AddWithValue(this.options.StepLeaseDuration);

        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
        if (scalar is DateTimeOffset expiresAt)
        {
            return new AllocationLease(workId, nextLeaseId, expiresAt, payloadJson);
        }

        if (scalar is DateTime dt)
        {
            return new AllocationLease(workId, nextLeaseId, new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)), payloadJson);
        }

        return null;
    }

    private async Task RecoverExpiredOrYieldedIntentAsync(
        RecoverableWorkflowCandidate candidate,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken)
    {
        DispatchedGrantPayload? parsed;
        try
        {
            parsed = JsonSerializer.Deserialize<DispatchedGrantPayload>(candidate.IntentPayloadJson!, WireOptions);
        }
        catch (JsonException)
        {
            return;
        }

        if (parsed is null)
        {
            return;
        }

        string updatedPayload = JsonSerializer.Serialize(parsed with { HydratePriorMemos = true }, WireOptions);
        Guid newLeaseId = Guid.CreateVersion7();
        DateTimeOffset admittedAt;
        DateTimeOffset expiresAt;

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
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

            await tx.CommitAsync(cancellationToken);
        }

        var grant = new AllocatedWorkGrant(
            candidate.Tenant,
            invocationId,
            workId,
            admittedAt,
            new AllocationLease(workId, newLeaseId, expiresAt, updatedPayload));

        Guid taskKey = workId;
        Task? workerTask = null;
        var pending = new Task<Task>(
            async () =>
            {
                try
                {
                    await this.RunRecoveredGrantAsync(grant, newLeaseId, cancellationToken);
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

    private async Task RunRecoveredGrantAsync(
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        AllocationOutcome outcome;
        try
        {
            outcome = await this.ExecuteDispatchedGrantAsync(grant, cancellationToken);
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
        cmd.Parameters.AddWithValue(this.options.DefaultPool);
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
            ),
            removed_open AS (
                DELETE FROM bifrost_allocation.open_work AS ow
                USING updated AS u
                WHERE ow.pool = $4 AND ow.tenant = u.tenant AND ow.work_id = u.work_id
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
            quarantineIntent.Parameters.AddWithValue(this.options.DefaultPool);
            await quarantineIntent.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var quarantineRun = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = 'ReviewRequired',
                state_envelope = coalesce(state_envelope, (
                    SELECT cp.state_envelope
                    FROM bifrost_server.workflow_checkpoint AS cp
                    WHERE cp.tenant = workflow_run.tenant
                      AND cp.workflow_name = workflow_run.workflow_name
                      AND cp.workflow_version = workflow_run.workflow_version
                      AND cp.scope = workflow_run.scope
                      AND cp.revision = workflow_run.revision)),
                revision = revision + 1,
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
        var staged = JsonSerializer.Deserialize<StagedDispatchIntentV1>(candidate.CheckpointStagedJson!, WireOptions);
        var stateEnvelope = JsonSerializer.Deserialize<StateEnvelopeV1>(candidate.CheckpointStateJson!, WireOptions);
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
            await using var existsCmd = new NpgsqlCommand(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = $1
                      AND i.pool = $2
                      AND i.scope = $3
                      AND i.operation_key = $4
                )
                """,
                conn);
            existsCmd.Parameters.AddWithValue(candidate.Tenant);
            existsCmd.Parameters.AddWithValue(this.options.DefaultPool);
            existsCmd.Parameters.AddWithValue(allocatorScope);
            existsCmd.Parameters.AddWithValue(allocatorOperationKey);
            if ((bool)(await existsCmd.ExecuteScalarAsync(cancellationToken))!)
            {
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
        bool LeaseRecoverable,
        string? CheckpointNodeKey,
        string? CheckpointEffectScope,
        string? CheckpointStateJson,
        string? CheckpointLoopsJson,
        string? CheckpointStagedJson);
}
