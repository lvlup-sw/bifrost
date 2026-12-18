// =============================================================================
// <copyright file="ServerWorkflowRuntime.Operators.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Globalization;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Contracts.Generated;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

public sealed partial class ServerWorkflowRuntime
{
    /// <summary>
    /// Generation-fenced operator <c>pause</c> (<c>POST /bifrost/v1/workflows/{workflowName}/{version}/{scope}:pause</c>):
    /// advances <c>generation</c>, supersedes active allocator leases, resets in-flight HTTP/2 <c>steps:execute</c> streams,
    /// and parks the run in <see cref="ServerWorkflowRunStatus.Paused"/> while buffering arriving signals.
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="request">Optional generation fence and operator audit metadata.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The paused workflow snapshot.</returns>
    public async ValueTask<ServerWorkflowSnapshot> PauseWorkflowAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowPauseRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);

        long priorGeneration;
        string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            var locked = await LockWorkflowRunAsync(tx, tenant, workflowName, workflowVersion, scope, cancellationToken)
                ?? throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");

            if (request?.ExpectedGeneration is { } expectedGen && locked.Generation != expectedGen)
            {
                throw new WorkflowOperatorConflictException(
                    $"Expected generation {expectedGen} on '{scope}', but current generation is {locked.Generation}.");
            }

            if (locked.Status == ServerWorkflowRunStatus.Paused)
            {
                await tx.RollbackAsync(cancellationToken);
                return (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
            }

            if (IsTerminal(locked.Status))
            {
                throw new WorkflowOperatorConflictException(
                    $"Cannot pause workflow run '{scope}' because it is already terminal ({locked.Status}).");
            }

            priorGeneration = locked.Generation;
            long newGeneration = checked(priorGeneration + 1);

            await WorkflowKernel.AdvanceAllocatorGenerationAndSupersedeOpenWorkAsync(tx, tenant, workflowName, workflowVersion, scope, allocatorScope, priorGeneration, newGeneration, cancellationToken);

            await using (var updateRun = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_run
                SET generation = $5,
                    status = 'Paused',
                    active_work_id = NULL,
                    updated_at = clock_timestamp()
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                """,
                conn,
                tx))
            {
                updateRun.Parameters.AddWithValue(tenant);
                updateRun.Parameters.AddWithValue(workflowName);
                updateRun.Parameters.AddWithValue(workflowVersion);
                updateRun.Parameters.AddWithValue(scope);
                updateRun.Parameters.AddWithValue(newGeneration);
                await updateRun.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var pauseWait = new NpgsqlCommand(
                """
                WITH approvals AS (
                    UPDATE bifrost_server.workflow_approval SET generation = $5
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                  AND generation = $6 AND revision = $7 AND status = 'Pending'
                ), signals AS (
                    UPDATE bifrost_server.workflow_signal_cursor SET generation = $5
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                  AND generation = $6 AND revision = $7 AND status = 'Pending'
                )
                DELETE FROM bifrost_server.workflow_queue
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                """,
                conn,
                tx))
            {
                pauseWait.Parameters.AddWithValue(tenant);
                pauseWait.Parameters.AddWithValue(workflowName);
                pauseWait.Parameters.AddWithValue(workflowVersion);
                pauseWait.Parameters.AddWithValue(scope);
                pauseWait.Parameters.AddWithValue(newGeneration);
                pauseWait.Parameters.AddWithValue(priorGeneration);
                pauseWait.Parameters.AddWithValue(locked.Revision);
                await pauseWait.ExecuteNonQueryAsync(cancellationToken);
            }

            await RecordOperatorEventAsync(
                tx,
                tenant,
                workflowName,
                workflowVersion,
                scope,
                action: "Paused",
                request?.Actor,
                request?.Reason,
                priorGeneration,
                newGeneration,
                locked.Revision,
                locked.CurrentNode,
                locked.DeploymentId,
                cancellationToken);

            await tx.CommitAsync(cancellationToken);
        }

        _ = this.stepExecutor.CancelActiveStreams(tenant, allocatorScope, priorGeneration);
        return (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
    }

    /// <summary>
    /// Generation-fenced operator <c>resume</c> (<c>POST /bifrost/v1/workflows/{workflowName}/{version}/{scope}:resume</c>),
    /// supporting cross-deployment migration and <c>IWorkflowStateUpcaster</c> transformation via <c>B2</c> <c>upcast_and_prepare</c>.
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="request">Optional target deployment, expected generation, and operator audit metadata.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The resumed workflow snapshot.</returns>
    public async ValueTask<ServerWorkflowSnapshot> ResumeWorkflowAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowResumeRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);

        var current = await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken)
            ?? throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");

        if (request?.ExpectedGeneration is { } expectedGen && current.Generation != expectedGen)
        {
            throw new WorkflowOperatorConflictException(
                $"Expected generation {expectedGen} on '{scope}', but current generation is {current.Generation}.");
        }

        if (current.Status != ServerWorkflowRunStatus.Paused)
        {
            throw new WorkflowOperatorConflictException(
                $"Cannot resume workflow run '{scope}' because its status is '{current.Status}', not 'Paused'.");
        }

        string targetDeploymentId = !string.IsNullOrWhiteSpace(request?.TargetDeploymentId)
            ? request.TargetDeploymentId.Trim()
            : current.DeploymentId;
        bool crossDeployment = !string.Equals(targetDeploymentId, current.DeploymentId, StringComparison.Ordinal);

        var latestCheckpoint = await this.LoadLatestCheckpointForNodeAsync(
            tenant,
            workflowName,
            workflowVersion,
            scope,
            current.CurrentNode,
            cancellationToken);

        string targetGraphDigest = current.GraphDigest;
        StateEnvelopeV1 nextState = current.State;
        string? nextNode = current.CurrentNode;
        IReadOnlyDictionary<string, int> nextLoops = latestCheckpoint?.LoopIterations ?? new Dictionary<string, int>(StringComparer.Ordinal);
        StagedDispatchIntentV1? nextDispatch = latestCheckpoint?.StagedDispatch;
        string? rawSleepStagedJson = nextDispatch is null && TryParseStoredSleepTicket(latestCheckpoint?.RawStagedJson, out _, out _)
            ? latestCheckpoint!.RawStagedJson
            : null;
        string effectScope = latestCheckpoint?.EffectScope ?? Guid.CreateVersion7().ToString("N");

        if (crossDeployment)
        {
            int? targetSchemaVersion = null;
            if (this.deploymentRegistry is not null)
            {
                var validated = await this.deploymentRegistry.ValidateMigrationTargetAsync(
                    tenant,
                    targetDeploymentId,
                    workflowName,
                    workflowVersion,
                    current.CurrentNode,
                    current.State,
                    cancellationToken);
                targetGraphDigest = validated.GraphDigest;
                targetSchemaVersion = validated.TargetSchemaVersion;
            }

            var evalResult = await this.remoteBindings.EvaluateItemAsync(
                tenant,
                targetDeploymentId,
                targetGraphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = Guid.CreateVersion7().ToString("N"),
                    EvaluateKind = BindingEvaluateKindV1.UpcastAndPrepare,
                    WorkflowName = workflowName,
                    WorkflowVersion = workflowVersion,
                    CurrentNode = current.CurrentNode,
                    ExpectedRunRevision = current.Revision,
                    CurrentState = current.State,
                    TargetSchemaVersion = targetSchemaVersion,
                    Arguments = [],
                    LoopIterations = nextLoops,
                    EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);
            if (!evalResult.Succeeded || evalResult.Continuation is null)
            {
                throw new DeploymentPreflightException(
                    $"Target deployment '{targetDeploymentId}' failed upcast_and_prepare: {evalResult.ErrorCode} {evalResult.ErrorMessage}".Trim());
            }

            this.ValidateStateEnvelope(evalResult.Continuation.NextState);
            nextState = evalResult.Continuation.NextState;
            nextNode = evalResult.Continuation.NextNode;
            nextLoops = evalResult.Continuation.LoopIterations;
            nextDispatch = evalResult.Continuation.NextDispatch ?? nextDispatch;
            if (nextDispatch is null &&
                !string.IsNullOrWhiteSpace(nextNode) &&
                evalResult.Continuation.SleepDurationMs is { } migratedSleepMs)
            {
                DateTimeOffset now = this.clock.GetUtcNow();
                TimeSpan dur = TimeSpan.FromMilliseconds(Math.Max(0, migratedSleepMs));
                DateTimeOffset wakeAt = dur < DateTimeOffset.MaxValue - now ? now + dur : DateTimeOffset.MaxValue;
                rawSleepStagedJson = SerializeStoredSleepTicket(Guid.CreateVersion7(), wakeAt, dur);
            }
            else if (nextDispatch is not null || string.IsNullOrWhiteSpace(nextNode))
            {
                rawSleepStagedJson = null;
            }
        }

        var nextStatus = string.IsNullOrWhiteSpace(nextNode)
            ? ServerWorkflowRunStatus.Succeeded
            : nextDispatch is not null
                ? ServerWorkflowRunStatus.Running
                : ServerWorkflowRunStatus.Waiting;

        long newGeneration = checked(current.Generation + 1);
        int newRevision = current.Revision + 1;
        string stateJson = JsonSerializer.Serialize(nextState, WireOptions);
        string loopsJson = JsonSerializer.Serialize(nextLoops, WireOptions);
        string? stagedJson = nextDispatch is not null
            ? JsonSerializer.Serialize(nextDispatch, WireOptions)
            : rawSleepStagedJson;
        Guid resumedSleepCursorId = Guid.Empty;
        DateTimeOffset resumedSleepWakeAt = default;
        bool hasResumedSleepTicket = nextDispatch is null &&
            !string.IsNullOrWhiteSpace(nextNode) &&
            TryParseStoredSleepTicket(rawSleepStagedJson, out resumedSleepCursorId, out resumedSleepWakeAt);

        DateTimeOffset? resumedWaitTimeoutAt = null;
        string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await WorkflowKernel.AdvanceAllocatorGenerationAndSupersedeOpenWorkAsync(tx, tenant, workflowName, workflowVersion, scope, allocatorScope, current.Generation, newGeneration, cancellationToken);

            await using var updateCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_run
                SET generation = $7,
                    revision = $8,
                    deployment_id = $9,
                    graph_digest = $10,
                    status = $11,
                    current_node = $12,
                    current_effect_scope = $13,
                    staged_dispatch = $14::jsonb,
                    active_work_id = NULL,
                    updated_at = clock_timestamp()
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                  AND generation = $5
                  AND revision = $6
                  AND status = 'Paused'
                """,
                conn,
                tx);
            updateCmd.Parameters.AddWithValue(tenant);
            updateCmd.Parameters.AddWithValue(workflowName);
            updateCmd.Parameters.AddWithValue(workflowVersion);
            updateCmd.Parameters.AddWithValue(scope);
            updateCmd.Parameters.AddWithValue(current.Generation);
            updateCmd.Parameters.AddWithValue(current.Revision);
            updateCmd.Parameters.AddWithValue(newGeneration);
            updateCmd.Parameters.AddWithValue(newRevision);
            updateCmd.Parameters.AddWithValue(targetDeploymentId);
            updateCmd.Parameters.AddWithValue(targetGraphDigest);
            updateCmd.Parameters.AddWithValue(nextStatus.ToString());
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)nextNode ?? DBNull.Value });
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = string.IsNullOrWhiteSpace(nextNode) ? DBNull.Value : effectScope });
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Jsonb, Value = (object?)stagedJson ?? DBNull.Value });

            int rows = await updateCmd.ExecuteNonQueryAsync(cancellationToken);
            if (rows == 0)
            {
                throw new WorkflowOperatorConflictException(
                    $"Concurrent modification prevented resuming workflow '{scope}' at generation {current.Generation}.");
            }

            await RecordCheckpointAsync(
                tx,
                current.RunId,
                newGeneration,
                newRevision,
                string.IsNullOrWhiteSpace(nextNode) ? null : nextNode,
                string.IsNullOrWhiteSpace(nextNode) ? null : effectScope,
                stateJson,
                loopsJson,
                nextDispatch,
                cancellationToken,
                rawStagedJsonOverride: rawSleepStagedJson);

            if (hasResumedSleepTicket)
            {
                await UpsertSleepQueueRowInTransactionAsync(
                    tx,
                    this.options.DefaultPool,
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    resumedSleepCursorId,
                    resumedSleepWakeAt,
                    cancellationToken);
            }
            else if (nextStatus == ServerWorkflowRunStatus.Waiting && !string.IsNullOrWhiteSpace(nextNode))
            {
                await using var rebindApprovalCmd = new NpgsqlCommand(
                    """
                    WITH rebound AS (
                        UPDATE bifrost_server.workflow_approval
                        SET generation = $7,
                            revision = $8
                        WHERE tenant = $1
                          AND workflow_name = $2
                          AND workflow_version = $3
                          AND scope = $4
                          AND generation = $5
                          AND node_key = $6
                          AND status = 'Pending'
                        RETURNING approval_id, timeout_at
                    ),
                    requeued AS (
                        INSERT INTO bifrost_server.workflow_queue
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                        SELECT $9, $1, $2, $3, $4, r.approval_id, clock_timestamp(), r.timeout_at, $10
                        FROM rebound AS r
                        WHERE r.timeout_at IS NOT NULL
                        ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                        SET pool = EXCLUDED.pool,
                            invocation_id = EXCLUDED.invocation_id,
                            queued_at = EXCLUDED.queued_at,
                            not_before = EXCLUDED.not_before,
                            queue_kind = EXCLUDED.queue_kind
                    )
                    SELECT timeout_at FROM rebound LIMIT 1
                    """,
                    conn,
                    tx);
                rebindApprovalCmd.Parameters.AddWithValue(tenant);
                rebindApprovalCmd.Parameters.AddWithValue(workflowName);
                rebindApprovalCmd.Parameters.AddWithValue(workflowVersion);
                rebindApprovalCmd.Parameters.AddWithValue(scope);
                rebindApprovalCmd.Parameters.AddWithValue(current.Generation);
                rebindApprovalCmd.Parameters.AddWithValue(nextNode);
                rebindApprovalCmd.Parameters.AddWithValue(newGeneration);
                rebindApprovalCmd.Parameters.AddWithValue(newRevision);
                rebindApprovalCmd.Parameters.AddWithValue(this.options.DefaultPool);
                rebindApprovalCmd.Parameters.AddWithValue(WorkflowKernel.QueueKindApprovalTimeout);
                await using (var reader = await rebindApprovalCmd.ExecuteReaderAsync(cancellationToken))
                {
                    if (await reader.ReadAsync(cancellationToken) && !await reader.IsDBNullAsync(0, cancellationToken))
                    {
                        resumedWaitTimeoutAt = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
                    }
                }

                await using var rebindSignalCmd = new NpgsqlCommand(
                    """
                    WITH rebound AS (
                        UPDATE bifrost_server.workflow_signal_cursor
                        SET generation = $7,
                            revision = $8
                        WHERE tenant = $1
                          AND workflow_name = $2
                          AND workflow_version = $3
                          AND scope = $4
                          AND generation = $5
                          AND node_key = $6
                          AND status = 'Pending'
                        RETURNING cursor_id, timeout_at
                    ),
                    requeued AS (
                        INSERT INTO bifrost_server.workflow_queue
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                        SELECT $9, $1, $2, $3, $4, r.cursor_id, clock_timestamp(), r.timeout_at, $10
                        FROM rebound AS r
                        WHERE r.timeout_at IS NOT NULL
                        ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                        SET pool = EXCLUDED.pool,
                            invocation_id = EXCLUDED.invocation_id,
                            queued_at = EXCLUDED.queued_at,
                            not_before = EXCLUDED.not_before,
                            queue_kind = EXCLUDED.queue_kind
                    )
                    SELECT timeout_at FROM rebound LIMIT 1
                    """,
                    conn,
                    tx);
                rebindSignalCmd.Parameters.AddWithValue(tenant);
                rebindSignalCmd.Parameters.AddWithValue(workflowName);
                rebindSignalCmd.Parameters.AddWithValue(workflowVersion);
                rebindSignalCmd.Parameters.AddWithValue(scope);
                rebindSignalCmd.Parameters.AddWithValue(current.Generation);
                rebindSignalCmd.Parameters.AddWithValue(nextNode);
                rebindSignalCmd.Parameters.AddWithValue(newGeneration);
                rebindSignalCmd.Parameters.AddWithValue(newRevision);
                rebindSignalCmd.Parameters.AddWithValue(this.options.DefaultPool);
                rebindSignalCmd.Parameters.AddWithValue(WorkflowKernel.QueueKindSignalTimeout);
                await using (var reader = await rebindSignalCmd.ExecuteReaderAsync(cancellationToken))
                {
                    if (await reader.ReadAsync(cancellationToken) && !await reader.IsDBNullAsync(0, cancellationToken))
                    {
                        resumedWaitTimeoutAt = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
                    }
                }
            }

            await RecordOperatorEventAsync(
                tx,
                tenant,
                workflowName,
                workflowVersion,
                scope,
                crossDeployment ? "ResumedOnDeployment" : "Resumed",
                request?.Actor,
                request?.Reason,
                current.Generation,
                newGeneration,
                newRevision,
                nextNode,
                targetDeploymentId,
                cancellationToken);

            await tx.CommitAsync(cancellationToken);
        }

        if (nextDispatch is not null && !string.IsNullOrWhiteSpace(nextNode))
        {
            await this.EnqueueWorkflowDispatchAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                targetDeploymentId,
                targetGraphDigest,
                newGeneration,
                newRevision,
                nextNode,
                effectScope,
                nextState,
                nextLoops,
                nextDispatch,
                cancellationToken,
                hydratePriorMemos: true);
        }
        else if (hasResumedSleepTicket)
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(resumedSleepWakeAt, notifyPeers: true);
        }
        else if (nextStatus == ServerWorkflowRunStatus.Waiting)
        {
            if (resumedWaitTimeoutAt is { } waitDue)
            {
                this.kernel.RecordTimedWaitParked();
                this.ArmLocalWakeTimer(waitDue, notifyPeers: true);
            }

            return await this.DrainBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken)
                ?? (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
        }
        else if (IsSettledForAttach(nextStatus))
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }

        return (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
    }

    /// <summary>
    /// Generation-fenced operator <c>restart --from-step</c> (<c>POST /bifrost/v1/workflows/{workflowName}/{version}/{scope}:restart</c>),
    /// restoring the recorded <c>U-7</c> pre-step state snapshot at <c>FromNode</c> without replaying upstream code, preserving
    /// upstream approvals, and retaining <c>FromNode</c>'s sub-step memos when <c>ClearMemos == false</c>.
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="request">The target historical node, memo policy, and optional deployment migration target.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The restarted workflow snapshot.</returns>
    public async ValueTask<ServerWorkflowSnapshot> RestartWorkflowAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowRestartRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.FromNode);

        var current = await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken)
            ?? throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");

        if (request.ExpectedGeneration is { } expectedGen && current.Generation != expectedGen)
        {
            throw new WorkflowOperatorConflictException(
                $"Expected generation {expectedGen} on '{scope}', but current generation is {current.Generation}.");
        }

        var checkpoint = await this.LoadLatestCheckpointForNodeAsync(
            tenant,
            workflowName,
            workflowVersion,
            scope,
            request.FromNode,
            cancellationToken)
            ?? throw new KeyNotFoundException(
                $"Node '{request.FromNode}' has no committed U-7 checkpoint in workflow run '{scope}'.");

        string targetDeploymentId = !string.IsNullOrWhiteSpace(request.TargetDeploymentId)
            ? request.TargetDeploymentId.Trim()
            : current.DeploymentId;
        bool crossDeployment = !string.Equals(targetDeploymentId, current.DeploymentId, StringComparison.Ordinal);

        string targetGraphDigest = current.GraphDigest;
        StateEnvelopeV1 restoredState = checkpoint.State;
        IReadOnlyDictionary<string, int> restoredLoops = checkpoint.LoopIterations;
        StagedDispatchIntentV1? restoredDispatch = checkpoint.StagedDispatch;
        string restoredNode = request.FromNode;

        if (crossDeployment)
        {
            int? targetSchemaVersion = null;
            if (this.deploymentRegistry is not null)
            {
                var validated = await this.deploymentRegistry.ValidateMigrationTargetAsync(
                    tenant,
                    targetDeploymentId,
                    workflowName,
                    workflowVersion,
                    request.FromNode,
                    restoredState,
                    cancellationToken);
                targetGraphDigest = validated.GraphDigest;
                targetSchemaVersion = validated.TargetSchemaVersion;
            }

            var evalResult = await this.remoteBindings.EvaluateItemAsync(
                tenant,
                targetDeploymentId,
                targetGraphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = Guid.CreateVersion7().ToString("N"),
                    EvaluateKind = BindingEvaluateKindV1.UpcastAndPrepare,
                    WorkflowName = workflowName,
                    WorkflowVersion = workflowVersion,
                    CurrentNode = request.FromNode,
                    ExpectedRunRevision = current.Revision,
                    CurrentState = restoredState,
                    TargetSchemaVersion = targetSchemaVersion,
                    Arguments = [],
                    LoopIterations = restoredLoops,
                    EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);
            if (!evalResult.Succeeded || evalResult.Continuation is null)
            {
                throw new DeploymentPreflightException(
                    $"Target deployment '{targetDeploymentId}' failed upcast_and_prepare on restart: {evalResult.ErrorCode} {evalResult.ErrorMessage}".Trim());
            }

            this.ValidateStateEnvelope(evalResult.Continuation.NextState);
            restoredState = evalResult.Continuation.NextState;
            restoredLoops = evalResult.Continuation.LoopIterations;
            restoredDispatch = evalResult.Continuation.NextDispatch ?? restoredDispatch;
        }

        string effectScope = request.ClearMemos
            ? Guid.CreateVersion7().ToString("N")
            : checkpoint.EffectScope;
        bool hydrateMemos = !request.ClearMemos;

        var nextStatus = restoredDispatch is not null
            ? ServerWorkflowRunStatus.Running
            : ServerWorkflowRunStatus.Waiting;

        long priorGeneration = current.Generation;
        long newGeneration = checked(priorGeneration + 1);
        int newRevision;
        string stateJson = JsonSerializer.Serialize(restoredState, WireOptions);
        string loopsJson = JsonSerializer.Serialize(restoredLoops, WireOptions);
        string? restoredStagedJson = restoredDispatch is not null ? JsonSerializer.Serialize(restoredDispatch, WireOptions) : null;

        string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            var locked = await LockWorkflowRunAsync(tx, tenant, workflowName, workflowVersion, scope, cancellationToken)
                ?? throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");
            if (locked.Generation != priorGeneration)
            {
                throw new WorkflowOperatorConflictException(
                    $"Concurrent operator generation change prevented restarting workflow '{scope}' from '{request.FromNode}'.");
            }

            newRevision = locked.Revision + 1;
            await WorkflowKernel.AdvanceAllocatorGenerationAndSupersedeOpenWorkAsync(tx, tenant, workflowName, workflowVersion, scope, allocatorScope, priorGeneration, newGeneration, cancellationToken);

            await using var updateCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_run
                SET generation = $6,
                    revision = $7,
                    deployment_id = $8,
                    graph_digest = $9,
                    status = $10,
                    current_node = $11,
                    current_effect_scope = $12,
                    staged_dispatch = $13::jsonb,
                    active_work_id = NULL,
                    updated_at = clock_timestamp()
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                  AND generation = $5
                """,
                conn,
                tx);
            updateCmd.Parameters.AddWithValue(tenant);
            updateCmd.Parameters.AddWithValue(workflowName);
            updateCmd.Parameters.AddWithValue(workflowVersion);
            updateCmd.Parameters.AddWithValue(scope);
            updateCmd.Parameters.AddWithValue(priorGeneration);
            updateCmd.Parameters.AddWithValue(newGeneration);
            updateCmd.Parameters.AddWithValue(newRevision);
            updateCmd.Parameters.AddWithValue(targetDeploymentId);
            updateCmd.Parameters.AddWithValue(targetGraphDigest);
            updateCmd.Parameters.AddWithValue(nextStatus.ToString());
            updateCmd.Parameters.AddWithValue(restoredNode);
            updateCmd.Parameters.AddWithValue(effectScope);
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Jsonb, Value = (object?)restoredStagedJson ?? DBNull.Value });

            int rows = await updateCmd.ExecuteNonQueryAsync(cancellationToken);
            if (rows == 0)
            {
                throw new WorkflowOperatorConflictException(
                    $"Concurrent modification prevented restarting workflow '{scope}' from '{request.FromNode}'.");
            }

            await RecordCheckpointAsync(
                tx,
                locked.RunId,
                newGeneration,
                newRevision,
                restoredNode,
                effectScope,
                stateJson,
                loopsJson,
                restoredDispatch,
                cancellationToken);

            await RecordOperatorEventAsync(
                tx,
                tenant,
                workflowName,
                workflowVersion,
                scope,
                action: "RestartedFromStep",
                request.Actor,
                request.Reason,
                priorGeneration,
                newGeneration,
                newRevision,
                restoredNode,
                targetDeploymentId,
                cancellationToken);

            await tx.CommitAsync(cancellationToken);
        }

        _ = this.stepExecutor.CancelActiveStreams(tenant, allocatorScope, priorGeneration);

        if (restoredDispatch is not null)
        {
            await this.EnqueueWorkflowDispatchAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                targetDeploymentId,
                targetGraphDigest,
                newGeneration,
                newRevision,
                restoredNode,
                effectScope,
                restoredState,
                restoredLoops,
                restoredDispatch,
                cancellationToken,
                hydratePriorMemos: hydrateMemos);
        }
        else if (nextStatus == ServerWorkflowRunStatus.Waiting)
        {
            return await this.DrainBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken)
                ?? (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
        }

        return (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
    }

    /// <summary>
    /// Mints a deterministic HMAC-authenticated <see cref="Awakeable{TPayload}"/> token fenced by <paramref name="request"/>'s active lease token.
    /// </summary>
    /// <param name="request">The awakeable creation request.</param>
    /// <param name="leaseCodec">The server lease token verifier.</param>
    /// <param name="awakeableCodec">The server awakeable token signer.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The fence status and minted awakeable token.</returns>
    public async ValueTask<(LeaseFenceStatus Status, Awakeable<JsonElement>? Awakeable)> CreateAwakeableAsync(
        ServerAwakeableCreateRequest request,
        ServerLeaseTokenCodec leaseCodec,
        AwakeableTokenCodec awakeableCodec,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(leaseCodec);
        ArgumentNullException.ThrowIfNull(awakeableCodec);

        if (!leaseCodec.TryValidate(request.LeaseToken, DateTimeOffset.UtcNow, out var leaseClaims, out bool expired))
        {
            return (expired ? LeaseFenceStatus.StaleLease : LeaseFenceStatus.Unauthorized, null);
        }

        string expectedAllocatorScope = FormatWorkflowAllocatorScope(request.WorkflowName, request.WorkflowVersion, request.Scope);
        if (!string.Equals(leaseClaims!.Tenant, request.Tenant, StringComparison.Ordinal) ||
            (!string.Equals(leaseClaims.Scope, expectedAllocatorScope, StringComparison.Ordinal) &&
             !string.Equals(leaseClaims.Scope, request.Scope, StringComparison.Ordinal)) ||
            !string.Equals(leaseClaims.EffectScope, request.EffectScope, StringComparison.Ordinal))
        {
            return (LeaseFenceStatus.Forbidden, null);
        }

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var checkCmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1
                FROM bifrost_allocation.intent
                WHERE tenant = $1
                  AND invocation_id = $2
                  AND generation = $3
                  AND work_id = $4
                  AND lease_id = $5
                  AND outcome_kind IS NULL
                  AND lease_expires_at > clock_timestamp()
            ) OR EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_slot AS s
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = s.tenant
                 AND wr.workflow_name = s.workflow_name
                 AND wr.workflow_version = s.workflow_version
                 AND wr.scope = s.scope
                WHERE s.tenant = $1
                  AND s.work_id = $4
                  AND s.invocation_id = $2
                  AND wr.active_work_id = s.work_id
                  AND wr.generation = $3
                  AND wr.status = 'Running'
                  AND wr.lease_id = $5
                  AND wr.lease_expires_at > clock_timestamp()
            )
            """,
            conn);
        checkCmd.Parameters.AddWithValue(leaseClaims.Tenant);
        checkCmd.Parameters.AddWithValue(leaseClaims.InvocationId);
        checkCmd.Parameters.AddWithValue(leaseClaims.Generation);
        checkCmd.Parameters.AddWithValue(leaseClaims.WorkId);
        checkCmd.Parameters.AddWithValue(leaseClaims.LeaseId);
        if (await checkCmd.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return (LeaseFenceStatus.StaleLease, null);
        }

        string correlationId = AwakeableTokenCodec.DeriveCorrelationId(request.EffectScope, request.SignalName);
        string token = awakeableCodec.Mint(new AwakeableClaims
        {
            Tenant = request.Tenant,
            WorkflowName = request.WorkflowName,
            WorkflowVersion = request.WorkflowVersion,
            Scope = request.Scope,
            Generation = leaseClaims.Generation,
            SignalName = request.SignalName,
            CorrelationId = correlationId,
        });

        return (LeaseFenceStatus.Applied, new Awakeable<JsonElement>
        {
            Id = token,
            SignalName = request.SignalName,
            CorrelationId = correlationId,
        });
    }

    /// <summary>Resolves a signed <see cref="Awakeable{TPayload}"/> token by delivering its correlated workflow signal.</summary>
    /// <param name="callerTenant">Optional authenticated tenant claim from the caller; when present, must match the token's tenant.</param>
    /// <param name="request">The awakeable resolution request.</param>
    /// <param name="awakeableCodec">The server awakeable token verifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The fence status and updated workflow snapshot.</returns>
    public ValueTask<(LeaseFenceStatus Status, ServerWorkflowSnapshot? Snapshot)> ResolveAwakeableAsync(
        string? callerTenant,
        ServerAwakeableResolveRequest request,
        AwakeableTokenCodec awakeableCodec,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(awakeableCodec);
        object envelope = new
        {
            status = "resolved",
            payload = request.Payload,
        };
        return this.CompleteAwakeableCoreAsync(callerTenant, request.AwakeableId, envelope, awakeableCodec, cancellationToken);
    }

    /// <summary>Rejects a signed <see cref="Awakeable{TPayload}"/> token by delivering a rejection envelope to its correlated workflow signal.</summary>
    /// <param name="callerTenant">Optional authenticated tenant claim from the caller; when present, must match the token's tenant.</param>
    /// <param name="request">The awakeable rejection request.</param>
    /// <param name="awakeableCodec">The server awakeable token verifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The fence status and updated workflow snapshot.</returns>
    public ValueTask<(LeaseFenceStatus Status, ServerWorkflowSnapshot? Snapshot)> RejectAwakeableAsync(
        string? callerTenant,
        ServerAwakeableRejectRequest request,
        AwakeableTokenCodec awakeableCodec,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(awakeableCodec);
        object envelope = new
        {
            status = "rejected",
            errorCode = request.ErrorCode,
            reason = request.Reason,
        };
        return this.CompleteAwakeableCoreAsync(callerTenant, request.AwakeableId, envelope, awakeableCodec, cancellationToken);
    }

    private static async Task<LockedRunHead?> LockWorkflowRunAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id, deployment_id, graph_digest, generation, revision, status, current_node
            FROM bifrost_server.workflow_run
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
            FOR UPDATE
            """,
            tx.Connection,
            tx);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new LockedRunHead(
            RunId: reader.GetGuid(0),
            DeploymentId: reader.GetString(1),
            GraphDigest: reader.GetString(2),
            Generation: reader.GetInt64(3),
            Revision: reader.GetInt32(4),
            Status: Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(5), ignoreCase: true),
            CurrentNode: await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6));
    }

    private static async Task RecordOperatorEventAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string action,
        string? actor,
        string? reason,
        long priorGeneration,
        long newGeneration,
        int revision,
        string? targetNode,
        string? targetDeploymentId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_operator_event (
                tenant, workflow_name, workflow_version, scope, action, actor, reason,
                prior_generation, new_generation, revision, target_node, target_deployment_id
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            """,
            tx.Connection,
            tx);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(action);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)actor ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)reason ?? DBNull.Value });
        cmd.Parameters.AddWithValue(priorGeneration);
        cmd.Parameters.AddWithValue(newGeneration);
        cmd.Parameters.AddWithValue(revision);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)targetNode ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)targetDeploymentId ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task<StoredCheckpoint?> LoadLatestCheckpointForNodeAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string? nodeKey,
        CancellationToken cancellationToken)
    {
        var checkpoint = await this.kernel.LoadLatestCheckpointForNodeAsync(
            tenant, workflowName, workflowVersion, scope, nodeKey, cancellationToken);
        if (checkpoint is null)
        {
            return null;
        }

        var state = DeserializeStoredStateEnvelope(checkpoint.StateJson!)!;
        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(checkpoint.LoopsJson!, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var staged = checkpoint.StagedJson is { } json ? DeserializeStoredStagedDispatch(json) : null;
        return new StoredCheckpoint(checkpoint.Revision, checkpoint.EffectScope, state, loops, staged, checkpoint.StagedJson);
    }

    private async ValueTask<(LeaseFenceStatus Status, ServerWorkflowSnapshot? Snapshot)> CompleteAwakeableCoreAsync(
        string? callerTenant,
        string awakeableId,
        object signalEnvelope,
        AwakeableTokenCodec awakeableCodec,
        CancellationToken cancellationToken)
    {
        if (!awakeableCodec.TryValidate(awakeableId, out var claims) || claims is null)
        {
            return (LeaseFenceStatus.Unauthorized, null);
        }

        if (!string.IsNullOrWhiteSpace(callerTenant) &&
            !string.Equals(callerTenant, claims.Tenant, StringComparison.Ordinal))
        {
            return (LeaseFenceStatus.Forbidden, null);
        }

        try
        {
            var updated = await this.SignalWorkflowCoreAsync(
                claims.Tenant,
                claims.WorkflowName,
                claims.WorkflowVersion,
                claims.Scope,
                new ServerWorkflowSignalRequest
                {
                    SignalName = claims.SignalName,
                    DeduplicationId = claims.CorrelationId,
                    Payload = signalEnvelope,
                },
                requiredAwakeableGeneration: claims.Generation,
                cancellationToken);
            return (LeaseFenceStatus.Applied, updated);
        }
        catch (KeyNotFoundException)
        {
            return (LeaseFenceStatus.StaleLease, null);
        }
        catch (InvalidOperationException)
        {
            return (LeaseFenceStatus.StaleLease, null);
        }
    }

    private sealed record LockedRunHead(
        Guid RunId,
        string DeploymentId,
        string GraphDigest,
        long Generation,
        int Revision,
        ServerWorkflowRunStatus Status,
        string? CurrentNode);

    private sealed record StoredCheckpoint(
        int Revision,
        string EffectScope,
        StateEnvelopeV1 State,
        IReadOnlyDictionary<string, int> LoopIterations,
        StagedDispatchIntentV1? StagedDispatch,
        string? RawStagedJson = null);
}
