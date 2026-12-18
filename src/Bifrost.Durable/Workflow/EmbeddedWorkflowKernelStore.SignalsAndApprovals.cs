// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.SignalsAndApprovals.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal static partial class EmbeddedWorkflowKernelStore
{
    private const string SignalPayloadConflictMessage = "The signal delivery identity already exists with a different payload or schema.";

    internal readonly record struct KernelPoolNotification(
        string Pool,
        bool QueuedDispatch,
        DateTimeOffset? ScheduledWakeAtUtc = null);

    internal sealed record KernelAppliedTransitionOutcome(
        bool Applied,
        DispatchIntent? FirstIntent,
        string? TargetPool,
        DateTimeOffset? ScheduledWakeAtUtc,
        bool QueuedDispatch,
        IReadOnlyList<KernelPoolNotification>? ExtraNotifications = null);

    internal sealed class KernelEmissionContext(
        DurableTerminalMessages? terminalMessages,
        bool recordHistory = false,
        Func<string, ValueTask>? observeWrite = null,
        Action<Exception>? reportFlushFailure = null)
    {
        internal DurableTerminalMessages? TerminalMessages { get; } = terminalMessages;

        internal bool RecordHistory { get; } = recordHistory;

        internal Func<string, ValueTask>? ObserveWrite { get; } = observeWrite;

        internal List<IOutboxFlushHandle> FlushHandles { get; } = [];

        internal static KernelEmissionContext Create(
            WorkflowTransactions transactions,
            Func<string, ValueTask>? observeWrite = null) =>
            new(
                transactions.TerminalMessages,
                transactions.RecordHistoryEnabled,
                observeWrite,
                ex => transactions.ReportOutboxFlushFailure(ExecutionTransaction.Outcome, Guid.Empty, ex));

        internal async Task FlushAllAsync()
        {
            for (int i = 0; i < this.FlushHandles.Count; i++)
            {
                try
                {
                    await this.FlushHandles[i].FlushAsync();
                }
                catch (Exception ex)
                {
                    reportFlushFailure?.Invoke(ex);
                }
            }
        }
    }

    internal static Guid? TryExtractChildCallId(string scope) =>
        scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
        scope.Length == DurableCoordinator.ChildScopePrefix.Length + 32 &&
        Guid.TryParseExact(scope.AsSpan(DurableCoordinator.ChildScopePrefix.Length), "N", out Guid callId)
            ? callId
            : null;

    internal static async Task StageKernelTerminalEmissionIfNeededInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        WorkflowRunIdentity runIdentity,
        string? runOriginJson,
        int committedRevision,
        JsonElement finalState,
        ImmutableDictionary<string, int> finalLoops,
        string terminalEndNode,
        WorkflowApprovalDocument? terminalApproval,
        string? terminalApprovalGrant,
        OutcomeNotification? terminalDispatch,
        Guid? terminalChildCall,
        WorkflowActivationCatalog activations,
        DateTimeOffset nowUtc,
        KernelEmissionContext? emissionContext,
        CancellationToken cancellationToken)
    {
        _ = conn;
        if (emissionContext?.TerminalMessages is not { } terminalMessages)
        {
            return;
        }

        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, runIdentity, runOriginJson, nowUtc);
        if (execution is null ||
            !execution.Table.Nodes.TryGetValue(terminalEndNode, out var endDef) ||
            endDef.Emit is not { } emission)
        {
            return;
        }

        var pinnedRun = runIdentity with { ActivationId = execution.Activation.Manifest.Identity };
        Guid runId = WorkflowRunDocument.Key(pinnedRun);
        var runSnapshot = new WorkflowRunDocument(
            runId,
            pinnedRun,
            execution.Inputs,
            string.Empty,
            string.Empty,
            finalState,
            committedRevision,
            FirstInvocation: null,
            CurrentInvocation: null,
            NextNode: null,
            CursorId: null,
            finalLoops)
        {
            IngressActor = execution.IngressActor,
            WorkClass = execution.WorkClass,
            ParentCallId = terminalChildCall ?? TryExtractChildCallId(pinnedRun.Scope),
        };
        var arrival = new WorkflowTerminalArrival(
            runSnapshot,
            terminalEndNode,
            terminalApproval,
            terminalApprovalGrant,
            terminalDispatch,
            terminalChildCall ?? runSnapshot.ParentCallId);
        var handle = await terminalMessages.StageKernelAsync(
            tx,
            serviceSchema,
            emissionContext.RecordHistory,
            execution.Activation,
            execution.Bindings,
            emission,
            arrival,
            emissionContext.ObserveWrite,
            cancellationToken);
        emissionContext.FlushHandles.Add(handle);
    }

    internal static string KernelSignalDedupId(long generation, string signalName, string deliveryId) =>
        string.Create(CultureInfo.InvariantCulture, $"{generation}:{signalName.Length}:{signalName}:{deliveryId}");

    internal static async Task<bool> TryInsertWaitingKernelStartAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string poolName,
        string tenant,
        WorkflowKernel.Run run,
        string? operationKey,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken)
    {
        if (transition.NextNode is null || transition.PreparedInvocationId is not { } cursorId)
        {
            return false;
        }

        Guid runId = transition.DeterministicRunId ?? Guid.CreateVersion7();
        string effectScope = cursorId.ToString("N");

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);

        await using (var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, $3)
            ON CONFLICT (tenant, scope) DO NOTHING
            RETURNING generation
            """,
            conn,
            tx))
        {
            genCmd.Parameters.AddWithValue(tenant);
            genCmd.Parameters.AddWithValue(run.Scope);
            genCmd.Parameters.AddWithValue(run.Generation);
            if (await genCmd.ExecuteScalarAsync(cancellationToken) is null)
            {
                await tx.RollbackAsync(cancellationToken);
                return false;
            }
        }

        DateTimeOffset nowUtc;
        await using (var insertRunCmd = new NpgsqlCommand(
            """
            WITH timing AS (
                SELECT clock_timestamp() AS now
            ),
            ins AS (
                INSERT INTO bifrost_server.workflow_run
                    (run_id, tenant, workflow_name, workflow_version, scope, deployment_id, graph_digest,
                     generation, revision, status, current_node, operation_key, current_effect_scope,
                     staged_dispatch, service_schema, run_origin, started_at, updated_at)
                SELECT $1, $2, $3, $4, $5, $6, $7,
                       $8, 1, 'Waiting', $9, $10, $11,
                       NULLIF($12, '')::jsonb, $13, NULLIF($14, '')::jsonb, t.now, t.now
                FROM timing AS t
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                RETURNING run_id, started_at
            ),
            cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ins.run_id, 1, $8, $9, $11, $15::jsonb,
                       CASE WHEN $16 = '{}' THEN '{}'::jsonb ELSE $16::jsonb END,
                       NULLIF($12, '')::jsonb, ins.started_at
                FROM ins
            )
            SELECT started_at FROM ins
            """,
            conn,
            tx))
        {
            insertRunCmd.Parameters.AddWithValue(runId);
            insertRunCmd.Parameters.AddWithValue(tenant);
            insertRunCmd.Parameters.AddWithValue(run.WorkflowName);
            insertRunCmd.Parameters.AddWithValue(run.WorkflowVersion);
            insertRunCmd.Parameters.AddWithValue(run.Scope);
            insertRunCmd.Parameters.AddWithValue(run.DeploymentId);
            insertRunCmd.Parameters.AddWithValue(run.GraphDigest);
            insertRunCmd.Parameters.AddWithValue(run.Generation);
            insertRunCmd.Parameters.AddWithValue(transition.NextNode);
            insertRunCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)operationKey ?? DBNull.Value });
            insertRunCmd.Parameters.AddWithValue(effectScope);
            insertRunCmd.Parameters.AddWithValue(transition.StagedJson);
            insertRunCmd.Parameters.AddWithValue(serviceSchema);
            insertRunCmd.Parameters.AddWithValue(transition.RunOriginJson ?? string.Empty);
            insertRunCmd.Parameters.AddWithValue(transition.StateJson);
            insertRunCmd.Parameters.AddWithValue(transition.LoopsJson);
            object? startedObj = await insertRunCmd.ExecuteScalarAsync(cancellationToken);
            if (startedObj is null)
            {
                await tx.RollbackAsync(cancellationToken);
                return false;
            }

            nowUtc = startedObj switch
            {
                DateTimeOffset dto => dto,
                DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                _ => DateTimeOffset.UtcNow,
            };
        }

        if (transition.WaitKind == KernelWaitKind.Signal)
        {
            await using var sigCurCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_signal_cursor
                    (cursor_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                     node_key, signal_name, payload_schema, opened_at, timeout_at, wake_token, status)
                VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, $9, $10, $11, $12, $13, 'Pending')
                """,
                conn,
                tx);
            sigCurCmd.Parameters.AddWithValue(cursorId);
            sigCurCmd.Parameters.AddWithValue(serviceSchema);
            sigCurCmd.Parameters.AddWithValue(tenant);
            sigCurCmd.Parameters.AddWithValue(run.WorkflowName);
            sigCurCmd.Parameters.AddWithValue(run.WorkflowVersion);
            sigCurCmd.Parameters.AddWithValue(run.Scope);
            sigCurCmd.Parameters.AddWithValue(run.Generation);
            sigCurCmd.Parameters.AddWithValue(transition.NextNode);
            sigCurCmd.Parameters.AddWithValue(transition.SignalName ?? string.Empty);
            sigCurCmd.Parameters.AddWithValue(transition.SignalPayloadSchema ?? string.Empty);
            sigCurCmd.Parameters.AddWithValue(nowUtc);
            sigCurCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = transition.WakeAtUtc is { } d ? d : DBNull.Value });
            sigCurCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = transition.WakeToken is { } w ? w : DBNull.Value });
            await sigCurCmd.ExecuteNonQueryAsync(cancellationToken);
        }
        else if (transition.WaitKind == KernelWaitKind.Approval)
        {
            await using var appCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_approval
                    (approval_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                     node_key, required_grant, prompt, status, wake_token, opened_at, timeout_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, $9, NULL, 'Pending', $10, $11, $12)
                """,
                conn,
                tx);
            appCmd.Parameters.AddWithValue(cursorId);
            appCmd.Parameters.AddWithValue(serviceSchema);
            appCmd.Parameters.AddWithValue(tenant);
            appCmd.Parameters.AddWithValue(run.WorkflowName);
            appCmd.Parameters.AddWithValue(run.WorkflowVersion);
            appCmd.Parameters.AddWithValue(run.Scope);
            appCmd.Parameters.AddWithValue(run.Generation);
            appCmd.Parameters.AddWithValue(transition.NextNode);
            appCmd.Parameters.AddWithValue(transition.ApprovalRequiredGrant ?? string.Empty);
            appCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = transition.WakeToken is { } w ? w : DBNull.Value });
            appCmd.Parameters.AddWithValue(nowUtc);
            appCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = transition.WakeAtUtc is { } d ? d : DBNull.Value });
            await appCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        if (transition.WakeAtUtc is { } wakeAt)
        {
            await using var qCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = EXCLUDED.queue_kind
                """,
                conn,
                tx);
            qCmd.Parameters.AddWithValue(poolName);
            qCmd.Parameters.AddWithValue(tenant);
            qCmd.Parameters.AddWithValue(run.WorkflowName);
            qCmd.Parameters.AddWithValue(run.WorkflowVersion);
            qCmd.Parameters.AddWithValue(run.Scope);
            qCmd.Parameters.AddWithValue(cursorId);
            qCmd.Parameters.AddWithValue(nowUtc);
            qCmd.Parameters.AddWithValue(wakeAt);
            qCmd.Parameters.AddWithValue((short)transition.WaitKind);
            await qCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
        return true;
    }

    internal static async Task<KernelAppliedTransitionOutcome> ApplyResolvedKernelTransitionInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition initialTransition,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null,
        int settledAttempt = 0,
        bool allowFromSucceededRollback = false)
    {
        var current = initialTransition;
        var consumedSignalCursors = new List<Guid>();

        while (current.WaitKind == KernelWaitKind.Signal && current.NextNode is not null)
        {
            Guid sigCursorId = current.PreparedInvocationId ?? Guid.CreateVersion7();
            await using var sigCmd = new NpgsqlCommand(
                "SELECT o_outcome, o_dedup_id, o_delivery_id, o_payload_text, o_actor, o_recorded_at " +
                "FROM bifrost_server.park_or_consume_signal_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, true)",
                conn,
                tx);
            sigCmd.Parameters.AddWithValue(serviceSchema);
            sigCmd.Parameters.AddWithValue(tenant);
            sigCmd.Parameters.AddWithValue(run.WorkflowName);
            sigCmd.Parameters.AddWithValue(run.WorkflowVersion);
            sigCmd.Parameters.AddWithValue(run.Scope);
            sigCmd.Parameters.AddWithValue(run.Generation);
            sigCmd.Parameters.AddWithValue(expectedRevision);
            sigCmd.Parameters.AddWithValue(sourceWorkId);
            sigCmd.Parameters.AddWithValue(sourceLeaseId);
            sigCmd.Parameters.AddWithValue(sigCursorId);
            sigCmd.Parameters.AddWithValue(current.NextNode);
            sigCmd.Parameters.AddWithValue(current.SignalName ?? string.Empty);
            sigCmd.Parameters.AddWithValue(current.SignalPayloadSchema ?? string.Empty);
            sigCmd.Parameters.AddWithValue(current.StateJson);
            sigCmd.Parameters.AddWithValue(current.LoopsJson);
            sigCmd.Parameters.AddWithValue(current.StagedJson);
            sigCmd.Parameters.AddWithValue(defaultPool);
            sigCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = current.WakeAtUtc is { } d ? d : DBNull.Value });
            sigCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = current.WakeToken is { } w ? w : DBNull.Value });

            short outcomeCode;
            string? payloadText;
            DateTimeOffset recordedAt;
            await using (var reader = await sigCmd.ExecuteReaderAsync(cancellationToken))
            {
                if (!await reader.ReadAsync(cancellationToken))
                {
                    return new KernelAppliedTransitionOutcome(false, null, null, null, false);
                }

                outcomeCode = reader.GetInt16(0);
                payloadText = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
                recordedAt = await reader.IsDBNullAsync(5, cancellationToken)
                    ? nowUtc
                    : await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken);
            }

            if (outcomeCode == 0)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            if (outcomeCode == 2)
            {
                return new KernelAppliedTransitionOutcome(true, null, defaultPool, current.WakeAtUtc, false);
            }

            consumedSignalCursors.Add(sigCursorId);
            if (emissionContext?.RecordHistory == true)
            {
                Guid runId = WorkflowRunDocument.Key(current.RunIdentity);
                await AppendKernelHistoryInTxAsync(
                    conn,
                    tx,
                    serviceSchema,
                    runId,
                    tenant,
                    run.Scope,
                    run.Generation,
                    "SignalConsumed",
                    current.NextNode,
                    recordedAt,
                    sigCursorId,
                    attempt: null,
                    detail: current.SignalName,
                    cancellationToken);
            }

            using var payloadDoc = JsonDocument.Parse(payloadText ?? "null");
            var nextAfterBuffered = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
                activations,
                routes,
                current.RunIdentity,
                expectedRevision,
                current.NextNode,
                current.StateElement,
                current.LoopIterations,
                runOriginJson,
                payloadDoc.RootElement.Clone(),
                recordedAt);
            if (nextAfterBuffered is null)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            current = nextAfterBuffered;
        }

        if (current.WaitKind == KernelWaitKind.Approval && current.NextNode is not null)
        {
            Guid approvalId = current.PreparedInvocationId ?? Guid.CreateVersion7();
            await using var appCmd = new NpgsqlCommand(
                "SELECT bifrost_server.open_approval_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NULL, $13, $14, $15, $16, $17, $18, true)",
                conn,
                tx);
            appCmd.Parameters.AddWithValue(serviceSchema);
            appCmd.Parameters.AddWithValue(tenant);
            appCmd.Parameters.AddWithValue(run.WorkflowName);
            appCmd.Parameters.AddWithValue(run.WorkflowVersion);
            appCmd.Parameters.AddWithValue(run.Scope);
            appCmd.Parameters.AddWithValue(run.Generation);
            appCmd.Parameters.AddWithValue(expectedRevision);
            appCmd.Parameters.AddWithValue(sourceWorkId);
            appCmd.Parameters.AddWithValue(sourceLeaseId);
            appCmd.Parameters.AddWithValue(approvalId);
            appCmd.Parameters.AddWithValue(current.NextNode);
            appCmd.Parameters.AddWithValue(current.ApprovalRequiredGrant ?? string.Empty);
            appCmd.Parameters.AddWithValue(current.StateJson);
            appCmd.Parameters.AddWithValue(current.LoopsJson);
            appCmd.Parameters.AddWithValue(current.StagedJson);
            appCmd.Parameters.AddWithValue(defaultPool);
            appCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = current.WakeAtUtc is { } d ? d : DBNull.Value });
            appCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = current.WakeToken is { } w ? w : DBNull.Value });
            bool opened = await appCmd.ExecuteScalarAsync(cancellationToken) is true;
            if (opened && emissionContext?.RecordHistory == true)
            {
                Guid runId = WorkflowRunDocument.Key(current.RunIdentity);
                await AppendKernelHistoryInTxAsync(
                    conn,
                    tx,
                    serviceSchema,
                    runId,
                    tenant,
                    run.Scope,
                    run.Generation,
                    "ApprovalOpened",
                    current.NextNode,
                    nowUtc,
                    approvalId,
                    attempt: null,
                    detail: null,
                    cancellationToken);
            }

            return new KernelAppliedTransitionOutcome(opened, null, defaultPool, opened ? current.WakeAtUtc : null, false);
        }

        if (current.WaitKind == KernelWaitKind.Subworkflow && current.NextNode is not null)
        {
            return await EnterKernelSubworkflowInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                run,
                expectedRevision,
                sourceWorkId,
                sourceLeaseId,
                runOriginJson,
                current,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
        }

        if (current.WaitKind == KernelWaitKind.Fork && current.NextNode is not null)
        {
            return await EnterKernelForkInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                run,
                expectedRevision,
                sourceWorkId,
                sourceLeaseId,
                runOriginJson,
                current,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
        }

        string targetPool = current.TargetPool ?? defaultPool;
        string? nextNode = current.NextNode;
        string? nextEffectScope = nextNode is not null
            ? (current.PreparedInvocationId ?? Guid.CreateVersion7()).ToString("N")
            : null;
        string? nextStagedJson = !string.IsNullOrEmpty(current.StagedJson) && (nextNode is not null || current.StagedJson.Contains("\"rb\"", StringComparison.Ordinal))
            ? current.StagedJson
            : null;
        Guid queueInvocationId = current.PreparedInvocationId ?? Guid.CreateVersion7();

        if (sourceWorkId != Guid.Empty)
        {
            await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v1($1, $2, $3, false)", conn, tx);
            releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [tenant] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [sourceWorkId] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [sourceLeaseId] });
            int released = Convert.ToInt32(await releaseCmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
            if (released <= 0)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }
        }

        Guid? retainedWorkId = nextNode is null && sourceWorkId != Guid.Empty ? sourceWorkId : null;
        int retainedAttempt = nextNode is null && sourceWorkId != Guid.Empty ? Math.Max(0, settledAttempt) : 0;

        await using (var updateCmd = new NpgsqlCommand(
            """
            WITH timing AS (
                SELECT clock_timestamp() AS now
            ),
            updated AS (
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = $6 + 1,
                    status = $7,
                    current_node = $8,
                    current_effect_scope = $9,
                    staged_dispatch = $10::jsonb,
                    active_work_id = $13,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    attempt = $14,
                    updated_at = t.now
                FROM timing AS t
                WHERE wr.tenant = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND wr.scope = $4
                  AND wr.generation = $5
                  AND wr.revision = $6
                  AND (wr.status IN ('Running', 'Waiting') OR ($15 AND wr.status = 'Succeeded'))
                  AND EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.generation AS g
                      WHERE g.tenant = wr.tenant
                        AND g.scope = wr.scope
                        AND g.generation = $5)
                RETURNING wr.run_id, t.now AS committed_at
            ),
            cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT u.run_id, $6 + 1, $5, $8, $9, $11::jsonb,
                       CASE WHEN $12 = '{}' THEN '{}'::jsonb ELSE $12::jsonb END,
                       $10::jsonb, u.committed_at
                FROM updated AS u
            )
            SELECT count(*)::int FROM updated
            """,
            conn,
            tx))
        {
            updateCmd.Parameters.AddWithValue(tenant);
            updateCmd.Parameters.AddWithValue(run.WorkflowName);
            updateCmd.Parameters.AddWithValue(run.WorkflowVersion);
            updateCmd.Parameters.AddWithValue(run.Scope);
            updateCmd.Parameters.AddWithValue(run.Generation);
            updateCmd.Parameters.AddWithValue(expectedRevision);
            updateCmd.Parameters.AddWithValue(current.Status);
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nextNode ?? DBNull.Value });
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nextEffectScope ?? DBNull.Value });
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)nextStagedJson ?? DBNull.Value });
            updateCmd.Parameters.AddWithValue(current.StateJson);
            updateCmd.Parameters.AddWithValue(current.LoopsJson);
            updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = retainedWorkId is { } rw ? rw : DBNull.Value });
            updateCmd.Parameters.AddWithValue(retainedAttempt);
            updateCmd.Parameters.AddWithValue(allowFromSucceededRollback);
            int updatedCount = Convert.ToInt32(await updateCmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
            if (updatedCount == 0)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }
        }

        bool queuedDispatch = false;
        DateTimeOffset? scheduledWake = null;
        if (current.HasDispatch && nextNode is not null)
        {
            queuedDispatch = true;
            short queueKind = expectedRevision == 0 ? (short)0 : (short)3;
            await using var qCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), NULL, $7)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = NULL,
                    queue_kind = EXCLUDED.queue_kind
                """,
                conn,
                tx);
            qCmd.Parameters.AddWithValue(targetPool);
            qCmd.Parameters.AddWithValue(tenant);
            qCmd.Parameters.AddWithValue(run.WorkflowName);
            qCmd.Parameters.AddWithValue(run.WorkflowVersion);
            qCmd.Parameters.AddWithValue(run.Scope);
            qCmd.Parameters.AddWithValue(queueInvocationId);
            qCmd.Parameters.AddWithValue(queueKind);
            await qCmd.ExecuteNonQueryAsync(cancellationToken);
        }
        else if (current.WaitKind == KernelWaitKind.Sleep && current.WakeAtUtc is { } sleepDue)
        {
            scheduledWake = sleepDue;
            await using var qCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), $7, 2)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 2
                """,
                conn,
                tx);
            qCmd.Parameters.AddWithValue(targetPool);
            qCmd.Parameters.AddWithValue(tenant);
            qCmd.Parameters.AddWithValue(run.WorkflowName);
            qCmd.Parameters.AddWithValue(run.WorkflowVersion);
            qCmd.Parameters.AddWithValue(run.Scope);
            qCmd.Parameters.AddWithValue(queueInvocationId);
            qCmd.Parameters.AddWithValue(sleepDue);
            await qCmd.ExecuteNonQueryAsync(cancellationToken);
        }
        else
        {
            await using var delQueue = new NpgsqlCommand(
                "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4",
                conn,
                tx);
            delQueue.Parameters.AddWithValue(tenant);
            delQueue.Parameters.AddWithValue(run.WorkflowName);
            delQueue.Parameters.AddWithValue(run.WorkflowVersion);
            delQueue.Parameters.AddWithValue(run.Scope);
            await delQueue.ExecuteNonQueryAsync(cancellationToken);
        }

        if (consumedSignalCursors.Count > 0 && current.NextIntent is { } succIntent)
        {
            await using var backFillCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_signal_cursor
                SET successor_invocation = $1
                WHERE cursor_id = ANY($2::uuid[])
                """,
                conn,
                tx);
            backFillCmd.Parameters.AddWithValue(succIntent.InvocationId);
            backFillCmd.Parameters.Add(new NpgsqlParameter<Guid[]>
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                TypedValue = [.. consumedSignalCursors],
            });
            await backFillCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        if (current.TerminalApproval is not null && emissionContext?.ObserveWrite is { } approvalObserve)
        {
            await approvalObserve("approval-decision");
        }

        if (nextNode is null && current.TerminalEndNode is { } terminalEndNode)
        {
            await StageKernelTerminalEmissionIfNeededInTxAsync(
                conn,
                tx,
                serviceSchema,
                current.RunIdentity,
                runOriginJson,
                expectedRevision + 1,
                current.StateElement,
                current.LoopIterations,
                terminalEndNode,
                current.TerminalApproval,
                current.TerminalApprovalGrant,
                current.TerminalDispatch,
                current.TerminalChildCall,
                activations,
                nowUtc,
                emissionContext,
                cancellationToken);
        }

        List<KernelPoolNotification>? cascadedNotifications = null;
        if (nextNode is null && IsCascadingChildOrForkArmScope(run.Scope))
        {
            cascadedNotifications = await CascadeTerminalChildOrForkArmInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                run,
                current.Status,
                current.StateJson,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
        }

        return new KernelAppliedTransitionOutcome(true, current.NextIntent, targetPool, scheduledWake, queuedDispatch, cascadedNotifications);
    }

    internal static async Task<(DurableSignalDeliveryResult Result, CallerTransactionCommit Commit)?> TryDeliverKernelSignalInCallerTransactionAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        var conn = transaction.Connection!;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        var probe = await TryReadKernelRunAsync(
            dataSource,
            conn,
            transaction,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
        if (probe is null)
        {
            return null;
        }

        const string signalSavepoint = "bifrost_caller_kernel_signal";
        await transaction.SaveAsync(signalSavepoint, cancellationToken);
        try
        {
            string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
            var emissionCtx = KernelEmissionContext.Create(transactions);
            var (result, applied, shouldRollback) = await DeliverKernelSignalOnTransactionCoreAsync(
                transactions,
                activations,
                routes,
                dataSource,
                conn,
                transaction,
                serviceSchema,
                run,
                signal,
                payload,
                actor,
                emissionCtx,
                cancellationToken);
            if (shouldRollback)
            {
                await transaction.RollbackAsync(signalSavepoint, CancellationToken.None);
            }

            await transaction.ReleaseAsync(signalSavepoint, CancellationToken.None);
            var commit = applied is { Applied: true } appliedOutcome
                ? new CallerTransactionCommit(async () =>
                {
                    await emissionCtx.FlushAllAsync();
                    NotifyKernelAfterTransitionCommit(transactions, appliedOutcome);
                })
                : CallerTransactionCommit.None;
            return (result, commit);
        }
        catch (Exception primary) when (transaction.Connection is not null)
        {
            try
            {
                await transaction.RollbackAsync(signalSavepoint, CancellationToken.None);
                await transaction.ReleaseAsync(signalSavepoint, CancellationToken.None);
            }
            catch (Exception cleanup) when (cleanup is NpgsqlException or InvalidOperationException)
            {
                throw new AggregateException(primary, cleanup);
            }

            throw;
        }
    }

    /// <summary>Reads the unexpired signal wait of a kernel-owned run under its generation lock.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run. Otherwise the open cursor, if any.</returns>
    internal static async Task<KernelCallbackCursor?> TryFindKernelCallbackCursorAsync(
        WorkflowTransactions transactions,
        WorkflowRunIdentity run,
        string signalName,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        long? activeGen;
        await using (var genCmd = new NpgsqlCommand(
            "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2 FOR UPDATE",
            conn,
            tx))
        {
            genCmd.Parameters.AddWithValue(run.Tenant);
            genCmd.Parameters.AddWithValue(run.Scope);
            activeGen = await genCmd.ExecuteScalarAsync(cancellationToken) as long?;
        }

        var kernelRow = await TryReadKernelRunAsync(
            dataSource, conn, tx, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        if (kernelRow is null)
        {
            await tx.RollbackAsync(cancellationToken);
            return null;
        }

        Guid? cursor = null;
        if (activeGen == run.Generation &&
            kernelRow.Generation == run.Generation &&
            kernelRow.Status == "Waiting" &&
            kernelRow.CurrentNode is { } node &&
            string.Equals(kernelRow.ServiceSchema, serviceSchema, StringComparison.Ordinal) &&
            string.Equals(kernelRow.GraphDigest, run.GraphDigest, StringComparison.Ordinal) &&
            (run.ActivationId is null || string.Equals(run.ActivationId, kernelRow.ActivationId, StringComparison.Ordinal)))
        {
            await using var find = new NpgsqlCommand(
                """
                SELECT sc.cursor_id
                FROM bifrost_server.workflow_signal_cursor AS sc
                WHERE sc.tenant = $1
                  AND sc.workflow_name = $2
                  AND sc.workflow_version = $3
                  AND sc.scope = $4
                  AND sc.generation = $5
                  AND sc.revision = $6
                  AND sc.node_key = $7
                  AND sc.signal_name = $8
                  AND sc.status = 'Pending'
                  AND (sc.timeout_at IS NULL OR clock_timestamp() < sc.timeout_at)
                ORDER BY sc.opened_at DESC
                LIMIT 1
                """,
                conn,
                tx);
            find.Parameters.AddWithValue(run.Tenant);
            find.Parameters.AddWithValue(run.Workflow.Name);
            find.Parameters.AddWithValue(run.Workflow.Version);
            find.Parameters.AddWithValue(run.Scope);
            find.Parameters.AddWithValue(run.Generation);
            find.Parameters.AddWithValue(kernelRow.Revision);
            find.Parameters.AddWithValue(node);
            find.Parameters.AddWithValue(signalName);
            cursor = await find.ExecuteScalarAsync(cancellationToken) as Guid?;
        }

        await tx.CommitAsync(cancellationToken);
        return new KernelCallbackCursor(cursor);
    }

    internal sealed record KernelCallbackCursor(Guid? Cursor);

    internal static async Task<DurableSignalDeliveryResult?> TryDeliverKernelSignalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        CancellationToken cancellationToken,
        Guid? callbackCursor = null)
    {
        var dataSource = transactions.DataSource;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var kernelRow = await TryReadKernelRunAsync(
            dataSource,
            conn,
            tx,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
        if (kernelRow is null)
        {
            await tx.RollbackAsync(cancellationToken);
            return null;
        }

        var emissionCtx = KernelEmissionContext.Create(transactions);
        var (result, applied, shouldRollback) = await DeliverKernelSignalOnTransactionCoreAsync(
            transactions,
            activations,
            routes,
            dataSource,
            conn,
            tx,
            serviceSchema,
            run,
            signal,
            payload,
            actor,
            emissionCtx,
            cancellationToken,
            callbackCursor);
        if (shouldRollback)
        {
            await tx.RollbackAsync(cancellationToken);
            return result;
        }

        await tx.CommitAsync(cancellationToken);
        await emissionCtx.FlushAllAsync();
        if (applied is { Applied: true } appliedOutcome)
        {
            NotifyKernelAfterTransitionCommit(transactions, appliedOutcome);
        }

        return result;
    }

    // A callback names one wait. It never buffers and never reaches a replaced or expired cursor.
    private static async Task<(DurableSignalDeliveryResult Result, KernelAppliedTransitionOutcome? Applied, bool ShouldRollback)> DeliverKernelSignalOnTransactionCoreAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        KernelEmissionContext emissionCtx,
        CancellationToken cancellationToken,
        Guid? callbackCursor = null)
    {
        string dedupId = KernelSignalDedupId(run.Generation, signal.Name, signal.DeliveryKey);
        string payloadSha = CanonicalJsonDigest.ComputeHex(payload);
        string rawPayloadJson = payload.GetRawText();

        short statusCode;
        Guid? cursorId;
        int currentRev;
        string? currentNode;
        string? stateText;
        string? loopsText;
        string? originText;
        string? depId;
        string? graphDigest;
        DateTimeOffset nowUtc;

        await using (var delivCmd = new NpgsqlCommand(
            "SELECT o_status, o_cursor_id, o_revision, o_current_node, o_state_text, o_loops_text, o_origin_text, o_deployment_id, o_graph_digest, o_now " +
            "FROM bifrost_server.deliver_signal_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, true)",
            conn,
            tx))
        {
            delivCmd.Parameters.AddWithValue(serviceSchema);
            delivCmd.Parameters.AddWithValue(run.Tenant);
            delivCmd.Parameters.AddWithValue(run.Workflow.Name);
            delivCmd.Parameters.AddWithValue(run.Workflow.Version);
            delivCmd.Parameters.AddWithValue(run.Scope);
            delivCmd.Parameters.AddWithValue(run.Generation);
            delivCmd.Parameters.AddWithValue(dedupId);
            delivCmd.Parameters.AddWithValue(signal.Name);
            delivCmd.Parameters.AddWithValue(signal.PayloadSchema);
            delivCmd.Parameters.AddWithValue(payloadSha);

            await using var reader = await delivCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), null, true);
            }

            statusCode = reader.GetInt16(0);
            cursorId = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetGuid(1);
            currentRev = reader.GetInt32(2);
            currentNode = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            stateText = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
            loopsText = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
            originText = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
            depId = await reader.IsDBNullAsync(7, cancellationToken) ? null : reader.GetString(7);
            graphDigest = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8);
            nowUtc = await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken);
        }

        if (statusCode == -1)
        {
            throw new InvalidOperationException(SignalPayloadConflictMessage);
        }

        if (statusCode == 3)
        {
            WorkflowSignalCursorDocument? dupReceipt = cursorId is { } cid
                ? await TryLoadKernelSignalCursorDocumentAsync(conn, tx, cid, cancellationToken)
                : null;
            if (callbackCursor is not null &&
                (cursorId != callbackCursor || dupReceipt is null || !StringComparer.Ordinal.Equals(dupReceipt.Actor, actor)))
            {
                return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), null, true);
            }

            DispatchIntent? dupIntent = dupReceipt?.SuccessorInvocation is { } succInv
                ? await TryReconstructKernelIntentByInvocationOnConnectionAsync(
                    dataSource,
                    conn,
                    tx,
                    activations,
                    serviceSchema,
                    run.Tenant,
                    succInv,
                    cancellationToken)
                : null;
            return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Duplicate, dupReceipt, dupIntent), null, false);
        }

        if (statusCode == 4 || depId is null || graphDigest is null || currentNode is null || stateText is null)
        {
            return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), null, false);
        }

        if ((run.ActivationId is not null && !string.Equals(run.ActivationId, depId, StringComparison.Ordinal)) ||
            !string.Equals(run.GraphDigest, graphDigest, StringComparison.Ordinal))
        {
            return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), null, false);
        }

        var pinnedRun = run with { ActivationId = depId };
        using var stateDoc = JsonDocument.Parse(stateText);
        JsonElement currentState = stateDoc.RootElement.Clone();
        DurableCoordinator.ValidateKernelSignalDelivery(
            activations,
            pinnedRun,
            originText,
            currentState,
            signal.Name,
            signal.PayloadSchema,
            payload,
            nowUtc);

        if (callbackCursor is not null && (statusCode == 2 || cursorId != callbackCursor))
        {
            return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), null, true);
        }

        if (statusCode == 2 || cursorId is not { } activeCursorId)
        {
            await using var bufCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_signal
                    (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                     consumed, awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256,
                     actor, delivery_id)
                VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, false, $8, $9, $10, $11, $12, $13, $14)
                """,
                conn,
                tx);
            bufCmd.Parameters.AddWithValue(run.Tenant);
            bufCmd.Parameters.AddWithValue(run.Workflow.Name);
            bufCmd.Parameters.AddWithValue(run.Workflow.Version);
            bufCmd.Parameters.AddWithValue(run.Scope);
            bufCmd.Parameters.AddWithValue(dedupId);
            bufCmd.Parameters.AddWithValue(signal.Name);
            bufCmd.Parameters.AddWithValue(rawPayloadJson);
            bufCmd.Parameters.AddWithValue(run.Generation);
            bufCmd.Parameters.AddWithValue(nowUtc);
            bufCmd.Parameters.AddWithValue(serviceSchema);
            bufCmd.Parameters.AddWithValue(signal.PayloadSchema);
            bufCmd.Parameters.AddWithValue(payloadSha);
            bufCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)actor ?? DBNull.Value });
            bufCmd.Parameters.AddWithValue(signal.DeliveryKey);
            await bufCmd.ExecuteNonQueryAsync(cancellationToken);
            if (transactions.RecordHistoryEnabled)
            {
                Guid runId = WorkflowRunDocument.Key(pinnedRun);
                await AppendKernelHistoryInTxAsync(
                    conn,
                    tx,
                    serviceSchema,
                    runId,
                    run.Tenant,
                    run.Scope,
                    run.Generation,
                    "SignalBuffered",
                    currentNode,
                    nowUtc,
                    WorkflowBufferedSignalDocument.Key(run, signal.Name, signal.DeliveryKey),
                    attempt: null,
                    detail: signal.Name,
                    cancellationToken);
            }

            return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Buffered), null, false);
        }

        var currentLoops = string.IsNullOrWhiteSpace(loopsText) || loopsText == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(loopsText, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

        var transition = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
            activations,
            routes,
            pinnedRun,
            currentRev,
            currentNode,
            currentState,
            currentLoops,
            originText,
            payload,
            nowUtc);
        if (transition is null)
        {
            return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), null, true);
        }

        await using (var insConsumedCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_signal
                (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                 consumed, awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256,
                 actor, consumed_revision, cursor_id, consumed_at, delivery_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, true, $8, $9, $10, $11, $12, $13, $14, $15, $9, $16)
            """,
            conn,
            tx))
        {
            insConsumedCmd.Parameters.AddWithValue(run.Tenant);
            insConsumedCmd.Parameters.AddWithValue(run.Workflow.Name);
            insConsumedCmd.Parameters.AddWithValue(run.Workflow.Version);
            insConsumedCmd.Parameters.AddWithValue(run.Scope);
            insConsumedCmd.Parameters.AddWithValue(dedupId);
            insConsumedCmd.Parameters.AddWithValue(signal.Name);
            insConsumedCmd.Parameters.AddWithValue(rawPayloadJson);
            insConsumedCmd.Parameters.AddWithValue(run.Generation);
            insConsumedCmd.Parameters.AddWithValue(nowUtc);
            insConsumedCmd.Parameters.AddWithValue(serviceSchema);
            insConsumedCmd.Parameters.AddWithValue(signal.PayloadSchema);
            insConsumedCmd.Parameters.AddWithValue(payloadSha);
            insConsumedCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)actor ?? DBNull.Value });
            insConsumedCmd.Parameters.AddWithValue(currentRev + 1);
            insConsumedCmd.Parameters.AddWithValue(activeCursorId);
            insConsumedCmd.Parameters.AddWithValue(signal.DeliveryKey);
            await insConsumedCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        if (transactions.RecordHistoryEnabled)
        {
            Guid runId = WorkflowRunDocument.Key(pinnedRun);
            await AppendKernelHistoryInTxAsync(
                conn,
                tx,
                serviceSchema,
                runId,
                run.Tenant,
                run.Scope,
                run.Generation,
                "SignalConsumed",
                currentNode,
                nowUtc,
                activeCursorId,
                attempt: null,
                detail: signal.Name,
                cancellationToken);
        }

        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            depId,
            graphDigest,
            run.Generation);
        var applied = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            run.Tenant,
            kernelRun,
            currentRev,
            Guid.Empty,
            Guid.Empty,
            originText,
            transition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionCtx);
        if (!applied.Applied)
        {
            return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), null, true);
        }

        await using (var updCurCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_signal_cursor
            SET status = 'Signaled',
                delivery_id = $2,
                actor = $3,
                resolved_at = $4,
                successor_invocation = $5
            WHERE cursor_id = $1
            """,
            conn,
            tx))
        {
            updCurCmd.Parameters.AddWithValue(activeCursorId);
            updCurCmd.Parameters.AddWithValue(signal.DeliveryKey);
            updCurCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)actor ?? DBNull.Value });
            updCurCmd.Parameters.AddWithValue(nowUtc);
            updCurCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = applied.FirstIntent?.InvocationId is { } inv ? inv : DBNull.Value });
            await updCurCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        var committedReceipt = await TryLoadKernelSignalCursorDocumentAsync(conn, tx, activeCursorId, cancellationToken);
        return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Consumed, committedReceipt, applied.FirstIntent), applied, false);
    }

    internal static async Task<DurableSignalTimeoutResult?> TryExpireKernelSignalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        Guid cursorId,
        Guid? expectedWakeToken,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        long? activeGen;
        await using (var genCmd = new NpgsqlCommand(
            "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2 FOR UPDATE",
            conn,
            tx))
        {
            genCmd.Parameters.AddWithValue(run.Tenant);
            genCmd.Parameters.AddWithValue(run.Scope);
            activeGen = await genCmd.ExecuteScalarAsync(cancellationToken) as long?;
        }

        var existingTicket = await TryLoadKernelSignalCursorDocumentAsync(conn, tx, cursorId, cancellationToken, forUpdate: true);
        if (existingTicket is null)
        {
            var kernelRowProbe = await TryReadKernelRunAsync(dataSource, conn, tx, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            await tx.RollbackAsync(cancellationToken);
            return kernelRowProbe is not null ? new DurableSignalTimeoutResult(null) : null;
        }

        if (existingTicket.Run.Tenant != run.Tenant ||
            existingTicket.Run.Scope != run.Scope ||
            existingTicket.Run.Generation != run.Generation ||
            existingTicket.Run.Workflow != run.Workflow)
        {
            await tx.CommitAsync(cancellationToken);
            return new DurableSignalTimeoutResult(null);
        }

        if (existingTicket.Outcome is not null)
        {
            DispatchIntent? replayedIntent = existingTicket.Outcome == DurableSignalOutcome.TimedOut &&
                (expectedWakeToken is null || existingTicket.WakeToken == expectedWakeToken) &&
                existingTicket.SuccessorInvocation is { } succInv
                ? await TryReconstructKernelIntentByInvocationOnConnectionAsync(
                    dataSource,
                    conn,
                    tx,
                    activations,
                    serviceSchema,
                    run.Tenant,
                    succInv,
                    cancellationToken)
                : null;
            await tx.CommitAsync(cancellationToken);
            return new DurableSignalTimeoutResult(existingTicket, replayedIntent);
        }

        if (activeGen != run.Generation ||
            existingTicket.Deadline is not { } due ||
            (expectedWakeToken is not null && existingTicket.WakeToken != expectedWakeToken))
        {
            await tx.CommitAsync(cancellationToken);
            return new DurableSignalTimeoutResult(null);
        }

        DateTimeOffset nowUtc;
        await using (var nowCmd = new NpgsqlCommand("SELECT clock_timestamp()", conn, tx))
        {
            nowUtc = new DateTimeOffset((DateTime)(await nowCmd.ExecuteScalarAsync(cancellationToken))!);
        }

        if (nowUtc < due)
        {
            await tx.CommitAsync(cancellationToken);
            return new DurableSignalTimeoutResult(null);
        }

        var kernelRow = await TryReadKernelRunAsync(
            dataSource,
            conn,
            tx,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
        if (kernelRow is null ||
            kernelRow.Generation != run.Generation ||
            kernelRow.Status != "Waiting" ||
            kernelRow.CurrentNode != existingTicket.Node)
        {
            await tx.CommitAsync(cancellationToken);
            return new DurableSignalTimeoutResult(null);
        }

        var kernelRun = new WorkflowKernel.Run(
            kernelRow.WorkflowName,
            kernelRow.WorkflowVersion,
            kernelRow.Scope,
            kernelRow.ActivationId,
            kernelRow.GraphDigest,
            kernelRow.Generation);
        var dueCursor = new WorkflowKernel.DueSleepCursor(
            kernelRow.Tenant,
            kernelRun,
            cursorId,
            kernelRow.Revision,
            existingTicket.Node,
            kernelRow.CurrentEffectScope,
            kernelRow.StateJson,
            kernelRow.LoopsJson,
            kernelRow.StagedDispatchJson,
            kernelRow.Origin is not null ? JsonSerializer.Serialize(kernelRow.Origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin) : null,
            WorkflowKernel.QueueKindSignalTimeout);

        var transition = DurableCoordinator.PlanEmbeddedKernelSignalTimeout(activations, routes, dueCursor, nowUtc);
        if (transition is null)
        {
            await tx.CommitAsync(cancellationToken);
            return new DurableSignalTimeoutResult(null);
        }

        var pinnedRun = run with { ActivationId = kernelRow.ActivationId };
        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var emissionCtx = KernelEmissionContext.Create(transactions);
        var applied = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            run.Tenant,
            kernelRun,
            kernelRow.Revision,
            Guid.Empty,
            Guid.Empty,
            dueCursor.RunOriginJson,
            transition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionCtx);
        if (!applied.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableSignalTimeoutResult(null);
        }

        await using (var updCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_signal_cursor
            SET status = 'TimedOut',
                resolved_at = $2,
                successor_invocation = $3
            WHERE cursor_id = $1
            """,
            conn,
            tx))
        {
            updCmd.Parameters.AddWithValue(cursorId);
            updCmd.Parameters.AddWithValue(nowUtc);
            updCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = applied.FirstIntent?.InvocationId is { } inv ? inv : DBNull.Value });
            await updCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        var updatedTicket = await TryLoadKernelSignalCursorDocumentAsync(conn, tx, cursorId, cancellationToken);
        await tx.CommitAsync(cancellationToken);
        await emissionCtx.FlushAllAsync();

        NotifyKernelAfterTransitionCommit(transactions, applied);
        return new DurableSignalTimeoutResult(updatedTicket, applied.FirstIntent);
    }

    internal static async Task<DurableApprovalResult?> TryResolveKernelApprovalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        Guid cursorId,
        DurableApprovalOutcome outcome,
        WorkflowApprovalDecision? decision,
        Guid? wakeToken,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        await using (var existsCmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_approval
                WHERE approval_id = $1
                  AND tenant = $2
                  AND workflow_name = $3
                  AND workflow_version = $4
                  AND scope = $5
            )
            """,
            conn))
        {
            existsCmd.Parameters.AddWithValue(cursorId);
            existsCmd.Parameters.AddWithValue(run.Tenant);
            existsCmd.Parameters.AddWithValue(run.Workflow.Name);
            existsCmd.Parameters.AddWithValue(run.Workflow.Version);
            existsCmd.Parameters.AddWithValue(run.Scope);
            if (await existsCmd.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return null;
            }
        }

        string invocationHex = cursorId.ToString("N");
        var observer = transactions.Observer;
        if (observer is not null)
        {
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeBegin, invocationHex),
                cancellationToken);
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        string outcomeText = outcome switch
        {
            DurableApprovalOutcome.Approved => "Approved",
            DurableApprovalOutcome.Rejected => "Rejected",
            DurableApprovalOutcome.TimedOut => "TimedOut",
            _ => throw new InvalidOperationException($"Unsupported approval outcome '{outcome}'."),
        };

        short statusCode;
        int currentRev;
        string? nodeKey;
        string? stateText;
        string? loopsText;
        string? originText;
        string? depId;
        string? graphDigest;
        string? savedStatus;
        Guid? savedDecisionId;
        string? savedActor;
        DateTimeOffset? openedAt;
        DateTimeOffset? timeoutAt;
        Guid? savedWakeToken;
        DateTimeOffset? decidedAt;
        Guid? savedSuccessorInv;

        await using (var decCmd = new NpgsqlCommand(
            "SELECT o_status, o_revision, o_node_key, o_state_text, o_loops_text, o_origin_text, o_deployment_id, o_graph_digest, " +
            "o_saved_status, o_saved_decision_id, o_saved_actor, o_opened_at, o_timeout_at, o_saved_wake_token, o_decided_at, o_successor_inv " +
            "FROM bifrost_server.decide_approval_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, true)",
            conn,
            tx))
        {
            decCmd.Parameters.AddWithValue(cursorId);
            decCmd.Parameters.AddWithValue(run.Tenant);
            decCmd.Parameters.AddWithValue(run.Workflow.Name);
            decCmd.Parameters.AddWithValue(run.Workflow.Version);
            decCmd.Parameters.AddWithValue(run.Scope);
            decCmd.Parameters.AddWithValue(run.Generation);
            decCmd.Parameters.AddWithValue(outcomeText);
            decCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = decision?.Id is { } dId ? dId : DBNull.Value });
            decCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)decision?.Actor ?? DBNull.Value });
            decCmd.Parameters.Add(new NpgsqlParameter<string[]>
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
                TypedValue = decision is not null ? [.. decision.Grants] : [],
            });
            decCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = wakeToken is { } wt ? wt : DBNull.Value });

            await using var reader = await decCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                await reader.CloseAsync();
                await tx.RollbackAsync(cancellationToken);
                return new DurableApprovalResult(null);
            }

            statusCode = reader.GetInt16(0);
            currentRev = reader.GetInt32(1);
            nodeKey = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2);
            stateText = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            loopsText = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
            originText = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
            depId = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
            graphDigest = await reader.IsDBNullAsync(7, cancellationToken) ? null : reader.GetString(7);
            savedStatus = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8);
            savedDecisionId = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
            savedActor = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10);
            openedAt = await reader.IsDBNullAsync(11, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(11, cancellationToken);
            timeoutAt = await reader.IsDBNullAsync(12, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(12, cancellationToken);
            savedWakeToken = await reader.IsDBNullAsync(13, cancellationToken) ? null : reader.GetGuid(13);
            decidedAt = await reader.IsDBNullAsync(14, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(14, cancellationToken);
            savedSuccessorInv = await reader.IsDBNullAsync(15, cancellationToken) ? null : reader.GetGuid(15);
        }

        if (statusCode == -2)
        {
            await tx.RollbackAsync(cancellationToken);
            throw new UnauthorizedAccessException("The actor does not have the declared approval grant.");
        }

        if (statusCode == -1)
        {
            await tx.RollbackAsync(cancellationToken);
            throw new InvalidOperationException("The approval decision identity already has different evidence.");
        }

        if (statusCode is 0 or 3)
        {
            await tx.CommitAsync(cancellationToken);
            return new DurableApprovalResult(null);
        }

        if (statusCode == 2 && stateText is null)
        {
            var savedDoc = BuildApprovalDocument(
                cursorId,
                run,
                nodeKey ?? string.Empty,
                openedAt ?? DateTimeOffset.UtcNow,
                timeoutAt,
                savedWakeToken,
                savedStatus,
                savedDecisionId,
                savedActor,
                decidedAt,
                savedSuccessorInv);
            Guid? expectedId = decision?.Id ?? wakeToken;
            DispatchIntent? replayedIntent = savedDecisionId == expectedId && savedSuccessorInv is { } succInv
                ? await TryReconstructKernelIntentByInvocationOnConnectionAsync(
                    dataSource,
                    conn,
                    tx,
                    activations,
                    serviceSchema,
                    run.Tenant,
                    succInv,
                    cancellationToken)
                : null;
            await tx.CommitAsync(cancellationToken);
            return new DurableApprovalResult(savedDoc, replayedIntent);
        }

        var pinnedRun = run with { ActivationId = depId ?? run.ActivationId };
        using var stateDoc = JsonDocument.Parse(stateText ?? "{}");
        JsonElement currentState = stateDoc.RootElement.Clone();
        var currentLoops = string.IsNullOrWhiteSpace(loopsText) || loopsText == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(loopsText, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        DateTimeOffset effectiveNow = decidedAt ?? transactions.Clock.GetUtcNow();

        var transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
            activations,
            routes,
            pinnedRun,
            currentRev,
            nodeKey!,
            currentState,
            currentLoops,
            originText,
            outcome,
            effectiveNow);
        if (transition is null)
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableApprovalResult(null);
        }

        if (transactions.RecordHistoryEnabled)
        {
            Guid runId = WorkflowRunDocument.Key(pinnedRun);
            await AppendKernelHistoryInTxAsync(
                conn,
                tx,
                serviceSchema,
                runId,
                run.Tenant,
                run.Scope,
                run.Generation,
                "ApprovalDecided",
                nodeKey!,
                effectiveNow,
                cursorId,
                attempt: null,
                detail: outcomeText,
                cancellationToken);
        }

        var preliminaryApprovalDoc = BuildApprovalDocument(
            cursorId,
            pinnedRun,
            nodeKey!,
            openedAt ?? effectiveNow,
            timeoutAt,
            savedWakeToken,
            outcomeText,
            savedDecisionId,
            savedActor,
            decidedAt,
            null);
        transition = transition.WithTerminalApproval(preliminaryApprovalDoc, transition.TerminalApprovalGrant);

        var emissionCtx = KernelEmissionContext.Create(
            transactions,
            observer is null
                ? null
                : write => observer.ReachAsync(
                    new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocationHex, write),
                    cancellationToken));

        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            pinnedRun.ActivationId ?? string.Empty,
            graphDigest ?? run.GraphDigest,
            run.Generation);
        var applied = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            run.Tenant,
            kernelRun,
            currentRev,
            Guid.Empty,
            Guid.Empty,
            originText,
            transition,
            activations,
            routes,
            effectiveNow,
            cancellationToken,
            emissionCtx);
        if (!applied.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableApprovalResult(null);
        }

        if (applied.FirstIntent is { } nextIntent)
        {
            await using var succCmd = new NpgsqlCommand(
                "UPDATE bifrost_server.workflow_approval SET successor_invocation = $2 WHERE approval_id = $1",
                conn,
                tx);
            succCmd.Parameters.AddWithValue(cursorId);
            succCmd.Parameters.AddWithValue(nextIntent.InvocationId);
            await succCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        var committedDoc = preliminaryApprovalDoc with
        {
            SuccessorInvocation = applied.FirstIntent?.InvocationId,
        };

        if (observer is not null)
        {
            if (transition.NextNode is not null)
            {
                await observer.ReachAsync(
                    new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocationHex, "approval-decision"),
                    cancellationToken);
            }

            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocationHex, "documents"),
                cancellationToken);
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, invocationHex),
                cancellationToken);
        }

        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            await tx.CommitAsync(CancellationToken.None);
        }
        catch (NpgsqlException exception) when (exception is not PostgresException server
            || server.SqlState is PostgresErrorCodes.StatementCompletionUnknown or PostgresErrorCodes.TransactionResolutionUnknown)
        {
            throw new WorkflowCommitUncertainException(ExecutionTransaction.Resume, cursorId, exception);
        }

        if (observer is not null)
        {
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterCommit, invocationHex),
                cancellationToken);
        }

        await emissionCtx.FlushAllAsync();
        NotifyKernelAfterTransitionCommit(transactions, applied);
        return new DurableApprovalResult(committedDoc, applied.FirstIntent);
    }

    internal static async Task<IReadOnlyList<WorkflowApprovalDocument>> ReadKernelApprovalsAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string? tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.approval_id, wa.tenant, wa.workflow_name, wa.workflow_version, wa.scope, wa.generation,
                   wa.node_key, wa.opened_at, wa.timeout_at, wa.wake_token, wa.status, wa.decision_id,
                   wa.actor, wa.decided_at, wa.successor_invocation, wr.graph_digest, wr.deployment_id
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.service_schema = $1
              AND ($2::text IS NULL OR wa.tenant = $2)
              AND ($3::boolean OR wa.status = 'Pending')
            ORDER BY wa.opened_at DESC
            LIMIT $4
            """,
            conn);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
        cmd.Parameters.AddWithValue(includeResolved);
        cmd.Parameters.AddWithValue(maxApprovals);

        var items = new List<WorkflowApprovalDocument>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(await ReadKernelApprovalRowAsync(reader, cancellationToken));
        }

        return items;
    }

    internal static async Task<WorkflowApprovalDocument?> TryFindKernelApprovalDocumentAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        Guid approvalId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        return await TryFindKernelApprovalDocumentOnConnectionAsync(conn, null, serviceSchema, approvalId, cancellationToken);
    }

    internal static async Task<WorkflowApprovalDocument?> TryFindKernelApprovalDocumentOnConnectionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        Guid approvalId,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(conn, transaction, cancellationToken))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.approval_id, wa.tenant, wa.workflow_name, wa.workflow_version, wa.scope, wa.generation,
                   wa.node_key, wa.opened_at, wa.timeout_at, wa.wake_token, wa.status, wa.decision_id,
                   wa.actor, wa.decided_at, wa.successor_invocation, wr.graph_digest, wr.deployment_id
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.approval_id = $1
              AND wa.service_schema = $2
            LIMIT 1
            """,
            conn,
            transaction);
        cmd.Parameters.AddWithValue(approvalId);
        cmd.Parameters.AddWithValue(serviceSchema);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? await ReadKernelApprovalRowAsync(reader, cancellationToken)
            : null;
    }

    private static async Task<WorkflowApprovalDocument> ReadKernelApprovalRowAsync(
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        Guid approvalId = reader.GetGuid(0);
        string tenant = reader.GetString(1);
        string wfName = reader.GetString(2);
        int wfVer = reader.GetInt32(3);
        string scope = reader.GetString(4);
        long generation = reader.GetInt64(5);
        string nodeKey = reader.GetString(6);
        DateTimeOffset openedAt = await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken);
        DateTimeOffset? timeoutAt = await reader.IsDBNullAsync(8, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);
        Guid? wakeToken = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
        string status = reader.GetString(10);
        Guid? decisionId = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetGuid(11);
        string? actor = await reader.IsDBNullAsync(12, cancellationToken) ? null : reader.GetString(12);
        DateTimeOffset? decidedAt = await reader.IsDBNullAsync(13, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(13, cancellationToken);
        Guid? successorInv = await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetGuid(14);
        string graphDigest = reader.GetString(15);
        string depId = reader.GetString(16);

        var run = new WorkflowRunIdentity(tenant, scope, generation, new VersionedKey(wfName, wfVer), graphDigest)
        {
            ActivationId = depId,
        };
        return BuildApprovalDocument(
            approvalId,
            run,
            nodeKey,
            openedAt,
            timeoutAt,
            wakeToken,
            status,
            decisionId,
            actor,
            decidedAt,
            successorInv);
    }

    private static WorkflowApprovalDocument BuildApprovalDocument(
        Guid approvalId,
        WorkflowRunIdentity run,
        string nodeKey,
        DateTimeOffset openedAt,
        DateTimeOffset? timeoutAt,
        Guid? wakeToken,
        string? status,
        Guid? decisionId,
        string? actor,
        DateTimeOffset? decidedAt,
        Guid? successorInv)
    {
        DurableApprovalOutcome? outcome = status switch
        {
            "Approved" => DurableApprovalOutcome.Approved,
            "Rejected" => DurableApprovalOutcome.Rejected,
            "TimedOut" => DurableApprovalOutcome.TimedOut,
            _ => null,
        };
        return new WorkflowApprovalDocument(
            approvalId,
            run,
            nodeKey,
            openedAt,
            timeoutAt,
            wakeToken,
            outcome,
            decisionId,
            actor,
            decidedAt)
        {
            SuccessorInvocation = successorInv,
        };
    }

    private static async Task<WorkflowSignalCursorDocument?> TryLoadKernelSignalCursorDocumentAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        Guid cursorId,
        CancellationToken cancellationToken,
        bool forUpdate = false)
    {
        string lockClause = forUpdate ? " FOR UPDATE OF sc" : string.Empty;
        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT sc.cursor_id, sc.tenant, sc.workflow_name, sc.workflow_version, sc.scope, sc.generation,
                   sc.node_key, sc.signal_name, sc.payload_schema, sc.opened_at, sc.timeout_at, sc.wake_token,
                   sc.status, sc.delivery_id, sc.actor, sc.resolved_at, sc.successor_invocation,
                   wr.graph_digest, wr.deployment_id
            FROM bifrost_server.workflow_signal_cursor AS sc
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = sc.tenant
             AND wr.workflow_name = sc.workflow_name
             AND wr.workflow_version = sc.workflow_version
             AND wr.scope = sc.scope
            WHERE sc.cursor_id = $1{lockClause}
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(cursorId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        Guid id = reader.GetGuid(0);
        string tenant = reader.GetString(1);
        string wfName = reader.GetString(2);
        int wfVer = reader.GetInt32(3);
        string scope = reader.GetString(4);
        long generation = reader.GetInt64(5);
        string nodeKey = reader.GetString(6);
        string sigName = reader.GetString(7);
        string payloadSchema = reader.GetString(8);
        DateTimeOffset openedAt = await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken);
        DateTimeOffset? timeoutAt = await reader.IsDBNullAsync(10, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(10, cancellationToken);
        Guid? wakeToken = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetGuid(11);
        string status = reader.GetString(12);
        string? deliveryId = await reader.IsDBNullAsync(13, cancellationToken) ? null : reader.GetString(13);
        string? actor = await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14);
        DateTimeOffset? resolvedAt = await reader.IsDBNullAsync(15, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(15, cancellationToken);
        Guid? successorInv = await reader.IsDBNullAsync(16, cancellationToken) ? null : reader.GetGuid(16);
        string graphDigest = reader.GetString(17);
        string depId = reader.GetString(18);

        DurableSignalOutcome? outcome = status switch
        {
            "Signaled" => DurableSignalOutcome.Signaled,
            "TimedOut" => DurableSignalOutcome.TimedOut,
            _ => null,
        };
        var run = new WorkflowRunIdentity(tenant, scope, generation, new VersionedKey(wfName, wfVer), graphDigest)
        {
            ActivationId = depId,
        };
        return new WorkflowSignalCursorDocument(
            id,
            run,
            nodeKey,
            sigName,
            payloadSchema,
            openedAt,
            timeoutAt,
            wakeToken,
            outcome,
            deliveryId,
            actor,
            resolvedAt)
        {
            SuccessorInvocation = successorInv,
        };
    }

    private static async Task<DispatchIntent?> TryReconstructKernelIntentByInvocationOnConnectionAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        WorkflowActivationCatalog activations,
        string serviceSchema,
        string tenant,
        Guid invocationId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wc.revision, wc.node_key, wc.state_envelope::text, wc.staged_dispatch::text,
                   wr.run_id, wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope,
                   wr.deployment_id, wr.graph_digest, wr.generation, wr.revision, wr.status,
                   wr.current_node, wr.operation_key, wr.current_effect_scope, wr.staged_dispatch::text,
                   wr.active_work_id, wr.started_at, wr.updated_at, wr.service_schema, wr.run_origin::text, wr.stop_decision_id
            FROM bifrost_server.workflow_checkpoint AS wc
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = wc.run_id
            WHERE wr.tenant = $1
              AND wr.service_schema = $2
              AND wc.node_key IS NOT NULL
              AND wc.staged_dispatch->>'i' = $3
            LIMIT 1
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(invocationId.ToString("D"));

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        int stepRev = reader.GetInt32(0);
        string stepNode = reader.GetString(1);
        string stepStateJson = reader.GetString(2);
        string? stepStagedJson = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
        Guid runId = reader.GetGuid(4);
        string rowTenant = reader.GetString(5);
        string wfName = reader.GetString(6);
        int wfVer = reader.GetInt32(7);
        string scope = reader.GetString(8);
        string depId = reader.GetString(9);
        string graphDigest = reader.GetString(10);
        long generation = reader.GetInt64(11);
        int revision = reader.GetInt32(12);
        string status = reader.GetString(13);
        string? currentNode = await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14);
        string? opKey = await reader.IsDBNullAsync(15, cancellationToken) ? null : reader.GetString(15);
        string? effScope = await reader.IsDBNullAsync(16, cancellationToken) ? null : reader.GetString(16);
        string? wrStagedJson = await reader.IsDBNullAsync(17, cancellationToken) ? null : reader.GetString(17);
        Guid? activeWorkId = await reader.IsDBNullAsync(18, cancellationToken) ? null : reader.GetGuid(18);
        DateTimeOffset startedAt = await reader.GetFieldValueAsync<DateTimeOffset>(19, cancellationToken);
        DateTimeOffset updatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(20, cancellationToken);
        string svcSchema = reader.GetString(21);
        string? originJson = await reader.IsDBNullAsync(22, cancellationToken) ? null : reader.GetString(22);
        Guid? stopDecId = await reader.IsDBNullAsync(23, cancellationToken) ? null : reader.GetGuid(23);

        var origin = string.IsNullOrWhiteSpace(originJson)
            ? null
            : JsonSerializer.Deserialize(originJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var staged = string.IsNullOrWhiteSpace(stepStagedJson)
            ? null
            : JsonSerializer.Deserialize(stepStagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

        var runRow = new StoredKernelRunRow(
            runId,
            rowTenant,
            wfName,
            wfVer,
            scope,
            depId,
            graphDigest,
            generation,
            revision,
            status,
            currentNode,
            stepStateJson,
            stepStateJson,
            "{}",
            "[]",
            opKey,
            effScope,
            wrStagedJson,
            activeWorkId,
            startedAt,
            updatedAt,
            svcSchema,
            origin,
            stopDecId);
        var work = new ResolvedKernelWork(
            rowTenant,
            string.Empty,
            Guid.Empty,
            invocationId,
            startedAt,
            LeaseId: null,
            LeaseExpiresAt: null,
            HasLiveLease: false,
            Attempt: 0,
            runRow,
            stepRev,
            stepNode,
            stepStateJson,
            staged);
        return DurableCoordinator.ReconstructKernelIntentStatic(activations, work);
    }

    private static string ResolveDefaultKernelPool(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity run)
    {
        if (transactions.EmbeddedKernel is { IsReady: true } kernelService)
        {
            var activation = activations.Find(run.ActivationId ?? string.Empty);
            if (activation is not null)
            {
                var eligibility = kernelService.EvaluateGraphEligibility(activation, run.Workflow);
                if (eligibility.Eligible && !string.IsNullOrEmpty(eligibility.Pool))
                {
                    return eligibility.Pool;
                }
            }

            if (kernelService.FallbackPoolName is { Length: > 0 } fbPool)
            {
                return fbPool;
            }
        }

        return "__kernel_ctrl:" + transactions.DocumentStore.Options.DatabaseSchemaName;
    }

    internal static void NotifyKernelAfterTransitionCommit(
        WorkflowTransactions transactions,
        KernelAppliedTransitionOutcome applied) =>
        NotifyKernelAfterTransitionCommit(transactions.EmbeddedKernel, applied);

    internal static void NotifyKernelAfterTransitionCommit(
        EmbeddedWorkflowKernelService? kernelService,
        KernelAppliedTransitionOutcome applied)
    {
        if (!applied.Applied || kernelService is not { IsReady: true })
        {
            return;
        }

        if (applied.TargetPool is { Length: > 0 } targetPool &&
            kernelService.TryGetPoolKernel(targetPool, out var targetKernel))
        {
            if (applied.ScheduledWakeAtUtc is { } dueWake)
            {
                targetKernel.RecordTimedWaitParked();
                targetKernel.ArmLocalWakeTimer(dueWake, notifyPeers: true);
            }
            else if (applied.QueuedDispatch)
            {
                targetKernel.RecordQueuedWaiterAdded();
                kernelService.TriggerTimedPoolSweep(targetPool);
            }
        }

        if (applied.ExtraNotifications is { Count: > 0 } extras)
        {
            foreach (var extra in extras)
            {
                if (!string.IsNullOrEmpty(extra.Pool) && kernelService.TryGetPoolKernel(extra.Pool, out var extraKernel))
                {
                    if (extra.ScheduledWakeAtUtc is { } extraWake)
                    {
                        extraKernel.RecordTimedWaitParked();
                        extraKernel.ArmLocalWakeTimer(extraWake, notifyPeers: true);
                    }
                    else if (extra.QueuedDispatch)
                    {
                        extraKernel.RecordQueuedWaiterAdded();
                        kernelService.TriggerTimedPoolSweep(extra.Pool);
                    }
                }
            }
        }
    }
}
