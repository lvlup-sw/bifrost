// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.CompositionAndCompensation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal static partial class EmbeddedWorkflowKernelStore
{
    private const string ForkScopeMarker = "\u001ffork:";
    private const string RerunChildScopePrefix = "bifrost-child:rerun:";

    private static readonly ConditionalWeakTable<NpgsqlDataSource, ConcurrentDictionary<(string Schema, string ActivationId), byte>> RecordedKernelActivations = new();

    internal static bool IsCascadingChildOrForkArmScope(string scope) =>
        scope.Contains(ForkScopeMarker, StringComparison.Ordinal) ||
        (scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
         !scope.StartsWith(RerunChildScopePrefix, StringComparison.Ordinal));

    internal static bool TryParseForkArmScope(
        string scope,
        out string parentScope,
        out Guid barrierId,
        out int armIndex)
    {
        parentScope = string.Empty;
        barrierId = Guid.Empty;
        armIndex = -1;

        int markerIdx = scope.LastIndexOf(ForkScopeMarker, StringComparison.Ordinal);
        if (markerIdx <= 0)
        {
            return false;
        }

        string tail = scope[(markerIdx + ForkScopeMarker.Length)..];
        int colonIdx = tail.IndexOf(':', StringComparison.Ordinal);
        if (colonIdx != 32 ||
            !Guid.TryParseExact(tail[..32], "N", out barrierId) ||
            !int.TryParse(tail[(colonIdx + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out armIndex) ||
            armIndex < 0)
        {
            return false;
        }

        parentScope = scope[..markerIdx];
        return true;
    }

    internal static async Task EnsureKernelActivationRecordedAsync(
        NpgsqlDataSource? dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string serviceSchema,
        ActivationManifest manifest,
        CancellationToken cancellationToken)
    {
        if (dataSource is not null)
        {
            var confirmed = RecordedKernelActivations.GetValue(
                dataSource,
                static _ => new ConcurrentDictionary<(string, string), byte>());
            if (confirmed.ContainsKey((serviceSchema, manifest.Identity)))
            {
                return;
            }
        }

        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_activation
                (service_schema, activation_id, service_name, graph_digest, canonical_json, recorded_at)
            VALUES ($1, $2, $3, $4, $5, clock_timestamp())
            ON CONFLICT (service_schema, activation_id) DO NOTHING
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(manifest.Identity);
        cmd.Parameters.AddWithValue(manifest.Service);
        cmd.Parameters.AddWithValue(manifest.GraphDigest);
        cmd.Parameters.AddWithValue(manifest.CanonicalJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);

        if (dataSource is not null)
        {
            var confirmed = RecordedKernelActivations.GetValue(
                dataSource,
                static _ => new ConcurrentDictionary<(string, string), byte>());
            confirmed.TryAdd((serviceSchema, manifest.Identity), 1);
        }
    }

    internal static async Task AppendKernelHistoryInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        Guid runId,
        string tenant,
        string scope,
        long generation,
        string kind,
        string nodeKey,
        DateTimeOffset occurredAt,
        Guid occurrenceId,
        int? attempt,
        string? detail,
        CancellationToken cancellationToken)
    {
        await using (var lockCmd = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 369481))",
            conn,
            tx))
        {
            lockCmd.Parameters.AddWithValue(runId.ToString("N"));
            await lockCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var insCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_history
                (run_id, sequence, service_schema, tenant, scope, generation, kind, node_key, occurred_at, occurrence_id, attempt, detail)
            VALUES (
                $1,
                COALESCE((SELECT MAX(sequence) FROM bifrost_server.workflow_history WHERE run_id = $1), 0) + 1,
                $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            """,
            conn,
            tx);
        insCmd.Parameters.AddWithValue(runId);
        insCmd.Parameters.AddWithValue(serviceSchema);
        insCmd.Parameters.AddWithValue(tenant);
        insCmd.Parameters.AddWithValue(scope);
        insCmd.Parameters.AddWithValue(generation);
        insCmd.Parameters.AddWithValue(kind);
        insCmd.Parameters.AddWithValue(nodeKey);
        insCmd.Parameters.AddWithValue(occurredAt);
        insCmd.Parameters.AddWithValue(occurrenceId);
        insCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = attempt is { } a ? a : DBNull.Value });
        insCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)detail ?? DBNull.Value });
        await insCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<bool> HasKernelHistoryEntriesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var regCmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_history') IS NOT NULL", conn, tx);
        if (await regCmd.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return false;
        }

        await using var cmd = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM bifrost_server.workflow_history WHERE run_id = $1)",
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<IReadOnlyList<WorkflowHistoryEntry>> ReadKernelHistoryEntriesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        Guid runId,
        long after,
        int limit,
        CancellationToken cancellationToken)
    {
        await using var regCmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_history') IS NOT NULL", conn, tx);
        if (await regCmd.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return [];
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT sequence, kind, node_key, occurred_at, occurrence_id, attempt, detail
            FROM bifrost_server.workflow_history
            WHERE run_id = $1 AND sequence > $2
            ORDER BY sequence ASC
            LIMIT $3
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue(after);
        cmd.Parameters.AddWithValue(limit);

        var rows = new List<WorkflowHistoryEntry>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new WorkflowHistoryEntry(
                Sequence: reader.GetInt64(0),
                Kind: reader.GetString(1),
                Node: reader.GetString(2),
                OccurredAt: await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken),
                OccurrenceId: reader.GetGuid(4),
                Attempt: await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetInt32(5),
                Detail: await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6)));
        }

        return rows;
    }

    internal static async Task<KernelAppliedTransitionOutcome> TryInsertWaitingOrComposedKernelStartAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string poolName,
        string tenant,
        WorkflowKernel.Run run,
        string? operationKey,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken,
        string? initialStateJsonOverride = null,
        Guid? deliveryIdForHistory = null)
    {
        if (!transactions.RecordHistoryEnabled &&
            transition.TerminalEndNode is null &&
            transition.WaitKind is KernelWaitKind.Signal or KernelWaitKind.Approval)
        {
            bool inserted = await TryInsertWaitingKernelStartAsync(
                dataSource,
                serviceSchema,
                poolName,
                tenant,
                run,
                operationKey,
                transition,
                cancellationToken);
            return new KernelAppliedTransitionOutcome(inserted, null, poolName, inserted ? transition.WakeAtUtc : null, false);
        }

        Guid runId = transition.DeterministicRunId ?? Guid.CreateVersion7();
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);

        bool seeded = await SeedZeroRevisionKernelRunInTxAsync(
            conn,
            tx,
            serviceSchema,
            tenant,
            run,
            runId,
            operationKey,
            transition.RunOriginJson,
            initialStateJsonOverride ?? transition.StateJson,
            transition.LoopsJson,
            cancellationToken);
        if (!seeded)
        {
            await tx.RollbackAsync(cancellationToken);
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        var nowUtc = transactions.Clock.GetUtcNow();
        if (transactions.RecordHistoryEnabled)
        {
            await AppendKernelHistoryInTxAsync(
                conn,
                tx,
                serviceSchema,
                runId,
                tenant,
                run.Scope,
                run.Generation,
                "WorkflowStarted",
                run.WorkflowName,
                nowUtc,
                deliveryIdForHistory ?? runId,
                attempt: null,
                detail: null,
                cancellationToken);
        }

        var emissionCtx = KernelEmissionContext.Create(transactions);
        var applied = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            poolName,
            tenant,
            run,
            expectedRevision: 0,
            sourceWorkId: Guid.Empty,
            sourceLeaseId: Guid.Empty,
            transition.RunOriginJson,
            transition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionCtx);
        if (!applied.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        await tx.CommitAsync(cancellationToken);
        await emissionCtx.FlushAllAsync();
        return applied;
    }

    internal static async Task<(KernelAppliedTransitionOutcome Outcome, KernelEmissionContext EmissionContext)> TryStageKernelStartOnExistingTransactionAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string poolName,
        string tenant,
        WorkflowKernel.Run run,
        string? operationKey,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string initialStateJson,
        Guid deliveryId,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        Guid runId = transition.DeterministicRunId ?? Guid.CreateVersion7();
        string invocationHex = deliveryId.ToString("N");
        var observer = transactions.Observer;
        var emissionCtx = KernelEmissionContext.Create(
            transactions,
            observer is null
                ? null
                : write => observer.ReachAsync(
                    new TransactionCheckpoint(ExecutionTransaction.Request, TransactionMoment.AfterWrite, invocationHex, write),
                    cancellationToken));

        bool seeded = await SeedZeroRevisionKernelRunInTxAsync(
            conn,
            tx,
            serviceSchema,
            tenant,
            run,
            runId,
            operationKey,
            transition.RunOriginJson,
            initialStateJson,
            transition.LoopsJson,
            cancellationToken,
            generationAlreadyInserted: true);
        if (!seeded)
        {
            return (new KernelAppliedTransitionOutcome(false, null, null, null, false), emissionCtx);
        }

        if (transactions.RecordHistoryEnabled)
        {
            await AppendKernelHistoryInTxAsync(
                conn,
                tx,
                serviceSchema,
                runId,
                tenant,
                run.Scope,
                run.Generation,
                "WorkflowStarted",
                run.WorkflowName,
                nowUtc,
                deliveryId,
                attempt: null,
                detail: null,
                cancellationToken);
        }

        var applied = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            poolName,
            tenant,
            run,
            expectedRevision: 0,
            sourceWorkId: Guid.Empty,
            sourceLeaseId: Guid.Empty,
            transition.RunOriginJson,
            transition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionCtx);
        return (applied, emissionCtx);
    }

    private static async Task<bool> SeedZeroRevisionKernelRunInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string tenant,
        WorkflowKernel.Run run,
        Guid runId,
        string? operationKey,
        string? originJson,
        string initialStateJson,
        string initialLoopsJson,
        CancellationToken cancellationToken,
        bool generationAlreadyInserted = false)
    {
        if (!generationAlreadyInserted)
        {
            await using var genCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                VALUES ($1, $2, $3)
                ON CONFLICT (tenant, scope) DO NOTHING
                RETURNING generation
                """,
                conn,
                tx);
            genCmd.Parameters.AddWithValue(tenant);
            genCmd.Parameters.AddWithValue(run.Scope);
            genCmd.Parameters.AddWithValue(run.Generation);
            if (await genCmd.ExecuteScalarAsync(cancellationToken) is null)
            {
                return false;
            }
        }

        await using var insCmd = new NpgsqlCommand(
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
                       $8, 0, 'Running', NULL, $9, NULL,
                       NULL, $10, NULLIF($11, '')::jsonb, t.now, t.now
                FROM timing AS t
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                RETURNING run_id, started_at
            ),
            cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ins.run_id, 0, $8, NULL, NULL, $12::jsonb,
                       CASE WHEN $13 = '{}' THEN '{}'::jsonb ELSE $13::jsonb END,
                       NULL, ins.started_at
                FROM ins
            )
            SELECT count(*)::int FROM ins
            """,
            conn,
            tx);
        insCmd.Parameters.AddWithValue(runId);
        insCmd.Parameters.AddWithValue(tenant);
        insCmd.Parameters.AddWithValue(run.WorkflowName);
        insCmd.Parameters.AddWithValue(run.WorkflowVersion);
        insCmd.Parameters.AddWithValue(run.Scope);
        insCmd.Parameters.AddWithValue(run.DeploymentId);
        insCmd.Parameters.AddWithValue(run.GraphDigest);
        insCmd.Parameters.AddWithValue(run.Generation);
        insCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)operationKey ?? DBNull.Value });
        insCmd.Parameters.AddWithValue(serviceSchema);
        insCmd.Parameters.AddWithValue(originJson ?? string.Empty);
        insCmd.Parameters.AddWithValue(initialStateJson);
        insCmd.Parameters.AddWithValue(initialLoopsJson);
        return Convert.ToInt32(await insCmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) > 0;
    }

    internal static async Task<KernelAppliedTransitionOutcome> EnterKernelSubworkflowInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run parentKernelRun,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        if (transition.NextNode is not { } nodeKey)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        var parentExecution = DurableCoordinator.CreateKernelExecutionStatic(
            activations,
            transition.RunIdentity,
            runOriginJson,
            nowUtc);
        if (parentExecution is null ||
            !parentExecution.Table.Nodes.TryGetValue(nodeKey, out var nodeDef) ||
            nodeDef.Subworkflow is not { } link)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        if (sourceWorkId != Guid.Empty)
        {
            int released = await ReleaseKernelSlotInTxAsync(conn, tx, tenant, sourceWorkId, sourceLeaseId, cancellationToken);
            if (released <= 0)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }
        }

        await EnsureKernelActivationRecordedAsync(null, conn, tx, serviceSchema, parentExecution.Activation.Manifest, cancellationToken);

        Guid? lockedParentRunId = await ReadAndLockParentRunIdInTxAsync(
            conn,
            tx,
            tenant,
            parentKernelRun,
            expectedRevision,
            cancellationToken);
        if (lockedParentRunId is not { } parentRunId)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        int nextParentRevision = checked(expectedRevision + 1);
        var extraNotifications = new List<KernelPoolNotification>();

        if (link.MaxOutstanding is { } maxOutstanding)
        {
            return await RegisterKernelFirstChildSetInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                parentRunId,
                parentKernelRun,
                expectedRevision,
                nextParentRevision,
                nodeKey,
                link,
                maxOutstanding,
                transition.RunIdentity,
                transition.StateElement,
                transition.LoopIterations,
                runOriginJson,
                retainedMembers: [],
                draining: false,
                parentExecution,
                activations,
                routes,
                nowUtc,
                extraNotifications,
                cancellationToken,
                emissionContext);
        }

        Guid callId = DurableCoordinator.ChildCallId(transition.RunIdentity, nextParentRevision, nodeKey);
        JsonElement childInput = parentExecution.Bindings.Invoke(link.Input, [transition.StateElement]).Clone();
        if (childInput.ValueKind == JsonValueKind.Undefined)
        {
            throw new InvalidOperationException("The subworkflow input must be valid state for the pinned schema.");
        }

        bool parkedParent = await ParkKernelRunAtCompositionNodeInTxAsync(
            conn,
            tx,
            tenant,
            parentKernelRun,
            expectedRevision,
            nextParentRevision,
            nodeKey,
            callId,
            transition.StateJson,
            transition.LoopsJson,
            cancellationToken);
        if (!parkedParent)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        var spawned = await SpawnKernelChildRunInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            parentRunId,
            transition.RunIdentity,
            nextParentRevision,
            nodeKey,
            callId,
            waitId: null,
            itemKey: null,
            link.Workflow,
            childInput,
            runOriginJson,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionContext);
        if (!spawned.Applied)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        AppendNotifications(extraNotifications, spawned);
        return new KernelAppliedTransitionOutcome(true, spawned.FirstIntent, defaultPool, null, false, extraNotifications);
    }

    private static async Task<KernelAppliedTransitionOutcome> RegisterKernelFirstChildSetInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        Guid parentRunId,
        WorkflowKernel.Run parentKernelRun,
        int expectedParentRevision,
        int nextParentRevision,
        string nodeKey,
        SubworkflowDefinition link,
        int maxOutstanding,
        WorkflowRunIdentity parentIdentity,
        JsonElement parentState,
        ImmutableDictionary<string, int> parentLoops,
        string? runOriginJson,
        IReadOnlyList<KernelChildMemberRecord> retainedMembers,
        bool draining,
        DurableCoordinator.CoordinatorExecution parentExecution,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        List<KernelPoolNotification> extraNotifications,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        await LockChildOrderInTxAsync(conn, tx, parentRunId, cancellationToken);

        var selection = draining
            ? new ChildSelection<JsonElement>([], [.. retainedMembers.Select(m => m.Key)], retainedMembers.Count == 0)
            : ChildSelectionRules.Read(
                parentExecution.Bindings.Invoke(link.Input, [parentState]),
                retainedMembers.Select(m => m.Key),
                maxOutstanding);

        if (selection.Complete)
        {
            if (draining)
            {
                return await AdvanceKernelRollbackInTxAsync(
                    conn,
                    tx,
                    serviceSchema,
                    defaultPool,
                    tenant,
                    parentRunId,
                    parentKernelRun,
                    parentIdentity,
                    expectedParentRevision,
                    parentState,
                    parentLoops,
                    runOriginJson,
                    activations,
                    routes,
                    nowUtc,
                    cancellationToken);
            }

            string? afterSetTarget = parentExecution.Table.FindEdge(nodeKey, EdgeKind.Next)?.Target;
            var resolved = DurableCoordinator.ResolveKernelCursorStatic(
                parentExecution,
                afterSetTarget,
                parentState,
                parentLoops,
                stateAlreadyCloned: true);
            var afterSetTransition = DurableCoordinator.PlanResolvedKernelCursorStatic(
                parentExecution,
                routes,
                expectedParentRevision,
                parentIdentity,
                resolved.Node,
                resolved.State,
                resolved.Iterations,
                nowUtc,
                terminalEndNode: resolved.End);
            if (afterSetTransition is null)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            var advanced = await ApplyResolvedKernelTransitionInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                parentKernelRun,
                expectedParentRevision,
                Guid.Empty,
                Guid.Empty,
                runOriginJson,
                afterSetTransition,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
            AppendNotifications(extraNotifications, advanced);
            return advanced with { ExtraNotifications = extraNotifications };
        }

        Guid waitId = DurableCoordinator.ChildCallId(parentIdentity, nextParentRevision, nodeKey);
        var members = new List<KernelChildMemberRecord>(retainedMembers.Count + selection.Starts.Length);
        members.AddRange(retainedMembers);

        foreach (var start in selection.Starts)
        {
            Guid callId = ChildSelectionRules.Id(waitId, start.Key);
            members.Add(new KernelChildMemberRecord(start.Key, callId));
        }

        var eligibleKeys = selection.Eligible.ToHashSet(StringComparer.Ordinal);
        Guid[] eligibleCallIds = [.. members.Where(m => eligibleKeys.Contains(m.Key)).Select(m => m.CallId)];
        string membersJson = JsonSerializer.Serialize([.. members], DurableDefaultJsonContext.Default.KernelChildMemberRecordArray);

        bool parked = await ParkKernelRunAtCompositionNodeInTxAsync(
            conn,
            tx,
            tenant,
            parentKernelRun,
            expectedParentRevision,
            nextParentRevision,
            nodeKey,
            waitId,
            parentState.GetRawText(),
            parentLoops.IsEmpty
                ? "{}"
                : JsonSerializer.Serialize(parentLoops, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32),
            cancellationToken);
        if (!parked)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        await using (var waitCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_child_wait
                (wait_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version,
                 parent_scope, parent_generation, parent_node, parent_revision, members_json, eligible_ids, draining, opened_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12, $13, clock_timestamp())
            """,
            conn,
            tx))
        {
            waitCmd.Parameters.AddWithValue(waitId);
            waitCmd.Parameters.AddWithValue(serviceSchema);
            waitCmd.Parameters.AddWithValue(parentRunId);
            waitCmd.Parameters.AddWithValue(tenant);
            waitCmd.Parameters.AddWithValue(parentKernelRun.WorkflowName);
            waitCmd.Parameters.AddWithValue(parentKernelRun.WorkflowVersion);
            waitCmd.Parameters.AddWithValue(parentKernelRun.Scope);
            waitCmd.Parameters.AddWithValue(parentKernelRun.Generation);
            waitCmd.Parameters.AddWithValue(nodeKey);
            waitCmd.Parameters.AddWithValue(nextParentRevision);
            waitCmd.Parameters.AddWithValue(membersJson);
            waitCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = eligibleCallIds });
            waitCmd.Parameters.AddWithValue(draining);
            await waitCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        DispatchIntent? firstIntent = null;
        foreach (var start in selection.Starts)
        {
            Guid callId = ChildSelectionRules.Id(waitId, start.Key);
            var spawned = await SpawnKernelChildRunInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                parentRunId,
                parentIdentity,
                nextParentRevision,
                nodeKey,
                callId,
                waitId,
                start.Key,
                link.Workflow,
                start.Input.Clone(),
                runOriginJson,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
            if (!spawned.Applied)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            firstIntent ??= spawned.FirstIntent;
            AppendNotifications(extraNotifications, spawned);
        }

        if (retainedMembers.Count > 0 && eligibleCallIds.Length > 0)
        {
            var readyWinner = await TryAdvanceKernelFirstChildSetInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                parentRunId,
                waitId,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
            if (readyWinner is { Count: > 0 })
            {
                extraNotifications.AddRange(readyWinner);
            }
        }

        return new KernelAppliedTransitionOutcome(true, firstIntent, defaultPool, null, false, extraNotifications);
    }

    private static async Task<KernelAppliedTransitionOutcome> SpawnKernelChildRunInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        Guid parentRunId,
        WorkflowRunIdentity parentIdentity,
        int parentRevision,
        string parentNodeKey,
        Guid callId,
        Guid? waitId,
        string? itemKey,
        VersionedKey childWorkflowKey,
        JsonElement childInput,
        string? runOriginJson,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        string childScope = $"{DurableCoordinator.ChildScopePrefix}{callId:N}";
        var childIdentity = parentIdentity with
        {
            Scope = childScope,
            Generation = 1,
            Workflow = childWorkflowKey,
        };
        var childExecution = DurableCoordinator.CreateKernelExecutionStatic(
            activations,
            childIdentity,
            runOriginJson,
            nowUtc);
        if (childExecution is null)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        Guid childRunId = WorkflowRunDocument.Key(childIdentity);
        var childKernelRun = new WorkflowKernel.Run(
            childWorkflowKey.Name,
            childWorkflowKey.Version,
            childScope,
            childIdentity.ActivationId ?? string.Empty,
            childIdentity.GraphDigest,
            1);

        await using (var linkCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_child_link
                (call_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version,
                 parent_scope, parent_generation, parent_revision, parent_node, wait_id, item_key,
                 child_workflow_name, child_workflow_version, child_scope, child_generation, child_state_schema, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, 1, $16, clock_timestamp())
            """,
            conn,
            tx))
        {
            linkCmd.Parameters.AddWithValue(callId);
            linkCmd.Parameters.AddWithValue(serviceSchema);
            linkCmd.Parameters.AddWithValue(parentRunId);
            linkCmd.Parameters.AddWithValue(tenant);
            linkCmd.Parameters.AddWithValue(parentIdentity.Workflow.Name);
            linkCmd.Parameters.AddWithValue(parentIdentity.Workflow.Version);
            linkCmd.Parameters.AddWithValue(parentIdentity.Scope);
            linkCmd.Parameters.AddWithValue(parentIdentity.Generation);
            linkCmd.Parameters.AddWithValue(parentRevision);
            linkCmd.Parameters.AddWithValue(parentNodeKey);
            linkCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = waitId is { } wId ? wId : DBNull.Value });
            linkCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)itemKey ?? DBNull.Value });
            linkCmd.Parameters.AddWithValue(childWorkflowKey.Name);
            linkCmd.Parameters.AddWithValue(childWorkflowKey.Version);
            linkCmd.Parameters.AddWithValue(childScope);
            linkCmd.Parameters.AddWithValue(childExecution.Table.StateSchema);
            await linkCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        bool seeded = await SeedZeroRevisionKernelRunInTxAsync(
            conn,
            tx,
            serviceSchema,
            tenant,
            childKernelRun,
            childRunId,
            operationKey: null,
            runOriginJson,
            childInput.GetRawText(),
            "{}",
            cancellationToken);
        if (!seeded)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        var initialResolved = DurableCoordinator.ResolveKernelCursorStatic(
            childExecution,
            childExecution.Table.Entry,
            childInput,
            ImmutableDictionary<string, int>.Empty,
            stateAlreadyCloned: true);
        var childStartTransition = DurableCoordinator.PlanResolvedKernelCursorStatic(
            childExecution,
            routes,
            expectedRunRevision: 0,
            childIdentity,
            initialResolved.Node,
            initialResolved.State,
            initialResolved.Iterations,
            nowUtc,
            terminalEndNode: initialResolved.End,
            terminalChildCall: callId);
        if (childStartTransition is null)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        return await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            childKernelRun,
            expectedRevision: 0,
            sourceWorkId: Guid.Empty,
            sourceLeaseId: Guid.Empty,
            runOriginJson,
            childStartTransition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionContext);
    }

    internal static async Task<KernelAppliedTransitionOutcome> EnterKernelForkInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run parentKernelRun,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        if (transition.NextNode is not { } forkNodeKey)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        var parentExecution = DurableCoordinator.CreateKernelExecutionStatic(
            activations,
            transition.RunIdentity,
            runOriginJson,
            nowUtc);
        if (parentExecution is null)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        var forkPlan = DurableCoordinator.FindCachedFork(parentExecution.Table, forkNodeKey)
            ?? throw new InvalidOperationException("The fork does not have a compiled all-terminal join.");
        if (forkPlan.Arms.Length > 32)
        {
            throw new InvalidOperationException("A durable fork supports at most 32 declared arms.");
        }

        var armRecords = new KernelForkArmRecord[forkPlan.Arms.Length];
        var pendingArmTransitions = new List<(int Index, WorkflowRunIdentity ArmIdentity, WorkflowKernel.Run ArmKernelRun, DurableCoordinator.EmbeddedKernelTransition ArmTransition)>();
        for (int i = 0; i < forkPlan.Arms.Length; i++)
        {
            var armDef = forkPlan.Arms[i];
            var resolved = DurableCoordinator.ResolveKernelCursorStatic(
                parentExecution,
                armDef.Entry,
                transition.StateElement,
                transition.LoopIterations);
            string armLoopsJson = resolved.Iterations.IsEmpty
                ? "{}"
                : JsonSerializer.Serialize(resolved.Iterations, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32);
            if (resolved.Node is null || string.Equals(resolved.Node, forkPlan.Join, StringComparison.Ordinal))
            {
                armRecords[i] = new KernelForkArmRecord(
                    i,
                    armDef.Label,
                    resolved.State.GetRawText(),
                    armLoopsJson,
                    Node: resolved.Node,
                    Terminal: "succeeded",
                    EndNode: resolved.End);
            }
            else
            {
                armRecords[i] = new KernelForkArmRecord(
                    i,
                    armDef.Label,
                    resolved.State.GetRawText(),
                    armLoopsJson,
                    Node: resolved.Node,
                    Terminal: null,
                    EndNode: null);
                pendingArmTransitions.Add((i, default!, default!, default!));
            }
        }

        if (pendingArmTransitions.Count == 0)
        {
            var immArms = BuildForkArmStatesFromRecords(armRecords);
            var mergeFn = parentExecution.Table.Nodes[forkPlan.Join].Function!;
            JsonElement mergedState = DurableCoordinator.InvokeJoinMerge(
                parentExecution.Bindings,
                mergeFn,
                transition.StateElement,
                immArms);
            string? postJoinTarget = parentExecution.Table.FindEdge(forkPlan.Join, EdgeKind.Next)?.Target;
            var postJoinResolved = DurableCoordinator.ResolveKernelCursorStatic(
                parentExecution,
                postJoinTarget,
                mergedState,
                transition.LoopIterations,
                stateAlreadyCloned: true);
            var postJoinTransition = DurableCoordinator.PlanResolvedKernelCursorStatic(
                parentExecution,
                routes,
                expectedRevision,
                transition.RunIdentity,
                postJoinResolved.Node,
                postJoinResolved.State,
                postJoinResolved.Iterations,
                nowUtc,
                terminalEndNode: postJoinResolved.End);
            if (postJoinTransition is null)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            for (int armIdx = 0; armIdx < armRecords.Length; armIdx++)
            {
                if (armRecords[armIdx].EndNode is { } syncArmEnd &&
                    parentExecution.Table.Nodes.TryGetValue(syncArmEnd, out var syncEndDef) &&
                    syncEndDef.Emit is not null)
                {
                    using var syncArmDoc = JsonDocument.Parse(armRecords[armIdx].StateJson);
                    await StageKernelTerminalEmissionIfNeededInTxAsync(
                        conn,
                        tx,
                        serviceSchema,
                        transition.RunIdentity,
                        runOriginJson,
                        expectedRevision + 1,
                        syncArmDoc.RootElement.Clone(),
                        transition.LoopIterations,
                        syncArmEnd,
                        terminalApproval: null,
                        terminalApprovalGrant: null,
                        terminalDispatch: null,
                        terminalChildCall: null,
                        activations,
                        nowUtc,
                        emissionContext,
                        cancellationToken);
                }
            }

            return await ApplyResolvedKernelTransitionInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                parentKernelRun,
                expectedRevision,
                sourceWorkId,
                sourceLeaseId,
                runOriginJson,
                postJoinTransition,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
        }

        if (sourceWorkId != Guid.Empty)
        {
            int released = await ReleaseKernelSlotInTxAsync(conn, tx, tenant, sourceWorkId, sourceLeaseId, cancellationToken);
            if (released <= 0)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }
        }

        Guid? lockedParentId = await ReadAndLockParentRunIdInTxAsync(
            conn,
            tx,
            tenant,
            parentKernelRun,
            expectedRevision,
            cancellationToken);
        if (lockedParentId is not { } parentRunId)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        int nextParentRevision = checked(expectedRevision + 1);
        Guid barrierId = transition.PreparedInvocationId ?? Guid.CreateVersion7();

        bool parked = await ParkKernelRunAtCompositionNodeInTxAsync(
            conn,
            tx,
            tenant,
            parentKernelRun,
            expectedRevision,
            nextParentRevision,
            forkNodeKey,
            barrierId,
            transition.StateJson,
            transition.LoopsJson,
            cancellationToken);
        if (!parked)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        string armStatesJson = JsonSerializer.Serialize(armRecords, DurableDefaultJsonContext.Default.KernelForkArmRecordArray);
        await using (var barCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_join_barrier
                (barrier_id, service_schema, parent_run_id, tenant, workflow_name, workflow_version, scope, generation,
                 parent_revision, fork_node, join_node, seed_state, loop_iterations, total_arms, remaining_arms, arm_states, opened_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13::jsonb, $14, $15, $16::jsonb, clock_timestamp())
            """,
            conn,
            tx))
        {
            barCmd.Parameters.AddWithValue(barrierId);
            barCmd.Parameters.AddWithValue(serviceSchema);
            barCmd.Parameters.AddWithValue(parentRunId);
            barCmd.Parameters.AddWithValue(tenant);
            barCmd.Parameters.AddWithValue(parentKernelRun.WorkflowName);
            barCmd.Parameters.AddWithValue(parentKernelRun.WorkflowVersion);
            barCmd.Parameters.AddWithValue(parentKernelRun.Scope);
            barCmd.Parameters.AddWithValue(parentKernelRun.Generation);
            barCmd.Parameters.AddWithValue(nextParentRevision);
            barCmd.Parameters.AddWithValue(forkNodeKey);
            barCmd.Parameters.AddWithValue(forkPlan.Join);
            barCmd.Parameters.AddWithValue(transition.StateJson);
            barCmd.Parameters.AddWithValue(transition.LoopsJson);
            barCmd.Parameters.AddWithValue(forkPlan.Arms.Length);
            barCmd.Parameters.AddWithValue(pendingArmTransitions.Count);
            barCmd.Parameters.AddWithValue(armStatesJson);
            await barCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        var extraNotifications = new List<KernelPoolNotification>(pendingArmTransitions.Count);
        DispatchIntent? firstIntent = null;

        for (int syncIdx = 0; syncIdx < armRecords.Length; syncIdx++)
        {
            if (armRecords[syncIdx].Terminal is not null &&
                armRecords[syncIdx].EndNode is { } syncArmEnd &&
                parentExecution.Table.Nodes.TryGetValue(syncArmEnd, out var syncEndDef) &&
                syncEndDef.Emit is not null)
            {
                using var syncArmDoc = JsonDocument.Parse(armRecords[syncIdx].StateJson);
                await StageKernelTerminalEmissionIfNeededInTxAsync(
                    conn,
                    tx,
                    serviceSchema,
                    transition.RunIdentity,
                    runOriginJson,
                    nextParentRevision,
                    syncArmDoc.RootElement.Clone(),
                    transition.LoopIterations,
                    syncArmEnd,
                    terminalApproval: null,
                    terminalApprovalGrant: null,
                    terminalDispatch: null,
                    terminalChildCall: null,
                    activations,
                    nowUtc,
                    emissionContext,
                    cancellationToken);
            }
        }

        for (int p = 0; p < pendingArmTransitions.Count; p++)
        {
            int armIdx = pendingArmTransitions[p].Index;
            var armRec = armRecords[armIdx];
            string armScope = string.Create(
                CultureInfo.InvariantCulture,
                $"{parentKernelRun.Scope}{ForkScopeMarker}{barrierId:N}:{armIdx}");
            var armIdentity = transition.RunIdentity with
            {
                Scope = armScope,
                Generation = 1,
            };
            var armKernelRun = new WorkflowKernel.Run(
                parentKernelRun.WorkflowName,
                parentKernelRun.WorkflowVersion,
                armScope,
                parentKernelRun.DeploymentId,
                parentKernelRun.GraphDigest,
                1);
            Guid armRunId = WorkflowRunDocument.Key(armIdentity);

            bool armSeeded = await SeedZeroRevisionKernelRunInTxAsync(
                conn,
                tx,
                serviceSchema,
                tenant,
                armKernelRun,
                armRunId,
                operationKey: null,
                runOriginJson,
                armRec.StateJson,
                armRec.LoopsJson,
                cancellationToken);
            if (!armSeeded)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            using var armStateDoc = JsonDocument.Parse(armRec.StateJson);
            var armLoops = string.IsNullOrWhiteSpace(armRec.LoopsJson) || armRec.LoopsJson == "{}"
                ? ImmutableDictionary<string, int>.Empty
                : JsonSerializer.Deserialize(armRec.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                    ?? ImmutableDictionary<string, int>.Empty;
            var armExec = DurableCoordinator.CreateKernelExecutionStatic(
                activations,
                armIdentity,
                runOriginJson,
                nowUtc)!;
            var armStartTransition = DurableCoordinator.PlanResolvedKernelCursorStatic(
                armExec,
                routes,
                expectedRunRevision: 0,
                armIdentity,
                armRec.Node,
                armStateDoc.RootElement.Clone(),
                armLoops,
                nowUtc);
            if (armStartTransition is null)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            var armApplied = await ApplyResolvedKernelTransitionInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                armKernelRun,
                expectedRevision: 0,
                sourceWorkId: Guid.Empty,
                sourceLeaseId: Guid.Empty,
                runOriginJson,
                armStartTransition,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
            if (!armApplied.Applied)
            {
                return new KernelAppliedTransitionOutcome(false, null, null, null, false);
            }

            firstIntent ??= armApplied.FirstIntent;
            AppendNotifications(extraNotifications, armApplied);
        }

        return new KernelAppliedTransitionOutcome(true, firstIntent, defaultPool, null, false, extraNotifications);
    }

    internal static async Task OnKernelChildOrForkArmSettledAsync(
        EmbeddedWorkflowKernelService kernelService,
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run settledRun,
        string terminalStatus,
        string terminalStateJson,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        if (!IsCascadingChildOrForkArmScope(settledRun.Scope))
        {
            return;
        }

        var emissionCtx = kernelService.CreateEmissionContext();
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var notifications = await CascadeTerminalChildOrForkArmInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            settledRun,
            terminalStatus,
            terminalStateJson,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionCtx);
        await tx.CommitAsync(cancellationToken);
        await emissionCtx.FlushAllAsync();

        if (notifications.Count > 0)
        {
            NotifyKernelAfterTransitionCommit(
                kernelService,
                new KernelAppliedTransitionOutcome(true, null, null, null, false, notifications));
        }
    }

    internal static async Task<List<KernelPoolNotification>> CascadeTerminalChildOrForkArmInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run settledRun,
        string terminalStatus,
        string terminalStateJson,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        if (TryParseForkArmScope(settledRun.Scope, out _, out Guid barrierId, out int armIndex))
        {
            return await CascadeTerminalForkArmInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                barrierId,
                armIndex,
                terminalStatus,
                terminalStateJson,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
        }

        if (settledRun.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
            !settledRun.Scope.StartsWith(RerunChildScopePrefix, StringComparison.Ordinal))
        {
            return await CascadeTerminalChildInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                settledRun,
                terminalStatus,
                terminalStateJson,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
        }

        return [];
    }

    private static async Task<List<KernelPoolNotification>> CascadeTerminalChildInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run childRun,
        string terminalStatus,
        string terminalStateJson,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        var notifications = new List<KernelPoolNotification>();
        Guid callId;
        Guid parentRunId;
        string parentWfName;
        int parentWfVer;
        string parentScope;
        long parentGen;
        int parentRevAtCall;
        string parentNode;
        Guid? waitId;
        string? itemKey;
        string? existingTerminal;

        await using (var linkCmd = new NpgsqlCommand(
            """
            SELECT call_id, parent_run_id, parent_workflow_name, parent_workflow_version, parent_scope,
                   parent_generation, parent_revision, parent_node, wait_id, item_key, terminal_outcome
            FROM bifrost_server.workflow_child_link
            WHERE parent_tenant = $1
              AND child_workflow_name = $2
              AND child_workflow_version = $3
              AND child_scope = $4
              AND child_generation = $5
            FOR UPDATE
            """,
            conn,
            tx))
        {
            linkCmd.Parameters.AddWithValue(tenant);
            linkCmd.Parameters.AddWithValue(childRun.WorkflowName);
            linkCmd.Parameters.AddWithValue(childRun.WorkflowVersion);
            linkCmd.Parameters.AddWithValue(childRun.Scope);
            linkCmd.Parameters.AddWithValue(childRun.Generation);
            await using var reader = await linkCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return notifications;
            }

            callId = reader.GetGuid(0);
            parentRunId = reader.GetGuid(1);
            parentWfName = reader.GetString(2);
            parentWfVer = reader.GetInt32(3);
            parentScope = reader.GetString(4);
            parentGen = reader.GetInt64(5);
            parentRevAtCall = reader.GetInt32(6);
            parentNode = reader.GetString(7);
            waitId = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetGuid(8);
            itemKey = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9);
            existingTerminal = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10);
        }

        EdgeKind childOutcome = MapTerminalStatus(terminalStatus) ?? EdgeKind.Success;
        string outcomeName = childOutcome.ToString();

        if (existingTerminal is null)
        {
            long seq = 0;
            if (itemKey is not null)
            {
                await LockChildOrderInTxAsync(conn, tx, parentRunId, cancellationToken);
                await using var seqCmd = new NpgsqlCommand(
                    "SELECT COALESCE(MAX(terminal_sequence), 0) + 1 FROM bifrost_server.workflow_child_link WHERE parent_run_id = $1",
                    conn,
                    tx);
                seqCmd.Parameters.AddWithValue(parentRunId);
                seq = Convert.ToInt64(await seqCmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
            }

            await using var updCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_child_link
                SET terminal_outcome = $2,
                    terminal_state = $3::jsonb,
                    terminal_sequence = $4,
                    completed_at = clock_timestamp()
                WHERE call_id = $1
                """,
                conn,
                tx);
            updCmd.Parameters.AddWithValue(callId);
            updCmd.Parameters.AddWithValue(outcomeName);
            updCmd.Parameters.AddWithValue(terminalStateJson);
            updCmd.Parameters.AddWithValue(seq);
            await updCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        if (itemKey is not null)
        {
            var setNotifs = await TryAdvanceKernelFirstChildSetInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                parentRunId,
                waitId,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                emissionContext);
            if (setNotifs is { Count: > 0 })
            {
                notifications.AddRange(setNotifs);
            }

            return notifications;
        }

        var parentSnapshot = await TryLockWaitingParentRunInTxAsync(
            conn,
            tx,
            tenant,
            parentWfName,
            parentWfVer,
            parentScope,
            parentGen,
            parentNode,
            expectedCursorId: callId,
            cancellationToken);
        if (parentSnapshot is null)
        {
            return notifications;
        }

        var parentIdentity = new WorkflowRunIdentity(
            tenant,
            parentScope,
            parentGen,
            new VersionedKey(parentWfName, parentWfVer),
            parentSnapshot.Value.GraphDigest)
        {
            ActivationId = parentSnapshot.Value.DeploymentId,
        };
        var parentExec = DurableCoordinator.CreateKernelExecutionStatic(
            activations,
            parentIdentity,
            parentSnapshot.Value.OriginJson,
            nowUtc);
        if (parentExec is null ||
            !parentExec.Table.Nodes.TryGetValue(parentNode, out var pNodeDef) ||
            pNodeDef.Subworkflow is not { } subLink)
        {
            return notifications;
        }

        using var pStateDoc = JsonDocument.Parse(parentSnapshot.Value.StateJson);
        using var cStateDoc = JsonDocument.Parse(terminalStateJson);
        var pLoops = ParseLoopsJson(parentSnapshot.Value.LoopsJson);

        var parentKernelRun = new WorkflowKernel.Run(
            parentWfName,
            parentWfVer,
            parentScope,
            parentSnapshot.Value.DeploymentId,
            parentSnapshot.Value.GraphDigest,
            parentGen);

        DurableCoordinator.EmbeddedKernelTransition? nextParentTransition;
        if (childOutcome == EdgeKind.Success)
        {
            JsonElement folded = parentExec.Bindings.Invoke(
                subLink.Completion,
                [pStateDoc.RootElement, cStateDoc.RootElement]).Clone();
            string? afterTarget = parentExec.Table.FindEdge(parentNode, EdgeKind.Next)?.Target;
            var resolved = DurableCoordinator.ResolveKernelCursorStatic(
                parentExec,
                afterTarget,
                folded,
                pLoops,
                stateAlreadyCloned: true);
            nextParentTransition = DurableCoordinator.PlanResolvedKernelCursorStatic(
                parentExec,
                routes,
                parentSnapshot.Value.Revision,
                parentIdentity,
                resolved.Node,
                resolved.State,
                resolved.Iterations,
                nowUtc,
                terminalEndNode: resolved.End,
                terminalChildCall: callId);
        }
        else
        {
            string parentFailStatus = childOutcome == EdgeKind.Cancelled ? "Cancelled" : "Failed";
            if (childOutcome == EdgeKind.Failure &&
                await HasUncompensatedKernelLedgerEntriesInTxAsync(conn, tx, parentRunId, cancellationToken))
            {
                var unwound = await BeginAndAdvanceKernelRollbackInTxAsync(
                    conn,
                    tx,
                    serviceSchema,
                    defaultPool,
                    tenant,
                    parentRunId,
                    parentKernelRun,
                    parentIdentity,
                    parentSnapshot.Value.Revision,
                    pStateDoc.RootElement.Clone(),
                    pLoops,
                    parentSnapshot.Value.OriginJson,
                    Guid.CreateVersion7(),
                    actor: null,
                    reason: "subworkflow-failed",
                    finalOutcome: "Failed",
                    quiescingForkId: null,
                    activations,
                    routes,
                    nowUtc,
                    cancellationToken);
                AppendNotifications(notifications, unwound);
                return notifications;
            }

            nextParentTransition = DurableCoordinator.PlanResolvedKernelCursorStatic(
                parentExec,
                routes,
                parentSnapshot.Value.Revision,
                parentIdentity,
                nodeKey: null,
                pStateDoc.RootElement.Clone(),
                pLoops,
                nowUtc,
                terminalStatusWhenNull: parentFailStatus);
        }

        if (nextParentTransition is null)
        {
            return notifications;
        }

        var parentApplied = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            parentKernelRun,
            parentSnapshot.Value.Revision,
            Guid.Empty,
            Guid.Empty,
            parentSnapshot.Value.OriginJson,
            nextParentTransition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionContext);
        AppendNotifications(notifications, parentApplied);
        return notifications;
    }

    private static async Task<List<KernelPoolNotification>> TryAdvanceKernelFirstChildSetInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        Guid parentRunId,
        Guid? hintWaitId,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        var notifications = new List<KernelPoolNotification>();
        await LockChildOrderInTxAsync(conn, tx, parentRunId, cancellationToken);

        string tenant;
        string wfName;
        int wfVer;
        string scope;
        long gen;
        int parentRev;
        string? currentNode;
        string depId;
        string graphDigest;
        string? originJson;
        string? stagedJson;
        string stateJson;
        string loopsJson;

        await using (var pCmd = new NpgsqlCommand(
            """
            SELECT wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope, wr.generation, wr.revision,
                   wr.current_node, wr.deployment_id, wr.graph_digest, wr.run_origin::text, wr.staged_dispatch::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}')
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.run_id = $1
              AND wr.status = 'Waiting'
            FOR UPDATE OF wr
            """,
            conn,
            tx))
        {
            pCmd.Parameters.AddWithValue(parentRunId);
            await using var reader = await pCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return notifications;
            }

            tenant = reader.GetString(0);
            wfName = reader.GetString(1);
            wfVer = reader.GetInt32(2);
            scope = reader.GetString(3);
            gen = reader.GetInt64(4);
            parentRev = reader.GetInt32(5);
            currentNode = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
            depId = reader.GetString(7);
            graphDigest = reader.GetString(8);
            originJson = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9);
            stagedJson = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10);
            stateJson = reader.GetString(11);
            loopsJson = reader.GetString(12);
        }

        if (currentNode is null)
        {
            return notifications;
        }

        var staged = string.IsNullOrWhiteSpace(stagedJson)
            ? null
            : JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        Guid activeWaitId = staged?.CursorId ?? hintWaitId ?? Guid.Empty;
        if (activeWaitId == Guid.Empty)
        {
            return notifications;
        }

        string membersJson;
        Guid[] eligibleIds;
        bool draining;
        await using (var wCmd = new NpgsqlCommand(
            """
            SELECT members_json::text, eligible_ids, draining
            FROM bifrost_server.workflow_child_wait
            WHERE wait_id = $1
              AND parent_run_id = $2
              AND parent_revision = $3
              AND winner_call_id IS NULL
            FOR UPDATE
            """,
            conn,
            tx))
        {
            wCmd.Parameters.AddWithValue(activeWaitId);
            wCmd.Parameters.AddWithValue(parentRunId);
            wCmd.Parameters.AddWithValue(parentRev);
            await using var reader = await wCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return notifications;
            }

            membersJson = reader.GetString(0);
            eligibleIds = await reader.GetFieldValueAsync<Guid[]>(1, cancellationToken);
            draining = reader.GetBoolean(2);
        }

        if (eligibleIds.Length == 0)
        {
            return notifications;
        }

        Guid winnerCallId;
        string winnerKey;
        string winnerOutcomeText;
        string winnerStateJson;
        long winnerSeq;
        await using (var winCmd = new NpgsqlCommand(
            """
            SELECT call_id, item_key, terminal_outcome, terminal_state::text, terminal_sequence
            FROM bifrost_server.workflow_child_link
            WHERE parent_run_id = $1
              AND call_id = ANY($2::uuid[])
              AND terminal_outcome IS NOT NULL
              AND consumed_by_wait_id IS NULL
            ORDER BY terminal_sequence ASC, call_id ASC
            LIMIT 1
            FOR UPDATE
            """,
            conn,
            tx))
        {
            winCmd.Parameters.AddWithValue(parentRunId);
            winCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = eligibleIds });
            await using var reader = await winCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return notifications;
            }

            winnerCallId = reader.GetGuid(0);
            winnerKey = reader.GetString(1);
            winnerOutcomeText = reader.GetString(2);
            winnerStateJson = reader.GetString(3);
            winnerSeq = reader.GetInt64(4);
        }

        EdgeKind winnerOutcome = Enum.TryParse<EdgeKind>(winnerOutcomeText, out var parsedEdge)
            ? parsedEdge
            : EdgeKind.Success;

        var parentIdentity = new WorkflowRunIdentity(
            tenant,
            scope,
            gen,
            new VersionedKey(wfName, wfVer),
            graphDigest)
        {
            ActivationId = depId,
        };
        var parentExec = DurableCoordinator.CreateKernelExecutionStatic(
            activations,
            parentIdentity,
            originJson,
            nowUtc);
        if (parentExec is null ||
            !parentExec.Table.Nodes.TryGetValue(currentNode, out var nodeDef) ||
            nodeDef.Subworkflow is not { MaxOutstanding: { } maxOut } link)
        {
            return notifications;
        }

        var members = JsonSerializer.Deserialize(membersJson, DurableDefaultJsonContext.Default.KernelChildMemberRecordArray) ?? [];
        var remainingMembers = members.Where(m => m.CallId != winnerCallId).ToArray();

        using var pStateDoc = JsonDocument.Parse(stateJson);
        using var wStateDoc = JsonDocument.Parse(winnerStateJson);
        JsonElement nextState = draining
            ? pStateDoc.RootElement.Clone()
            : ChildSelectionRules.Fold(
                parentExec.Bindings,
                link,
                pStateDoc.RootElement,
                new(winnerKey, winnerCallId, winnerOutcome, wStateDoc.RootElement)).Clone();

        const string firstChildAdvSavepoint = "bf_first_child_adv";
        await tx.SaveAsync(firstChildAdvSavepoint, cancellationToken);
        KernelAppliedTransitionOutcome refillOutcome;
        try
        {
            await using (var consumeCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_child_link
                SET consumed_by_wait_id = $2
                WHERE call_id = $1
                """,
                conn,
                tx))
            {
                consumeCmd.Parameters.AddWithValue(winnerCallId);
                consumeCmd.Parameters.AddWithValue(activeWaitId);
                await consumeCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            var parentKernelRun = new WorkflowKernel.Run(wfName, wfVer, scope, depId, graphDigest, gen);
            int nextParentRev = checked(parentRev + 1);
            refillOutcome = await RegisterKernelFirstChildSetInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                parentRunId,
                parentKernelRun,
                parentRev,
                nextParentRev,
                currentNode,
                link,
                maxOut,
                parentIdentity,
                nextState,
                ParseLoopsJson(loopsJson),
                originJson,
                remainingMembers,
                draining,
                parentExec,
                activations,
                routes,
                nowUtc,
                notifications,
                cancellationToken,
                emissionContext);
            if (!refillOutcome.Applied)
            {
                await tx.RollbackAsync(firstChildAdvSavepoint, CancellationToken.None);
                await tx.ReleaseAsync(firstChildAdvSavepoint, CancellationToken.None);
                return notifications;
            }

            Guid? successorCursorId = await ReadParentStagedCursorIdInTxAsync(conn, tx, parentRunId, cancellationToken);
            await using (var resolveWaitCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_child_wait
                SET winner_call_id = $2,
                    winner_sequence = $3,
                    winner_outcome = $4,
                    successor_cursor_id = $5,
                    resolved_at = clock_timestamp()
                WHERE wait_id = $1
                """,
                conn,
                tx))
            {
                resolveWaitCmd.Parameters.AddWithValue(activeWaitId);
                resolveWaitCmd.Parameters.AddWithValue(winnerCallId);
                resolveWaitCmd.Parameters.AddWithValue(winnerSeq);
                resolveWaitCmd.Parameters.AddWithValue(winnerOutcome.ToString());
                resolveWaitCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = successorCursorId is { } sCid ? sCid : DBNull.Value });
                await resolveWaitCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            await tx.ReleaseAsync(firstChildAdvSavepoint, CancellationToken.None);
        }
        catch (Exception primary) when (tx.Connection is not null)
        {
            try
            {
                await tx.RollbackAsync(firstChildAdvSavepoint, CancellationToken.None);
                await tx.ReleaseAsync(firstChildAdvSavepoint, CancellationToken.None);
            }
            catch (Exception cleanup)
            {
                throw new AggregateException(primary, cleanup);
            }

            throw;
        }

        AppendNotifications(notifications, refillOutcome);
        return notifications;
    }

    private static async Task<List<KernelPoolNotification>> CascadeTerminalForkArmInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        Guid barrierId,
        int armIndex,
        string armTerminalStatus,
        string armStateJson,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        KernelEmissionContext? emissionContext = null)
    {
        var notifications = new List<KernelPoolNotification>();
        Guid parentRunId;
        string wfName;
        int wfVer;
        string parentScope;
        long parentGen;
        int parentRevAtFork;
        string forkNode;
        string joinNode;
        string seedStateJson;
        string loopsJson;
        int remainingArms;
        string armStatesJson;
        bool quiescing;
        string? failedReason;
        bool alreadyJoined;

        await using (var peekBarrier = new NpgsqlCommand(
            """
            SELECT workflow_name, workflow_version, scope, joined
            FROM bifrost_server.workflow_join_barrier
            WHERE barrier_id = $1
              AND tenant = $2
            """,
            conn,
            tx))
        {
            peekBarrier.Parameters.AddWithValue(barrierId);
            peekBarrier.Parameters.AddWithValue(tenant);
            await using var peekReader = await peekBarrier.ExecuteReaderAsync(cancellationToken);
            if (!await peekReader.ReadAsync(cancellationToken) || peekReader.GetBoolean(3))
            {
                return notifications;
            }

            wfName = peekReader.GetString(0);
            wfVer = peekReader.GetInt32(1);
            parentScope = peekReader.GetString(2);
        }

        await using (var preLockParent = new NpgsqlCommand(
            """
            SELECT run_id
            FROM bifrost_server.workflow_run
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope >= $4
              AND scope <= $4
            ORDER BY tenant COLLATE "C", workflow_name COLLATE "C", workflow_version, scope COLLATE "C"
            LIMIT 1
            FOR UPDATE
            """,
            conn,
            tx))
        {
            preLockParent.Parameters.AddWithValue(tenant);
            preLockParent.Parameters.AddWithValue(wfName);
            preLockParent.Parameters.AddWithValue(wfVer);
            preLockParent.Parameters.AddWithValue(parentScope);
            _ = await preLockParent.ExecuteScalarAsync(cancellationToken);
        }

        await using (var lockBarrier = new NpgsqlCommand(
            """
            SELECT parent_run_id, workflow_name, workflow_version, scope, generation, parent_revision,
                   fork_node, join_node, seed_state::text, loop_iterations::text, remaining_arms,
                   arm_states::text, quiescing, failed_reason, joined
            FROM bifrost_server.workflow_join_barrier
            WHERE barrier_id = $1
              AND tenant = $2
            FOR UPDATE
            """,
            conn,
            tx))
        {
            lockBarrier.Parameters.AddWithValue(barrierId);
            lockBarrier.Parameters.AddWithValue(tenant);
            await using var reader = await lockBarrier.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return notifications;
            }

            parentRunId = reader.GetGuid(0);
            wfName = reader.GetString(1);
            wfVer = reader.GetInt32(2);
            parentScope = reader.GetString(3);
            parentGen = reader.GetInt64(4);
            parentRevAtFork = reader.GetInt32(5);
            forkNode = reader.GetString(6);
            joinNode = reader.GetString(7);
            seedStateJson = reader.GetString(8);
            loopsJson = reader.GetString(9);
            remainingArms = reader.GetInt32(10);
            armStatesJson = reader.GetString(11);
            quiescing = reader.GetBoolean(12);
            failedReason = await reader.IsDBNullAsync(13, cancellationToken) ? null : reader.GetString(13);
            alreadyJoined = reader.GetBoolean(14);
        }

        if (alreadyJoined)
        {
            return notifications;
        }

        var arms = JsonSerializer.Deserialize(armStatesJson, DurableDefaultJsonContext.Default.KernelForkArmRecordArray) ?? [];
        if (armIndex < 0 || armIndex >= arms.Length || arms[armIndex].Terminal is not null)
        {
            return notifications;
        }

        EdgeKind armOutcomeEdge = MapTerminalStatus(armTerminalStatus) ?? EdgeKind.Success;
        string armOutcomeLabel = DurableCoordinator.OutcomeName(armOutcomeEdge);
        arms[armIndex] = arms[armIndex] with
        {
            StateJson = armStateJson,
            Node = null,
            Terminal = armOutcomeLabel,
        };
        int newRemaining = Math.Max(0, remainingArms - 1);

        if (!quiescing &&
            armOutcomeEdge == EdgeKind.Failure &&
            await HasUncompensatedKernelLedgerEntriesInTxAsync(conn, tx, parentRunId, cancellationToken))
        {
            quiescing = true;
            failedReason ??= "unhandled-fork-arm-failure";
        }

        string updatedArmsJson = JsonSerializer.Serialize(arms, DurableDefaultJsonContext.Default.KernelForkArmRecordArray);
        bool joinNow = newRemaining == 0;

        await using (var updBarrier = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_join_barrier
            SET remaining_arms = $2,
                arm_states = $3::jsonb,
                quiescing = $4,
                failed_reason = $5,
                joined = $6,
                joined_at = CASE WHEN $6 THEN clock_timestamp() ELSE joined_at END
            WHERE barrier_id = $1
            """,
            conn,
            tx))
        {
            updBarrier.Parameters.AddWithValue(barrierId);
            updBarrier.Parameters.AddWithValue(newRemaining);
            updBarrier.Parameters.AddWithValue(updatedArmsJson);
            updBarrier.Parameters.AddWithValue(quiescing);
            updBarrier.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)failedReason ?? DBNull.Value });
            updBarrier.Parameters.AddWithValue(joinNow);
            await updBarrier.ExecuteNonQueryAsync(cancellationToken);
        }

        if (!joinNow)
        {
            return notifications;
        }

        var parentSnap = await TryLockWaitingParentRunInTxAsync(
            conn,
            tx,
            tenant,
            wfName,
            wfVer,
            parentScope,
            parentGen,
            forkNode,
            expectedCursorId: barrierId,
            cancellationToken);
        if (parentSnap is null)
        {
            return notifications;
        }

        var parentIdentity = new WorkflowRunIdentity(
            tenant,
            parentScope,
            parentGen,
            new VersionedKey(wfName, wfVer),
            parentSnap.Value.GraphDigest)
        {
            ActivationId = parentSnap.Value.DeploymentId,
        };
        var parentKernelRun = new WorkflowKernel.Run(
            wfName,
            wfVer,
            parentScope,
            parentSnap.Value.DeploymentId,
            parentSnap.Value.GraphDigest,
            parentGen);
        using var seedDoc = JsonDocument.Parse(seedStateJson);
        var pLoops = ParseLoopsJson(loopsJson);

        if (quiescing || await HasActiveKernelRollbackInTxAsync(conn, tx, parentRunId, cancellationToken))
        {
            var unwound = await BeginAndAdvanceKernelRollbackInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                parentRunId,
                parentKernelRun,
                parentIdentity,
                parentSnap.Value.Revision,
                seedDoc.RootElement.Clone(),
                pLoops,
                parentSnap.Value.OriginJson,
                Guid.CreateVersion7(),
                actor: null,
                reason: failedReason ?? "fork-quiesced-rollback",
                finalOutcome: quiescing && failedReason is not null ? "Failed" : "Cancelled",
                quiescingForkId: null,
                activations,
                routes,
                nowUtc,
                cancellationToken);
            AppendNotifications(notifications, unwound);
            return notifications;
        }

        var parentExec = DurableCoordinator.CreateKernelExecutionStatic(
            activations,
            parentIdentity,
            parentSnap.Value.OriginJson,
            nowUtc);
        if (parentExec is null)
        {
            return notifications;
        }

        var immArms = BuildForkArmStatesFromRecords(arms);
        var mergeFn = parentExec.Table.Nodes[joinNode].Function!;
        JsonElement mergedState = DurableCoordinator.InvokeJoinMerge(
            parentExec.Bindings,
            mergeFn,
            seedDoc.RootElement,
            immArms);
        string? afterJoinTarget = parentExec.Table.FindEdge(joinNode, EdgeKind.Next)?.Target;
        var resolvedAfterJoin = DurableCoordinator.ResolveKernelCursorStatic(
            parentExec,
            afterJoinTarget,
            mergedState,
            pLoops,
            stateAlreadyCloned: true);
        var afterJoinTransition = DurableCoordinator.PlanResolvedKernelCursorStatic(
            parentExec,
            routes,
            parentSnap.Value.Revision,
            parentIdentity,
            resolvedAfterJoin.Node,
            resolvedAfterJoin.State,
            resolvedAfterJoin.Iterations,
            nowUtc,
            terminalEndNode: resolvedAfterJoin.End);
        if (afterJoinTransition is null)
        {
            return notifications;
        }

        var appliedJoin = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            parentKernelRun,
            parentSnap.Value.Revision,
            Guid.Empty,
            Guid.Empty,
            parentSnap.Value.OriginJson,
            afterJoinTransition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            emissionContext);
        AppendNotifications(notifications, appliedJoin);
        return notifications;
    }

    internal static async Task<WorkflowChildSelection?> TryReadKernelChildSelectionAsync(
        NpgsqlConnection conn,
        string serviceSchema,
        WorkflowRunIdentity parent,
        Guid? occurrence,
        CancellationToken cancellationToken)
    {
        await using var regCmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_child_wait') IS NOT NULL", conn);
        if (await regCmd.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return null;
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        Guid parentRunId;
        Guid? activeCursorId = null;
        await using (var pCmd = new NpgsqlCommand(
            """
            SELECT run_id, deployment_id, graph_digest, staged_dispatch::text
            FROM bifrost_server.workflow_run
            WHERE service_schema = $1
              AND tenant = $2
              AND workflow_name = $3
              AND workflow_version = $4
              AND scope = $5
              AND generation = $6
            """,
            conn,
            tx))
        {
            pCmd.Parameters.AddWithValue(serviceSchema);
            pCmd.Parameters.AddWithValue(parent.Tenant);
            pCmd.Parameters.AddWithValue(parent.Workflow.Name);
            pCmd.Parameters.AddWithValue(parent.Workflow.Version);
            pCmd.Parameters.AddWithValue(parent.Scope);
            pCmd.Parameters.AddWithValue(parent.Generation);
            await using var reader = await pCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            parentRunId = reader.GetGuid(0);
            string depId = reader.GetString(1);
            string digest = reader.GetString(2);
            if (!string.Equals(parent.ActivationId, depId, StringComparison.Ordinal) ||
                !string.Equals(parent.GraphDigest, digest, StringComparison.Ordinal))
            {
                return null;
            }

            string? stagedJson = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            if (!string.IsNullOrWhiteSpace(stagedJson))
            {
                activeCursorId = JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)?.CursorId;
            }
        }

        Guid targetWaitId = occurrence ?? activeCursorId ?? Guid.Empty;
        if (targetWaitId == Guid.Empty)
        {
            return null;
        }

        string nodeKey;
        long rev;
        string membersJson;
        Guid[] eligibleIds;
        Guid? winner;
        Guid? successor;
        await using (var wCmd = new NpgsqlCommand(
            """
            SELECT parent_node, parent_revision, members_json::text, eligible_ids, winner_call_id, successor_cursor_id
            FROM bifrost_server.workflow_child_wait
            WHERE wait_id = $1 AND parent_run_id = $2
            """,
            conn,
            tx))
        {
            wCmd.Parameters.AddWithValue(targetWaitId);
            wCmd.Parameters.AddWithValue(parentRunId);
            await using var reader = await wCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            nodeKey = reader.GetString(0);
            rev = reader.GetInt32(1);
            membersJson = reader.GetString(2);
            eligibleIds = await reader.GetFieldValueAsync<Guid[]>(3, cancellationToken);
            winner = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
            successor = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetGuid(5);
        }

        var members = JsonSerializer.Deserialize(membersJson, DurableDefaultJsonContext.Default.KernelChildMemberRecordArray) ?? [];
        Guid[] memberCallIds = [.. members.Select(m => m.CallId)];
        var terminals = new Dictionary<Guid, (long? Seq, EdgeKind? Outcome)>();
        if (memberCallIds.Length > 0)
        {
            await using var lCmd = new NpgsqlCommand(
                """
                SELECT call_id, terminal_sequence, terminal_outcome
                FROM bifrost_server.workflow_child_link
                WHERE parent_run_id = $1
                  AND call_id = ANY($2::uuid[])
                  AND terminal_outcome IS NOT NULL
                """,
                conn,
                tx);
            lCmd.Parameters.AddWithValue(parentRunId);
            lCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = memberCallIds });
            await using var reader = await lCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                Guid cid = reader.GetGuid(0);
                long seq = reader.GetInt64(1);
                string outStr = reader.GetString(2);
                EdgeKind? parsedOut = Enum.TryParse<EdgeKind>(outStr, out var ek) ? ek : null;
                terminals[cid] = (seq > 0 ? seq : null, parsedOut);
            }
        }

        var eligibleSet = eligibleIds.ToHashSet();
        var children = ImmutableArray.CreateBuilder<WorkflowChildStatus>(members.Length);
        foreach (var member in members)
        {
            terminals.TryGetValue(member.CallId, out var term);
            children.Add(new WorkflowChildStatus(
                member.Key,
                member.CallId,
                eligibleSet.Contains(member.CallId),
                term.Seq,
                term.Outcome));
        }

        await tx.CommitAsync(cancellationToken);
        return new WorkflowChildSelection(targetWaitId, nodeKey, rev, children.MoveToImmutable(), winner, successor);
    }

    internal static async Task RecordKernelCompensableVisitSuccessAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        IDurableCompensationEvidence? compensationEvidence,
        WorkflowRunIdentity stepRunIdentity,
        string nodeKey,
        Guid invocationId,
        Guid workId,
        Guid effectGuid,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);

        string effectId = effectGuid.ToString("N");
        var notice = new OutcomeNotification(new DispatchAddress(stepRunIdentity.Tenant, stepRunIdentity.Scope, stepRunIdentity.Generation, invocationId), workId, 1);
        if (compensationEvidence is ScopedCompensationEvidenceProvider scopedEvidence)
        {
            var (registered, verified) = await scopedEvidence.ResolveAndFindAsync(tx, notice, cancellationToken);
            if (registered)
            {
                if (string.IsNullOrWhiteSpace(verified))
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }

                effectId = verified;
            }
        }
        else if (compensationEvidence is not null)
        {
            string? verified = await compensationEvidence.FindAppliedEffectAsync(tx, notice, cancellationToken);
            if (string.IsNullOrWhiteSpace(verified))
            {
                await tx.RollbackAsync(cancellationToken);
                return;
            }

            effectId = verified;
        }

        string ownerScope = stepRunIdentity.Scope;
        long ownerGen = stepRunIdentity.Generation;
        Guid? forkId = null;
        int? armIdx = null;

        if (TryParseForkArmScope(stepRunIdentity.Scope, out string parsedParentScope, out Guid parsedBarrierId, out int parsedArmIndex))
        {
            ownerScope = parsedParentScope;
            forkId = parsedBarrierId;
            armIdx = parsedArmIndex;
        }

        Guid? ownerRunId;
        await using (var ownerCmd = new NpgsqlCommand(
            """
            SELECT run_id, generation
            FROM bifrost_server.workflow_run
            WHERE service_schema = $1
              AND tenant = $2
              AND workflow_name = $3
              AND workflow_version = $4
              AND scope = $5
            FOR UPDATE
            """,
            conn,
            tx))
        {
            ownerCmd.Parameters.AddWithValue(serviceSchema);
            ownerCmd.Parameters.AddWithValue(stepRunIdentity.Tenant);
            ownerCmd.Parameters.AddWithValue(stepRunIdentity.Workflow.Name);
            ownerCmd.Parameters.AddWithValue(stepRunIdentity.Workflow.Version);
            ownerCmd.Parameters.AddWithValue(ownerScope);
            await using var reader = await ownerCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                await tx.RollbackAsync(cancellationToken);
                return;
            }

            ownerRunId = reader.GetGuid(0);
            ownerGen = reader.GetInt64(1);
        }

        await using var insCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_compensation_ledger
                (run_id, step_ord, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                 node_key, invocation_id, work_id, outcome_revision, effect_id, fork_id, arm_index, rolled_back, recorded_at)
            VALUES (
                $1,
                COALESCE((SELECT MAX(step_ord) FROM bifrost_server.workflow_compensation_ledger WHERE run_id = $1), 0) + 1,
                $2, $3, $4, $5, $6, $7, $8, $9, $10, 1, $11, $12, $13, false, clock_timestamp())
            ON CONFLICT (run_id, invocation_id) DO NOTHING
            """,
            conn,
            tx);
        insCmd.Parameters.AddWithValue(ownerRunId.Value);
        insCmd.Parameters.AddWithValue(serviceSchema);
        insCmd.Parameters.AddWithValue(stepRunIdentity.Tenant);
        insCmd.Parameters.AddWithValue(stepRunIdentity.Workflow.Name);
        insCmd.Parameters.AddWithValue(stepRunIdentity.Workflow.Version);
        insCmd.Parameters.AddWithValue(ownerScope);
        insCmd.Parameters.AddWithValue(ownerGen);
        insCmd.Parameters.AddWithValue(nodeKey);
        insCmd.Parameters.AddWithValue(invocationId);
        insCmd.Parameters.AddWithValue(workId);
        insCmd.Parameters.AddWithValue(effectId);
        insCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = forkId is { } f ? f : DBNull.Value });
        insCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = armIdx is { } ai ? ai : DBNull.Value });
        await insCmd.ExecuteNonQueryAsync(cancellationToken);

        await tx.CommitAsync(cancellationToken);
    }

    internal static async Task<bool> TryStartUnhandledKernelFailureRollbackAsync(
        EmbeddedWorkflowKernelService kernelService,
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run kernelRun,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        WorkflowRunIdentity runIdentity,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? runOriginJson,
        string? failureReason,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        if (TryParseForkArmScope(kernelRun.Scope, out _, out _, out _))
        {
            return false;
        }

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);

        Guid? lockedId = await ReadAndLockParentRunIdInTxAsync(conn, tx, tenant, kernelRun, expectedRevision, cancellationToken);
        if (lockedId is not { } runId ||
            !await HasUncompensatedKernelLedgerEntriesInTxAsync(conn, tx, runId, cancellationToken))
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        int released = await ReleaseKernelSlotInTxAsync(conn, tx, tenant, sourceWorkId, sourceLeaseId, cancellationToken);
        if (released <= 0)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        var unwound = await BeginAndAdvanceKernelRollbackInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            runId,
            kernelRun,
            runIdentity,
            expectedRevision,
            currentState,
            currentLoops,
            runOriginJson,
            Guid.CreateVersion7(),
            actor: null,
            reason: failureReason ?? "unhandled-step-failure",
            finalOutcome: "Failed",
            quiescingForkId: null,
            activations,
            routes,
            nowUtc,
            cancellationToken);
        if (!unwound.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        await tx.CommitAsync(cancellationToken);
        NotifyKernelAfterTransitionCommit(kernelService, unwound);
        return true;
    }

    internal static async Task<bool> CompleteKernelCompensationStepAsync(
        EmbeddedWorkflowKernelService kernelService,
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run kernelRun,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        AllocationOutcome outcome,
        DurableTypedResult? typedResult,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);

        Guid? lockedId = await ReadAndLockParentRunIdInTxAsync(conn, tx, tenant, kernelRun, expectedRevision, cancellationToken);
        if (lockedId is not { } runId)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        int released = await ReleaseKernelSlotInTxAsync(conn, tx, tenant, sourceWorkId, sourceLeaseId, cancellationToken);
        if (released <= 0)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        string originJson = JsonSerializer.Serialize(
            new EmbeddedKernelRunOrigin(
                payload.Inputs.CapturedAt,
                payload.Inputs.FactsJson,
                payload.IngressActor,
                payload.WorkClass is { } wc ? (int)wc : null),
            DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var execution = DurableCoordinator.CreateKernelExecutionStatic(
            activations,
            payload.RunIdentity,
            originJson,
            nowUtc);
        if (execution is null ||
            !execution.Table.Nodes.TryGetValue(payload.Intent.Node, out var nodeDef) ||
            nodeDef.Compensation?.Dispatch is not { } compDispatch)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        if (outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            JsonElement nextState = compDispatch.OnSuccess is { } reducer && typedResult is not null
                ? execution.Bindings.Invoke(reducer, [payload.State, typedResult.Value]).Clone()
                : payload.State.Clone();

            await using (var markCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_compensation_ledger
                SET rolled_back = true,
                    rolled_back_at = clock_timestamp()
                WHERE run_id = $1 AND step_ord = $2
                """,
                conn,
                tx))
            {
                markCmd.Parameters.AddWithValue(runId);
                markCmd.Parameters.AddWithValue(compStaged.CompensationStepOrd!.Value);
                await markCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            var unwound = await AdvanceKernelRollbackInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                runId,
                kernelRun,
                payload.RunIdentity,
                expectedRevision,
                nextState,
                payload.LoopIterations,
                originJson,
                activations,
                routes,
                nowUtc,
                cancellationToken);
            if (!unwound.Applied)
            {
                await tx.RollbackAsync(cancellationToken);
                return false;
            }

            await tx.CommitAsync(cancellationToken);
            NotifyKernelAfterTransitionCommit(kernelService, unwound);
            return true;
        }

        int currentAttempt = compStaged.CompensationAttempt ?? 1;
        int maxCompAttempts = compDispatch.Retry?.MaxAttempts ?? 1;
        if (outcome.Kind == AllocationOutcomeKind.Failed && currentAttempt < maxCompAttempts)
        {
            var retried = await AdvanceKernelRollbackInTxAsync(
                conn,
                tx,
                serviceSchema,
                defaultPool,
                tenant,
                runId,
                kernelRun,
                payload.RunIdentity,
                expectedRevision,
                payload.State,
                payload.LoopIterations,
                originJson,
                activations,
                routes,
                nowUtc,
                cancellationToken,
                nextAttemptOverride: currentAttempt + 1,
                retryDelayOverride: compDispatch.Retry?.Delay);
            if (!retried.Applied)
            {
                await tx.RollbackAsync(cancellationToken);
                return false;
            }

            await tx.CommitAsync(cancellationToken);
            NotifyKernelAfterTransitionCommit(kernelService, retried);
            return true;
        }

        string failedStatus = outcome.Kind == AllocationOutcomeKind.ReviewRequired ? "ReviewRequired" : "Failed";
        string failedStagedJson = JsonSerializer.Serialize(
            compStaged with
            {
                CompensationStepOrd = outcome.Kind == AllocationOutcomeKind.ReviewRequired ? compStaged.CompensationStepOrd : null,
                RollbackCompleted = false,
            },
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        var failTransition = new DurableCoordinator.EmbeddedKernelTransition(
            expectedRevision,
            payload.RunIdentity,
            payload.Inputs,
            payload.IngressActor,
            payload.WorkClass,
            failedStatus,
            payload.State,
            payload.LoopIterations,
            nextCursorId: null,
            nextIntent: null,
            deterministicRunId: null,
            originJson: null,
            customStagedJson: failedStagedJson);

        var appliedFail = await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            kernelRun,
            expectedRevision,
            Guid.Empty,
            Guid.Empty,
            originJson,
            failTransition,
            activations,
            routes,
            nowUtc,
            cancellationToken);
        if (!appliedFail.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        await tx.CommitAsync(cancellationToken);
        NotifyKernelAfterTransitionCommit(kernelService, appliedFail);
        return true;
    }

    internal static async Task<DurableCompensationResult?> TryCancelAndCompensateKernelRunAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        IDurableCompensationEvidence? compensationEvidence,
        WorkflowRunIdentity run,
        DurableCompensationRequest request,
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
        var notice = request.Proof;
        var address = notice.Address;

        Guid compId = DurableCoordinator.CompensationIdentity("visit", address.Tenant, address.InvocationId);
        Guid decDocId = DurableCoordinator.CompensationIdentity("decision", address.Tenant, request.DecisionId);

        await using (var decCheck = new NpgsqlCommand(
            "SELECT compensation_id FROM bifrost_server.workflow_compensation_receipt WHERE service_schema = $1 AND decision_doc_id = $2",
            conn,
            tx))
        {
            decCheck.Parameters.AddWithValue(serviceSchema);
            decCheck.Parameters.AddWithValue(decDocId);
            if (await decCheck.ExecuteScalarAsync(cancellationToken) is Guid existingForDec && existingForDec != compId)
            {
                await tx.RollbackAsync(cancellationToken);
                return new DurableCompensationResult(false, Reason: "The decision already names another compensation.");
            }
        }

        await using (var existingCmd = new NpgsqlCommand(
            """
            SELECT decision_id, tenant, workflow_name, workflow_version, scope, generation,
                   invocation_id, work_id, proof_revision, effect_id, compensation_key, actor,
                   result_state::text, recorded_at
            FROM bifrost_server.workflow_compensation_receipt
            WHERE compensation_id = $1
            """,
            conn,
            tx))
        {
            existingCmd.Parameters.AddWithValue(compId);
            await using var reader = await existingCmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                Guid savedDecId = reader.GetGuid(0);
                string savedTenant = reader.GetString(1);
                string savedWf = reader.GetString(2);
                int savedVer = reader.GetInt32(3);
                string savedScope = reader.GetString(4);
                long savedGen = reader.GetInt64(5);
                Guid savedInv = reader.GetGuid(6);
                Guid savedWork = reader.GetGuid(7);
                long savedProofRev = reader.GetInt64(8);
                string savedEffect = reader.GetString(9);
                string savedCompKey = reader.GetString(10);
                string savedActor = reader.GetString(11);
                string savedStateText = reader.GetString(12);
                DateTimeOffset savedAt = await reader.GetFieldValueAsync<DateTimeOffset>(13, cancellationToken);
                await reader.CloseAsync();

                var savedNotice = new OutcomeNotification(new DispatchAddress(savedTenant, savedScope, savedGen, savedInv), savedWork, savedProofRev);
                using var stDoc = JsonDocument.Parse(savedStateText);
                var savedDoc = new WorkflowCompensationDocument(
                    compId,
                    savedDecId,
                    run,
                    savedNotice,
                    savedEffect,
                    savedCompKey,
                    savedActor,
                    stDoc.RootElement.Clone(),
                    savedAt);
                await tx.RollbackAsync(cancellationToken);
                return savedTenant == run.Tenant &&
                    savedWf == run.Workflow.Name &&
                    savedVer == run.Workflow.Version &&
                    savedScope == run.Scope &&
                    savedGen == run.Generation &&
                    savedNotice == notice &&
                    (savedDecId != request.DecisionId || savedActor == request.Actor)
                        ? new DurableCompensationResult(false, savedDoc)
                        : new DurableCompensationResult(false, Reason: "The saved compensation has different evidence.");
            }
        }

        Guid runId;
        int currentRev;
        string status;
        string depId;
        string graphDigest;
        string? originJson;
        string stateJson;
        string loopsJson;
        await using (var rCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.revision, wr.status, wr.deployment_id, wr.graph_digest, wr.run_origin::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}')
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.service_schema = $1
              AND wr.tenant = $2
              AND wr.workflow_name = $3
              AND wr.workflow_version = $4
              AND wr.scope = $5
              AND wr.generation = $6
            FOR UPDATE OF wr
            """,
            conn,
            tx))
        {
            rCmd.Parameters.AddWithValue(serviceSchema);
            rCmd.Parameters.AddWithValue(run.Tenant);
            rCmd.Parameters.AddWithValue(run.Workflow.Name);
            rCmd.Parameters.AddWithValue(run.Workflow.Version);
            rCmd.Parameters.AddWithValue(run.Scope);
            rCmd.Parameters.AddWithValue(run.Generation);
            await using var reader = await rCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                await reader.CloseAsync();
                await tx.RollbackAsync(cancellationToken);
                return null;
            }

            runId = reader.GetGuid(0);
            currentRev = reader.GetInt32(1);
            status = reader.GetString(2);
            depId = reader.GetString(3);
            graphDigest = reader.GetString(4);
            originJson = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
            stateJson = reader.GetString(6);
            loopsJson = reader.GetString(7);
        }

        if (compensationEvidence is null ||
            run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
            status != "Succeeded")
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableCompensationResult(false, Reason: "The original committed effect could not be established.");
        }

        string? ledgerNode = null;
        await using (var ledCmd = new NpgsqlCommand(
            """
            SELECT node_key
            FROM bifrost_server.workflow_compensation_ledger
            WHERE run_id = $1 AND invocation_id = $2 AND work_id = $3 AND NOT rolled_back
            ORDER BY step_ord DESC
            LIMIT 1
            """,
            conn,
            tx))
        {
            ledCmd.Parameters.AddWithValue(runId);
            ledCmd.Parameters.AddWithValue(address.InvocationId);
            ledCmd.Parameters.AddWithValue(notice.WorkId);
            ledgerNode = await ledCmd.ExecuteScalarAsync(cancellationToken) as string;
        }

        string? verifiedEffect = await compensationEvidence.FindAppliedEffectAsync(tx, notice, cancellationToken);
        var pinnedRun = run with { ActivationId = depId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, originJson, transactions.Clock.GetUtcNow());
        if (ledgerNode is null ||
            string.IsNullOrWhiteSpace(verifiedEffect) ||
            execution is null ||
            execution.Table.FindCompensation(ledgerNode, new CompensationContext(address.InvocationId.ToString("N"), verifiedEffect))
                is not { Function: { } compFn } compensation)
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableCompensationResult(false, Reason: "No authored compensation has verified applied effect evidence.");
        }

        using var st = JsonDocument.Parse(stateJson);
        var ctxJson = JsonSerializer.SerializeToElement(
            new CompensationContext(compensation.Invocation, compensation.Effect),
            DurableWebJsonContext.Default.CompensationContext);
        JsonElement compState = execution.Bindings.Invoke(compFn, [st.RootElement, ctxJson]).Clone();
        if (compState.ValueKind == JsonValueKind.Undefined)
        {
            throw new InvalidOperationException("The compensation requires a valid workflow state result.");
        }

        DateTimeOffset recordedAt = transactions.Clock.GetUtcNow();
        await using (var insRec = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_compensation_receipt
                (compensation_id, decision_doc_id, decision_id, service_schema, tenant, workflow_name, workflow_version,
                 scope, generation, invocation_id, work_id, proof_revision, effect_id, compensation_key, actor, result_state, recorded_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16::jsonb, $17)
            """,
            conn,
            tx))
        {
            insRec.Parameters.AddWithValue(compId);
            insRec.Parameters.AddWithValue(decDocId);
            insRec.Parameters.AddWithValue(request.DecisionId);
            insRec.Parameters.AddWithValue(serviceSchema);
            insRec.Parameters.AddWithValue(run.Tenant);
            insRec.Parameters.AddWithValue(run.Workflow.Name);
            insRec.Parameters.AddWithValue(run.Workflow.Version);
            insRec.Parameters.AddWithValue(run.Scope);
            insRec.Parameters.AddWithValue(run.Generation);
            insRec.Parameters.AddWithValue(address.InvocationId);
            insRec.Parameters.AddWithValue(notice.WorkId);
            insRec.Parameters.AddWithValue(notice.Revision);
            insRec.Parameters.AddWithValue(verifiedEffect);
            insRec.Parameters.AddWithValue(compensation.Compensation);
            insRec.Parameters.AddWithValue(request.Actor);
            insRec.Parameters.AddWithValue(compState.GetRawText());
            insRec.Parameters.AddWithValue(recordedAt);
            await insRec.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var updRun = new NpgsqlCommand(
            """
            WITH upd AS (
                UPDATE bifrost_server.workflow_run
                SET revision = $2 + 1,
                    status = 'Cancelled',
                    current_node = NULL,
                    current_effect_scope = NULL,
                    updated_at = $4
                WHERE run_id = $1 AND revision = $2
                RETURNING run_id
            )
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT upd.run_id, $2 + 1, $5, NULL, NULL, $3::jsonb, $6::jsonb, '{"c":"00000000-0000-0000-0000-000000000000","ts":"Cancelled"}'::jsonb, $4
            FROM upd
            """,
            conn,
            tx))
        {
            updRun.Parameters.AddWithValue(runId);
            updRun.Parameters.AddWithValue(currentRev);
            updRun.Parameters.AddWithValue(compState.GetRawText());
            updRun.Parameters.AddWithValue(recordedAt);
            updRun.Parameters.AddWithValue(run.Generation);
            updRun.Parameters.AddWithValue(loopsJson);
            await updRun.ExecuteNonQueryAsync(cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
        var savedReceipt = new WorkflowCompensationDocument(
            compId,
            request.DecisionId,
            pinnedRun,
            notice,
            verifiedEffect,
            compensation.Compensation,
            request.Actor,
            compState,
            recordedAt);
        return new DurableCompensationResult(true, savedReceipt);
    }

    internal static async Task<DurableRollbackResult?> TryRollbackKernelWorkflowAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        DurableRollbackRequest request,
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
        Guid runId;
        int currentRev;
        string status;
        string? currentNode;
        Guid? activeWorkId;
        Guid? activeLeaseId;
        DateTimeOffset? leaseExpiresAt;
        string depId;
        string graphDigest;
        string? originJson;
        string? stagedJson;
        string stateJson;
        string loopsJson;

        await using (var rCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.revision, wr.status, wr.current_node, wr.active_work_id, wr.lease_id, wr.lease_expires_at,
                   wr.deployment_id, wr.graph_digest, wr.run_origin::text, wr.staged_dispatch::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}')
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.service_schema = $1
              AND wr.tenant = $2
              AND wr.workflow_name = $3
              AND wr.workflow_version = $4
              AND wr.scope = $5
              AND wr.generation = $6
            FOR UPDATE OF wr
            """,
            conn,
            tx))
        {
            rCmd.Parameters.AddWithValue(serviceSchema);
            rCmd.Parameters.AddWithValue(run.Tenant);
            rCmd.Parameters.AddWithValue(run.Workflow.Name);
            rCmd.Parameters.AddWithValue(run.Workflow.Version);
            rCmd.Parameters.AddWithValue(run.Scope);
            rCmd.Parameters.AddWithValue(run.Generation);
            await using var reader = await rCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                await reader.CloseAsync();
                await tx.RollbackAsync(cancellationToken);
                return null;
            }

            runId = reader.GetGuid(0);
            currentRev = reader.GetInt32(1);
            status = reader.GetString(2);
            currentNode = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            activeWorkId = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
            activeLeaseId = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetGuid(5);
            leaseExpiresAt = await reader.IsDBNullAsync(6, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken);
            depId = reader.GetString(7);
            graphDigest = reader.GetString(8);
            originJson = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9);
            stagedJson = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10);
            stateJson = reader.GetString(11);
            loopsJson = reader.GetString(12);
        }

        if (run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
            !run.Scope.StartsWith(RerunChildScopePrefix, StringComparison.Ordinal))
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableRollbackResult(false, Reason: "Child workflow generations are owned by their parent run.");
        }

        var existingRb = await TryReadKernelRollbackStateInTxAsync(conn, tx, runId, cancellationToken);
        if (existingRb is not null)
        {
            await tx.RollbackAsync(cancellationToken);
            return existingRb.RollbackId == request.DecisionId &&
                existingRb.Actor == request.Actor &&
                existingRb.Reason == request.Reason
                    ? new DurableRollbackResult(false, existingRb)
                    : new DurableRollbackResult(false, existingRb, Reason: "A rollback is already recorded for this workflow generation.");
        }

        if (!await HasUncompensatedKernelLedgerEntriesInTxAsync(conn, tx, runId, cancellationToken))
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableRollbackResult(false, Reason: "The workflow has no completed compensable visits to roll back.");
        }

        if (status == "ReviewRequired")
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableRollbackResult(false, Reason: "The active forward visit cannot be rolled back while awaiting operator review.");
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        if (status == "Running" && activeWorkId is not null && activeLeaseId is not null && leaseExpiresAt is { } exp && exp > nowUtc)
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableRollbackResult(false, Reason: "The active forward visit is claimed and has not yet reached a terminal boundary.");
        }

        if (status == "Running")
        {
            if (activeWorkId is { } wId && activeLeaseId is { } lId)
            {
                _ = await ReleaseKernelSlotInTxAsync(conn, tx, run.Tenant, wId, lId, cancellationToken);
            }

            await using var delQ = new NpgsqlCommand(
                "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4",
                conn,
                tx);
            delQ.Parameters.AddWithValue(run.Tenant);
            delQ.Parameters.AddWithValue(run.Workflow.Name);
            delQ.Parameters.AddWithValue(run.Workflow.Version);
            delQ.Parameters.AddWithValue(run.Scope);
            await delQ.ExecuteNonQueryAsync(cancellationToken);
        }

        var pinnedRun = run with { ActivationId = depId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, originJson, nowUtc);
        if (execution is null)
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableRollbackResult(false, Reason: "The workflow activation is unavailable.");
        }

        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, depId, graphDigest, run.Generation);
        using var stDoc = JsonDocument.Parse(stateJson);
        var pLoops = ParseLoopsJson(loopsJson);

        if (status == "Waiting" && currentNode is not null && execution.Table.Nodes.TryGetValue(currentNode, out var curDef))
        {
            var staged = string.IsNullOrWhiteSpace(stagedJson)
                ? null
                : JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
            if (curDef.Kind == NodeKind.Fork && staged?.CursorId is { } forkId)
            {
                await using var qForkCmd = new NpgsqlCommand(
                    "UPDATE bifrost_server.workflow_join_barrier SET quiescing = true WHERE barrier_id = $1 AND NOT joined RETURNING remaining_arms",
                    conn,
                    tx);
                qForkCmd.Parameters.AddWithValue(forkId);
                if (await qForkCmd.ExecuteScalarAsync(cancellationToken) is int rem && rem > 0)
                {
                    await UpsertKernelRollbackRowInTxAsync(
                        conn,
                        tx,
                        serviceSchema,
                        runId,
                        pinnedRun,
                        request.DecisionId,
                        request.Actor,
                        request.Reason,
                        "Cancelled",
                        quiescingForkId: forkId,
                        activeStepOrd: null,
                        activeCompInv: null,
                        activeAttempt: 0,
                        completed: false,
                        cancellationToken);
                    var rbQuiesce = new WorkflowRollbackState(request.DecisionId, request.Reason, request.Actor, EdgeKind.Cancelled, forkId);
                    await tx.CommitAsync(cancellationToken);
                    return new DurableRollbackResult(true, rbQuiesce);
                }
            }
        }

        var unwound = await BeginAndAdvanceKernelRollbackInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            run.Tenant,
            runId,
            kernelRun,
            pinnedRun,
            currentRev,
            stDoc.RootElement.Clone(),
            pLoops,
            originJson,
            request.DecisionId,
            request.Actor,
            request.Reason,
            "Cancelled",
            quiescingForkId: null,
            activations,
            routes,
            nowUtc,
            cancellationToken);
        if (!unwound.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableRollbackResult(false, Reason: "Unable to advance workflow rollback.");
        }

        var finalRb = await TryReadKernelRollbackStateInTxAsync(conn, tx, runId, cancellationToken);
        await tx.CommitAsync(cancellationToken);
        NotifyKernelAfterTransitionCommit(transactions, unwound);
        return new DurableRollbackResult(true, finalRb, unwound.FirstIntent);
    }

    private static async Task<KernelAppliedTransitionOutcome> BeginAndAdvanceKernelRollbackInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        Guid runId,
        WorkflowKernel.Run kernelRun,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? originJson,
        Guid rollbackId,
        string? actor,
        string reason,
        string finalOutcome,
        Guid? quiescingForkId,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        await UpsertKernelRollbackRowInTxAsync(
            conn,
            tx,
            serviceSchema,
            runId,
            runIdentity,
            rollbackId,
            actor,
            reason,
            finalOutcome,
            quiescingForkId,
            activeStepOrd: null,
            activeCompInv: null,
            activeAttempt: 0,
            completed: false,
            cancellationToken);

        return await AdvanceKernelRollbackInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            runId,
            kernelRun,
            runIdentity,
            expectedRevision,
            currentState,
            currentLoops,
            originJson,
            activations,
            routes,
            nowUtc,
            cancellationToken);
    }

    private static async Task<KernelAppliedTransitionOutcome> AdvanceKernelRollbackInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string defaultPool,
        string tenant,
        Guid runId,
        WorkflowKernel.Run kernelRun,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? originJson,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        int nextAttemptOverride = 1,
        TimeSpan? retryDelayOverride = null)
    {
        var rbRow = await ReadKernelRollbackRowInTxAsync(conn, tx, runId, cancellationToken);
        if (rbRow is null)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, runIdentity, originJson, nowUtc);
        if (execution is null)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, false);
        }

        JsonElement state = currentState;
        var pendingEntries = new List<(long StepOrd, string NodeKey, Guid InvocationId, string EffectId)>(64);
        while (true)
        {
            pendingEntries.Clear();
            await using (var listCmd = new NpgsqlCommand(
                """
                SELECT step_ord, node_key, invocation_id, effect_id
                FROM bifrost_server.workflow_compensation_ledger
                WHERE run_id = $1 AND NOT rolled_back
                ORDER BY step_ord DESC
                LIMIT 64
                FOR UPDATE
                """,
                conn,
                tx))
            {
                listCmd.Parameters.AddWithValue(runId);
                await using var reader = await listCmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    pendingEntries.Add((
                        reader.GetInt64(0),
                        reader.GetString(1),
                        reader.GetGuid(2),
                        reader.GetString(3)));
                }
            }

            if (pendingEntries.Count == 0)
            {
                break;
            }

            foreach (var entry in pendingEntries)
            {
                var compContext = new CompensationContext(
                    entry.InvocationId.ToString("N"),
                    entry.EffectId,
                    rbRow.Value.RollbackId,
                    entry.StepOrd,
                    entry.NodeKey);
                var compDef = execution.Table.FindCompensation(entry.NodeKey, compContext)
                    ?? throw new InvalidOperationException($"Node '{entry.NodeKey}' no longer declares its recorded compensation.");

                if (compDef.Dispatch is not null)
                {
                    int attempt = nextAttemptOverride;
                    Guid cursorId = Guid.CreateVersion7();
                    DateTimeOffset deadline = nowUtc.AddHours(1);
                    var compIntent = execution.Planner.PrepareCompensation(
                        runIdentity,
                        entry.NodeKey,
                        cursorId,
                        state,
                        compContext,
                        deadline,
                        attempt);
                    string compPool = routes?.Find(runIdentity.GraphDigest, compIntent.Job)?.Pool ?? defaultPool;
                    DateTimeOffset? retryWakeAt = retryDelayOverride is { Ticks: > 0 } delay
                        ? nowUtc + delay
                        : null;

                    string compStagedJson = JsonSerializer.Serialize(
                        new EmbeddedKernelStagedDispatch(
                            cursorId,
                            compIntent.InvocationId,
                            compIntent.OperationKey,
                            deadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                            WakeAtUtc: retryWakeAt?.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                            RollbackId: rbRow.Value.RollbackId,
                            CompensationStepOrd: entry.StepOrd,
                            CompensationOriginalInvocationId: entry.InvocationId,
                            CompensationEffectId: entry.EffectId,
                            CompensationKey: compDef.Compensation,
                            CompensationAttempt: attempt,
                            RollbackFinalOutcome: rbRow.Value.FinalOutcome,
                            RollbackActor: rbRow.Value.Actor,
                            RollbackReason: rbRow.Value.Reason,
                            RollbackCompleted: false),
                        DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

                    await UpdateKernelRollbackActiveStepInTxAsync(
                        conn,
                        tx,
                        runId,
                        entry.StepOrd,
                        compIntent.InvocationId,
                        attempt,
                        completed: false,
                        cancellationToken);

                    if (retryWakeAt is { } dueRetry)
                    {
                        var backoffTransition = new DurableCoordinator.EmbeddedKernelTransition(
                            expectedRevision,
                            runIdentity,
                            execution.Inputs,
                            execution.IngressActor,
                            execution.WorkClass,
                            "Running",
                            state,
                            currentLoops,
                            cursorId,
                            compIntent,
                            deterministicRunId: null,
                            originJson: null,
                            targetPool: compPool,
                            customStagedJson: compStagedJson);
                        var appliedCompRetry = await ApplyResolvedKernelTransitionInTxAsync(
                            conn,
                            tx,
                            serviceSchema,
                            defaultPool,
                            tenant,
                            kernelRun,
                            expectedRevision,
                            Guid.Empty,
                            Guid.Empty,
                            originJson,
                            backoffTransition,
                            activations,
                            routes,
                            nowUtc,
                            cancellationToken,
                            allowFromSucceededRollback: true);
                        if (appliedCompRetry.Applied)
                        {
                            await using var setNotBefore = new NpgsqlCommand(
                                """
                                UPDATE bifrost_server.workflow_queue
                                SET not_before = $5, queue_kind = 1
                                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                                """,
                                conn,
                                tx);
                            setNotBefore.Parameters.AddWithValue(tenant);
                            setNotBefore.Parameters.AddWithValue(kernelRun.WorkflowName);
                            setNotBefore.Parameters.AddWithValue(kernelRun.WorkflowVersion);
                            setNotBefore.Parameters.AddWithValue(kernelRun.Scope);
                            setNotBefore.Parameters.AddWithValue(dueRetry);
                            await setNotBefore.ExecuteNonQueryAsync(cancellationToken);
                            return new KernelAppliedTransitionOutcome(true, compIntent, compPool, dueRetry, false, appliedCompRetry.ExtraNotifications);
                        }

                        return appliedCompRetry;
                    }

                    var compTransition = new DurableCoordinator.EmbeddedKernelTransition(
                        expectedRevision,
                        runIdentity,
                        execution.Inputs,
                        execution.IngressActor,
                        execution.WorkClass,
                        "Running",
                        state,
                        currentLoops,
                        cursorId,
                        compIntent,
                        deterministicRunId: null,
                        originJson: null,
                        targetPool: compPool,
                        customStagedJson: compStagedJson);
                    return await ApplyResolvedKernelTransitionInTxAsync(
                        conn,
                        tx,
                        serviceSchema,
                        defaultPool,
                        tenant,
                        kernelRun,
                        expectedRevision,
                        Guid.Empty,
                        Guid.Empty,
                        originJson,
                        compTransition,
                        activations,
                        routes,
                        nowUtc,
                        cancellationToken,
                        allowFromSucceededRollback: true);
                }

                var syncFn = compDef.Function
                    ?? throw new InvalidOperationException($"Node '{entry.NodeKey}' declares neither a synchronous nor an asynchronous compensation.");
                var ctxElem = JsonSerializer.SerializeToElement(compContext, DurableWebJsonContext.Default.CompensationContext);
                JsonElement reduced = execution.Bindings.Invoke(syncFn, [state, ctxElem]).Clone();
                if (reduced.ValueKind == JsonValueKind.Undefined)
                {
                    throw new InvalidOperationException("The compensation binding did not return a valid workflow state.");
                }

                state = reduced;
                await using (var markSyncCmd = new NpgsqlCommand(
                    """
                    UPDATE bifrost_server.workflow_compensation_ledger
                    SET rolled_back = true,
                        rolled_back_at = clock_timestamp()
                    WHERE run_id = $1 AND step_ord = $2
                    """,
                    conn,
                    tx))
                {
                    markSyncCmd.Parameters.AddWithValue(runId);
                    markSyncCmd.Parameters.AddWithValue(entry.StepOrd);
                    await markSyncCmd.ExecuteNonQueryAsync(cancellationToken);
                }

                nextAttemptOverride = 1;
                retryDelayOverride = null;
            }
        }

        await UpdateKernelRollbackActiveStepInTxAsync(
            conn,
            tx,
            runId,
            activeStepOrd: null,
            activeCompInv: null,
            activeAttempt: 0,
            completed: true,
            cancellationToken);

        string settledRbStagedJson = JsonSerializer.Serialize(
            new EmbeddedKernelStagedDispatch(
                Guid.Empty,
                RollbackId: rbRow.Value.RollbackId,
                RollbackFinalOutcome: rbRow.Value.FinalOutcome,
                RollbackActor: rbRow.Value.Actor,
                RollbackReason: rbRow.Value.Reason,
                RollbackCompleted: true),
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

        var terminalRbTransition = new DurableCoordinator.EmbeddedKernelTransition(
            expectedRevision,
            runIdentity,
            execution.Inputs,
            execution.IngressActor,
            execution.WorkClass,
            rbRow.Value.FinalOutcome,
            state,
            currentLoops,
            nextCursorId: null,
            nextIntent: null,
            deterministicRunId: null,
            originJson: null,
            customStagedJson: settledRbStagedJson);
        return await ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            serviceSchema,
            defaultPool,
            tenant,
            kernelRun,
            expectedRevision,
            Guid.Empty,
            Guid.Empty,
            originJson,
            terminalRbTransition,
            activations,
            routes,
            nowUtc,
            cancellationToken,
            allowFromSucceededRollback: true);
    }

    internal static async Task<WorkflowWorkRerunResult> IssueKernelWorkRerunInTxAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes routes,
        WorkflowTransactionContext context,
        RemoteJobPrincipal principal,
        WorkflowWorkRerun request,
        IWorkflowWorkRerunAccess access,
        IWorkerEffectPlan? effects,
        WorkflowEffectJournal? journal,
        CancellationToken cancellationToken)
    {
        var conn = context.Transaction.Connection!;
        var tx = context.Transaction;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        var address = request.Parent;

        var kernelWork = await TryResolveKernelWorkByWorkIdAsync(
            transactions.DataSource,
            serviceSchema,
            address.Tenant,
            request.ParentWorkId,
            cancellationToken);
        if (kernelWork is null)
        {
            await using var priorMatchCmd = new NpgsqlCommand(
                """
                SELECT 1
                FROM bifrost_server.workflow_work_rerun
                WHERE parent_work_id = $1
                  AND service_schema = $2
                  AND tenant = $3
                  AND scope = $4
                  AND generation = $5
                  AND parent_invocation_id = $6
                """,
                conn,
                tx);
            priorMatchCmd.Parameters.AddWithValue(request.ParentWorkId);
            priorMatchCmd.Parameters.AddWithValue(serviceSchema);
            priorMatchCmd.Parameters.AddWithValue(address.Tenant);
            priorMatchCmd.Parameters.AddWithValue(address.Scope);
            priorMatchCmd.Parameters.AddWithValue(address.Generation);
            priorMatchCmd.Parameters.AddWithValue(address.InvocationId);
            if (await priorMatchCmd.ExecuteScalarAsync(cancellationToken) is not null)
            {
                var byInv = await TryResolveKernelWorkByInvocationIdAsync(
                    transactions.DataSource,
                    serviceSchema,
                    address.Tenant,
                    address.InvocationId,
                    cancellationToken);
                if (byInv is not null)
                {
                    kernelWork = byInv with { WorkId = request.ParentWorkId };
                }
            }
        }

        if (kernelWork is null ||
            kernelWork.RunRow.Scope != address.Scope ||
            kernelWork.RunRow.Generation != address.Generation ||
            kernelWork.InvocationId != address.InvocationId ||
            DurableCoordinator.ReconstructKernelIntentStatic(activations, kernelWork) is not { } originalIntent ||
            !await access.AllowsAsync(principal, originalIntent, request, cancellationToken))
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.NotFound);
        }

        await using (var decCollisionCmd = new NpgsqlCommand(
            "SELECT parent_work_id FROM bifrost_server.workflow_work_rerun WHERE tenant = $1 AND decision_id = $2",
            conn,
            tx))
        {
            decCollisionCmd.Parameters.AddWithValue(address.Tenant);
            decCollisionCmd.Parameters.AddWithValue(request.DecisionId);
            if (await decCollisionCmd.ExecuteScalarAsync(cancellationToken) is Guid otherParent &&
                otherParent != request.ParentWorkId)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }
        }

        await using (var priorCmd = new NpgsqlCommand(
            """
            SELECT decision_id, expected_work_revision, actor, reason, root_work_id, child_scope,
                   child_invocation_id, child_work_id, parent_outcome_revision, external_case_id,
                   external_case_revision, issued_at
            FROM bifrost_server.workflow_work_rerun
            WHERE parent_work_id = $1
            """,
            conn,
            tx))
        {
            priorCmd.Parameters.AddWithValue(request.ParentWorkId);
            await using var reader = await priorCmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                Guid savedDecId = reader.GetGuid(0);
                long savedExpRev = reader.GetInt64(1);
                string savedActor = reader.GetString(2);
                string savedReason = reader.GetString(3);
                Guid rootWorkId = reader.GetGuid(4);
                string childScope = reader.GetString(5);
                Guid childInvId = reader.GetGuid(6);
                Guid priorChildWorkId = reader.GetGuid(7);
                long parentOutRev = reader.GetInt64(8);
                Guid? extCase = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
                long? extRev = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetInt64(10);
                DateTimeOffset issuedAt = await reader.GetFieldValueAsync<DateTimeOffset>(11, cancellationToken);
                await reader.CloseAsync();

                bool sameExt = request.ExternalEffect is null
                    ? extCase is null
                    : extCase == request.ExternalEffect.CaseId && extRev == request.ExternalEffect.Revision;
                if (savedDecId == request.DecisionId &&
                    savedExpRev == request.ExpectedWorkRevision &&
                    savedActor == principal.ActorId &&
                    savedReason == request.Reason &&
                    sameExt)
                {
                    var replayReceipt = new WorkflowWorkRerunReceipt(
                        new WorkflowWorkLineage(request.ParentWorkId, rootWorkId),
                        new DispatchAddress(address.Tenant, childScope, childScope == address.Scope ? address.Generation : 1, childInvId),
                        new AllocationReceipt(childInvId, priorChildWorkId, issuedAt),
                        parentOutRev);
                    return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Existing, replayReceipt);
                }

                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }
        }

        if (request.ExpectedWorkRevision != 1)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
        }

        var row = kernelWork.RunRow;
        if (originalIntent.Executable is null ||
            activations.Find(row.ActivationId) is not { } activation ||
            !activation.Manifest.Workers.Contains(originalIntent.Executable) ||
            routes.Find(row.GraphDigest, originalIntent.Job) is not { } route)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        if (originalIntent.AdmissionDeadline <= nowUtc)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.DeadlineElapsed);
        }

        bool isCancelled = kernelWork.TerminalOutcome == AllocationOutcomeKind.Cancelled &&
            (row.Status is "Cancelled" or "Stopped");
        bool isReview = row.Status == "ReviewRequired" &&
            !string.IsNullOrEmpty(kernelWork.StepNode);

        if (!isCancelled && !isReview)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        Guid inheritedEffectId = kernelWork.StepStaged?.InheritedEffectId
            ?? (Guid.TryParseExact(kernelWork.StepEffectScope ?? row.CurrentEffectScope, "N", out var parsedEff) ? parsedEff : kernelWork.InvocationId);
        WorkflowEffectTransfer? transfer = null;

        if (isCancelled)
        {
            if (request.ExternalEffect is not null ||
                kernelWork.StepStaged?.EffectTransfer is not null ||
                kernelWork.Attempt > 0 ||
                row.StopDecisionId is null ||
                TryParseForkArmScope(row.Scope, out _, out _, out _) ||
                row.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
                await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken, unclaimed: true))
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
            }
        }
        else
        {
            if (effects is null || journal is null)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
            }

            using var inputDoc = JsonDocument.Parse(originalIntent.InputBytes.AsMemory());
            var isoReq = new IsolatedWorkerRequest(
                Guid.CreateVersion7(),
                address,
                inheritedEffectId,
                row.ActivationId,
                originalIntent.Executable,
                originalIntent.InputSchema,
                originalIntent.ResultSchema,
                inputDoc.RootElement.Clone(),
                nowUtc.AddMinutes(5),
                SpendLimit: 1)
            {
                WorkId = request.ParentWorkId,
                OperationKey = originalIntent.OperationKey,
            };
            var manifest = effects.Describe(isoReq);

            if (request.ExternalEffect is { } reviewed)
            {
                var priorTransfer = kernelWork.StepStaged?.EffectTransfer;
                if (manifest is not { Count: 1 } ||
                    manifest.Single().Key.OccurrenceId != inheritedEffectId ||
                    (priorTransfer is not null && (priorTransfer.CaseId != reviewed.CaseId || priorTransfer.Intent != manifest.Single())))
                {
                    return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
                }

                transfer = await journal.VerifyTransferAsync(
                    context,
                    priorTransfer?.Original ?? address,
                    priorTransfer?.OriginalWorkId ?? request.ParentWorkId,
                    reviewed,
                    manifest.Single(),
                    cancellationToken);
                if (transfer is null)
                {
                    return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
                }
            }
            else if (kernelWork.StepStaged?.EffectTransfer is not null ||
                manifest is not { Count: 0 } ||
                await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken))
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
            }
        }

        Guid rootWork = request.ParentWorkId;
        await using (var rootLookup = new NpgsqlCommand(
            "SELECT root_work_id FROM bifrost_server.workflow_work_rerun WHERE child_work_id = $1 LIMIT 1",
            conn,
            tx))
        {
            rootLookup.Parameters.AddWithValue(request.ParentWorkId);
            if (await rootLookup.ExecuteScalarAsync(cancellationToken) is Guid foundRoot)
            {
                rootWork = foundRoot;
            }
        }

        Guid childInvocationId = Guid.CreateVersion7();
        Guid childWorkId = childInvocationId;
        Guid childCursorId = Guid.CreateVersion7();
        bool forkNewRun = isCancelled;
        string targetScope = forkNewRun ? $"{RerunChildScopePrefix}{childInvocationId:N}" : row.Scope;
        long targetGen = forkNewRun ? 1 : row.Generation;

        var targetRunIdentity = originalIntent.Run with { Scope = targetScope, Generation = targetGen };
        var replacementIntent = originalIntent with
        {
            Run = targetRunIdentity,
            InvocationId = childInvocationId,
            CursorId = childCursorId,
            OperationKey = childInvocationId.ToString("N"),
        };

        string stagedJson = JsonSerializer.Serialize(
            new EmbeddedKernelStagedDispatch(
                childCursorId,
                childInvocationId,
                replacementIntent.OperationKey,
                replacementIntent.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                InheritedEffectId: inheritedEffectId,
                EffectTransfer: transfer),
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        string effectScope = inheritedEffectId.ToString("N");
        string originJson = row.Origin is not null
            ? JsonSerializer.Serialize(row.Origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin)
            : string.Empty;

        if (forkNewRun)
        {
            var forkedKernelRun = new WorkflowKernel.Run(
                row.WorkflowName,
                row.WorkflowVersion,
                targetScope,
                row.ActivationId,
                row.GraphDigest,
                1);
            Guid forkedRunId = WorkflowRunDocument.Key(targetRunIdentity);
            bool seeded = await SeedZeroRevisionKernelRunInTxAsync(
                conn,
                tx,
                serviceSchema,
                address.Tenant,
                forkedKernelRun,
                forkedRunId,
                replacementIntent.OperationKey,
                originJson,
                kernelWork.StepStateJson,
                row.LoopsJson,
                cancellationToken);
            if (!seeded)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }

            await using var updForked = new NpgsqlCommand(
                """
                WITH upd AS (
                    UPDATE bifrost_server.workflow_run
                    SET revision = 1,
                        status = 'Running',
                        current_node = $2,
                        current_effect_scope = $3,
                        staged_dispatch = $4::jsonb,
                        updated_at = $5
                    WHERE run_id = $1
                    RETURNING run_id
                )
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT upd.run_id, 1, 1, $2, $3, $6::jsonb, $7::jsonb, $4::jsonb, $5
                FROM upd
                """,
                conn,
                tx);
            updForked.Parameters.AddWithValue(forkedRunId);
            updForked.Parameters.AddWithValue(kernelWork.StepNode);
            updForked.Parameters.AddWithValue(effectScope);
            updForked.Parameters.AddWithValue(stagedJson);
            updForked.Parameters.AddWithValue(nowUtc);
            updForked.Parameters.AddWithValue(kernelWork.StepStateJson);
            updForked.Parameters.AddWithValue(string.IsNullOrWhiteSpace(row.LoopsJson) ? "{}" : row.LoopsJson);
            await updForked.ExecuteNonQueryAsync(cancellationToken);
        }
        else
        {
            await using var updReview = new NpgsqlCommand(
                """
                WITH upd AS (
                    UPDATE bifrost_server.workflow_run
                    SET revision = $2 + 1,
                        status = 'Running',
                        current_node = $3,
                        current_effect_scope = $4,
                        staged_dispatch = $5::jsonb,
                        active_work_id = NULL,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        attempt = 0,
                        updated_at = $6
                    WHERE run_id = $1
                      AND revision = $2
                      AND status = 'ReviewRequired'
                    RETURNING run_id
                )
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT upd.run_id, $2 + 1, $9, $3, $4, $7::jsonb, $8::jsonb, $5::jsonb, $6
                FROM upd
                RETURNING run_id
                """,
                conn,
                tx);
            updReview.Parameters.AddWithValue(row.RunId);
            updReview.Parameters.AddWithValue(row.Revision);
            updReview.Parameters.AddWithValue(kernelWork.StepNode);
            updReview.Parameters.AddWithValue(effectScope);
            updReview.Parameters.AddWithValue(stagedJson);
            updReview.Parameters.AddWithValue(nowUtc);
            updReview.Parameters.AddWithValue(kernelWork.StepStateJson);
            updReview.Parameters.AddWithValue(string.IsNullOrWhiteSpace(row.LoopsJson) ? "{}" : row.LoopsJson);
            updReview.Parameters.AddWithValue(row.Generation);
            if (await updReview.ExecuteScalarAsync(cancellationToken) is null)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }
        }

        await using (var enqueueCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, 3)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = NULL,
                queue_kind = 3
            """,
            conn,
            tx))
        {
            enqueueCmd.Parameters.AddWithValue(route.Pool);
            enqueueCmd.Parameters.AddWithValue(address.Tenant);
            enqueueCmd.Parameters.AddWithValue(row.WorkflowName);
            enqueueCmd.Parameters.AddWithValue(row.WorkflowVersion);
            enqueueCmd.Parameters.AddWithValue(targetScope);
            enqueueCmd.Parameters.AddWithValue(childInvocationId);
            enqueueCmd.Parameters.AddWithValue(nowUtc);
            await enqueueCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        long parentOutcomeRev = 2;
        await using (var recCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_work_rerun
                (parent_work_id, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                 parent_invocation_id, decision_id, expected_work_revision, actor, reason, root_work_id,
                 child_scope, child_invocation_id, child_work_id, child_cursor_id, parent_outcome_revision,
                 external_case_id, external_case_revision, issued_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
            """,
            conn,
            tx))
        {
            recCmd.Parameters.AddWithValue(request.ParentWorkId);
            recCmd.Parameters.AddWithValue(serviceSchema);
            recCmd.Parameters.AddWithValue(address.Tenant);
            recCmd.Parameters.AddWithValue(row.WorkflowName);
            recCmd.Parameters.AddWithValue(row.WorkflowVersion);
            recCmd.Parameters.AddWithValue(row.Scope);
            recCmd.Parameters.AddWithValue(row.Generation);
            recCmd.Parameters.AddWithValue(address.InvocationId);
            recCmd.Parameters.AddWithValue(request.DecisionId);
            recCmd.Parameters.AddWithValue(request.ExpectedWorkRevision);
            recCmd.Parameters.AddWithValue(principal.ActorId);
            recCmd.Parameters.AddWithValue(request.Reason);
            recCmd.Parameters.AddWithValue(rootWork);
            recCmd.Parameters.AddWithValue(targetScope);
            recCmd.Parameters.AddWithValue(childInvocationId);
            recCmd.Parameters.AddWithValue(childWorkId);
            recCmd.Parameters.AddWithValue(childCursorId);
            recCmd.Parameters.AddWithValue(parentOutcomeRev);
            recCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = request.ExternalEffect?.CaseId is { } ec ? ec : DBNull.Value });
            recCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = request.ExternalEffect?.Revision is { } er ? er : DBNull.Value });
            recCmd.Parameters.AddWithValue(nowUtc);
            await recCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        if (transactions.EmbeddedKernel is { IsReady: true } kernelSvc &&
            kernelSvc.TryGetPoolKernel(route.Pool, out var poolKernel))
        {
            poolKernel.RecordQueuedWaiterAdded();
            _ = Task.Run(
                async () =>
                {
                    await Task.Delay(15, CancellationToken.None);
                    kernelSvc.TriggerTimedPoolSweep(route.Pool);
                },
                CancellationToken.None);
        }

        var issuedReceipt = new WorkflowWorkRerunReceipt(
            new WorkflowWorkLineage(request.ParentWorkId, rootWork),
            replacementIntent.Address,
            new AllocationReceipt(childInvocationId, childWorkId, nowUtc),
            parentOutcomeRev);
        return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Issued, issuedReceipt);
    }

    private static async Task<int> ReleaseKernelSlotInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string tenant,
        Guid workId,
        Guid leaseId,
        CancellationToken cancellationToken)
    {
        await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v1($1, $2, $3, false)", conn, tx);
        releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [tenant] });
        releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [workId] });
        releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [leaseId] });
        return Convert.ToInt32(await releaseCmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
    }

    private static async Task<Guid?> ReadAndLockParentRunIdInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id
            FROM bifrost_server.workflow_run
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND revision = $6
              AND status IN ('Running', 'Waiting')
            FOR UPDATE
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(run.WorkflowName);
        cmd.Parameters.AddWithValue(run.WorkflowVersion);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(run.Generation);
        cmd.Parameters.AddWithValue(expectedRevision);
        return await cmd.ExecuteScalarAsync(cancellationToken) is Guid id ? id : null;
    }

    private static async Task<bool> ParkKernelRunAtCompositionNodeInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        int nextRevision,
        string nodeKey,
        Guid cursorId,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken)
    {
        string stagedJson = JsonSerializer.Serialize(
            new EmbeddedKernelStagedDispatch(cursorId),
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        string effectScope = cursorId.ToString("N");

        await using var cmd = new NpgsqlCommand(
            """
            WITH timing AS (
                SELECT clock_timestamp() AS now
            ),
            updated AS (
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = $7,
                    status = 'Waiting',
                    current_node = $8,
                    current_effect_scope = $9,
                    staged_dispatch = $10::jsonb,
                    active_work_id = NULL,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    attempt = 0,
                    updated_at = t.now
                FROM timing AS t
                WHERE wr.tenant = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND wr.scope = $4
                  AND wr.generation = $5
                  AND wr.revision = $6
                  AND wr.status IN ('Running', 'Waiting')
                RETURNING wr.run_id, t.now AS committed_at
            ),
            del_q AS (
                DELETE FROM bifrost_server.workflow_queue
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
            ),
            cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT u.run_id, $7, $5, $8, $9, $11::jsonb,
                       CASE WHEN $12 = '{}' THEN '{}'::jsonb ELSE $12::jsonb END,
                       $10::jsonb, u.committed_at
                FROM updated AS u
            )
            SELECT count(*)::int FROM updated
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(run.WorkflowName);
        cmd.Parameters.AddWithValue(run.WorkflowVersion);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(run.Generation);
        cmd.Parameters.AddWithValue(expectedRevision);
        cmd.Parameters.AddWithValue(nextRevision);
        cmd.Parameters.AddWithValue(nodeKey);
        cmd.Parameters.AddWithValue(effectScope);
        cmd.Parameters.AddWithValue(stagedJson);
        cmd.Parameters.AddWithValue(stateJson);
        cmd.Parameters.AddWithValue(loopsJson);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) > 0;
    }

    private static async Task<(Guid RunId, int Revision, string DeploymentId, string GraphDigest, string? OriginJson, string StateJson, string LoopsJson)?> TryLockWaitingParentRunInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string tenant,
        string wfName,
        int wfVersion,
        string scope,
        long generation,
        string expectedNode,
        Guid expectedCursorId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.revision, wr.deployment_id, wr.graph_digest, wr.run_origin::text, wr.staged_dispatch::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}')
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.generation = $5
              AND wr.status = 'Waiting'
              AND wr.current_node = $6
            FOR UPDATE OF wr
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(wfName);
        cmd.Parameters.AddWithValue(wfVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(generation);
        cmd.Parameters.AddWithValue(expectedNode);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        Guid runId = reader.GetGuid(0);
        int rev = reader.GetInt32(1);
        string depId = reader.GetString(2);
        string digest = reader.GetString(3);
        string? originJson = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
        string? stagedJson = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
        string stateJson = reader.GetString(6);
        string loopsJson = reader.GetString(7);

        if (!string.IsNullOrWhiteSpace(stagedJson))
        {
            var staged = JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
            if (staged is not null && staged.CursorId != Guid.Empty && staged.CursorId != expectedCursorId)
            {
                return null;
            }
        }

        return (runId, rev, depId, digest, originJson, stateJson, loopsJson);
    }

    private static async Task<Guid?> ReadParentStagedCursorIdInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid parentRunId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT staged_dispatch::text FROM bifrost_server.workflow_run WHERE run_id = $1",
            conn,
            tx);
        cmd.Parameters.AddWithValue(parentRunId);
        if (await cmd.ExecuteScalarAsync(cancellationToken) is string json && !string.IsNullOrWhiteSpace(json))
        {
            var staged = JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
            if (staged is not null && staged.CursorId != Guid.Empty)
            {
                return staged.CursorId;
            }
        }

        return null;
    }

    private static async Task LockChildOrderInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid parentRunId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 93648))",
            conn,
            tx);
        cmd.Parameters.AddWithValue(parentRunId.ToString("N"));
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<bool> HasUncompensatedKernelLedgerEntriesInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM bifrost_server.workflow_compensation_ledger WHERE run_id = $1 AND NOT rolled_back)",
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task<bool> HasActiveKernelRollbackInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM bifrost_server.workflow_rollback WHERE run_id = $1 AND NOT completed)",
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task UpsertKernelRollbackRowInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        Guid runId,
        WorkflowRunIdentity run,
        Guid rollbackId,
        string? actor,
        string reason,
        string finalOutcome,
        Guid? quiescingForkId,
        long? activeStepOrd,
        Guid? activeCompInv,
        int activeAttempt,
        bool completed,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_rollback
                (run_id, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                 rollback_id, actor, reason, final_outcome, quiescing_fork_id, active_step_ord,
                 active_comp_invocation_id, active_attempt, completed, started_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, clock_timestamp())
            ON CONFLICT (run_id) DO UPDATE
            SET quiescing_fork_id = EXCLUDED.quiescing_fork_id,
                active_step_ord = EXCLUDED.active_step_ord,
                active_comp_invocation_id = EXCLUDED.active_comp_invocation_id,
                active_attempt = EXCLUDED.active_attempt,
                completed = EXCLUDED.completed,
                completed_at = CASE WHEN EXCLUDED.completed THEN clock_timestamp() ELSE bifrost_server.workflow_rollback.completed_at END
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(run.Tenant);
        cmd.Parameters.AddWithValue(run.Workflow.Name);
        cmd.Parameters.AddWithValue(run.Workflow.Version);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(run.Generation);
        cmd.Parameters.AddWithValue(rollbackId);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)actor ?? DBNull.Value });
        cmd.Parameters.AddWithValue(reason);
        cmd.Parameters.AddWithValue(finalOutcome);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = quiescingForkId is { } qf ? qf : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = activeStepOrd is { } ord ? ord : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = activeCompInv is { } inv ? inv : DBNull.Value });
        cmd.Parameters.AddWithValue(activeAttempt);
        cmd.Parameters.AddWithValue(completed);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task UpdateKernelRollbackActiveStepInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        long? activeStepOrd,
        Guid? activeCompInv,
        int activeAttempt,
        bool completed,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_rollback
            SET quiescing_fork_id = NULL,
                active_step_ord = $2,
                active_comp_invocation_id = $3,
                active_attempt = $4,
                completed = $5,
                completed_at = CASE WHEN $5 THEN clock_timestamp() ELSE completed_at END
            WHERE run_id = $1
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = activeStepOrd is { } ord ? ord : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = activeCompInv is { } inv ? inv : DBNull.Value });
        cmd.Parameters.AddWithValue(activeAttempt);
        cmd.Parameters.AddWithValue(completed);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<(Guid RollbackId, string? Actor, string Reason, string FinalOutcome)?> ReadKernelRollbackRowInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT rollback_id, actor, reason, final_outcome FROM bifrost_server.workflow_rollback WHERE run_id = $1 FOR UPDATE",
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return (
            reader.GetGuid(0),
            await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1),
            reader.GetString(2),
            reader.GetString(3));
    }

    private static async Task<WorkflowRollbackState?> TryReadKernelRollbackStateInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT rollback_id, reason, actor, final_outcome, quiescing_fork_id,
                   active_step_ord, active_comp_invocation_id, active_attempt, completed
            FROM bifrost_server.workflow_rollback
            WHERE run_id = $1
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        EdgeKind finalEdge = reader.GetString(3) switch
        {
            "Failed" or "Failure" => EdgeKind.Failure,
            "Superseded" => EdgeKind.Superseded,
            _ => EdgeKind.Cancelled,
        };
        return new WorkflowRollbackState(
            reader.GetGuid(0),
            reader.GetString(1),
            await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2),
            finalEdge,
            await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4),
            await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetInt64(5),
            await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetGuid(6),
            reader.GetInt32(7),
            reader.GetBoolean(8));
    }

    private static ImmutableArray<WorkflowForkArmState> BuildForkArmStatesFromRecords(KernelForkArmRecord[] records)
    {
        var builder = ImmutableArray.CreateBuilder<WorkflowForkArmState>(records.Length);
        foreach (var rec in records)
        {
            using var doc = JsonDocument.Parse(string.IsNullOrWhiteSpace(rec.StateJson) ? "{}" : rec.StateJson);
            builder.Add(new WorkflowForkArmState(
                rec.Label,
                doc.RootElement.Clone(),
                ParseLoopsJson(rec.LoopsJson),
                rec.Node,
                Cursor: null,
                Invocation: null,
                rec.Terminal,
                rec.EndNode));
        }

        return builder.MoveToImmutable();
    }

    private static ImmutableDictionary<string, int> ParseLoopsJson(string? loopsJson) =>
        string.IsNullOrWhiteSpace(loopsJson) || loopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(loopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

    private static void AppendNotifications(
        List<KernelPoolNotification> list,
        KernelAppliedTransitionOutcome outcome)
    {
        if (!outcome.Applied)
        {
            return;
        }

        if (!string.IsNullOrEmpty(outcome.TargetPool) && (outcome.QueuedDispatch || outcome.ScheduledWakeAtUtc.HasValue))
        {
            list.Add(new KernelPoolNotification(outcome.TargetPool, outcome.QueuedDispatch, outcome.ScheduledWakeAtUtc));
        }

        if (outcome.ExtraNotifications is { Count: > 0 } extras)
        {
            list.AddRange(extras);
        }
    }

    internal static async Task<(bool Owned, WorkflowEffectTransfer? EffectTransfer)> TryObserveOwnedKernelVisitInTxAsync(
        WorkflowTransactionContext context,
        WorkflowEffectClaim claim,
        CancellationToken cancellationToken)
    {
        var conn = context.Transaction.Connection;
        if (conn is null || !await IsWorkflowSchemaPresentAsync(null, conn, context.Transaction, cancellationToken))
        {
            return (false, null);
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.staged_dispatch::text
            FROM bifrost_server.workflow_slot AS ws
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = ws.tenant
             AND wr.workflow_name = ws.workflow_name
             AND wr.workflow_version = ws.workflow_version
             AND wr.scope = ws.scope
            WHERE ws.tenant = $1
              AND ws.work_id = $4
              AND ws.invocation_id = $5
              AND wr.scope = $2
              AND wr.generation = $3
              AND wr.status = 'Running'
              AND wr.active_work_id = $4
              AND wr.lease_id = $6
              AND wr.lease_expires_at > clock_timestamp()
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr.tenant
                    AND g.scope = wr.scope
                    AND g.generation = $3)
            LIMIT 1
            """,
            conn,
            context.Transaction);
        cmd.Parameters.AddWithValue(claim.Address.Tenant);
        cmd.Parameters.AddWithValue(claim.Address.Scope);
        cmd.Parameters.AddWithValue(claim.Address.Generation);
        cmd.Parameters.AddWithValue(claim.WorkId);
        cmd.Parameters.AddWithValue(claim.Address.InvocationId);
        cmd.Parameters.AddWithValue(claim.LeaseId);

        object? raw = await cmd.ExecuteScalarAsync(cancellationToken);
        if (raw is null)
        {
            return (false, null);
        }

        string? stagedJson = raw as string;
        WorkflowEffectTransfer? transfer = !string.IsNullOrWhiteSpace(stagedJson)
            ? JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)?.EffectTransfer
            : null;
        return (true, transfer);
    }
}
