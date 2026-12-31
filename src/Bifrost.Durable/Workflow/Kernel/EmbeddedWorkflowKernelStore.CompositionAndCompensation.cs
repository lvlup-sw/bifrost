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
using Bifrost.Buffers;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Dispatch;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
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

    /// <remarks>
    /// The insert needs a result set even on conflict. Otherwise Npgsql can advance to the independent
    /// recovery fence receipt before the fence reads its own result.
    /// </remarks>
    internal static async Task EnsureKernelActivationRecordedAsync(
        NpgsqlDataSource? dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string serviceSchema,
        ActivationManifest manifest,
        CancellationToken cancellationToken)
    {
        var confirmed = dataSource is not null
            ? RecordedKernelActivations.GetValue(dataSource, static _ => new ConcurrentDictionary<(string, string), byte>())
            : null;
        if (confirmed is not null && confirmed.ContainsKey((serviceSchema, manifest.Identity)))
        {
            return;
        }

        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_activation
                (service_schema, activation_id, service_name, graph_digest, canonical_json, recorded_at)
            VALUES ($1, $2, $3, $4, $5, clock_timestamp())
            ON CONFLICT (service_schema, activation_id) DO NOTHING
            RETURNING 1
            """,
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(manifest.Identity)
            .Text(manifest.Service)
            .Text(manifest.GraphDigest)
            .Text(manifest.CanonicalJson);
        await using (var call = tx is null ? await EnterFenceAsync(dataSource, cancellationToken) : WorkflowKernel.FencedCall.None)
        {
            await call.ExecuteStatementAsync(cmd, cancellationToken);
        }

        confirmed?.TryAdd((serviceSchema, manifest.Identity), 1);
    }

    /// <summary>
    /// Starts a kernel run whose first position needs more than the start lane: a wait, a composition, an end with a
    /// message, or a start with history. The host plans the position, the children and the terminal message before its
    /// transaction. The transaction seeds the run at revision 0 and commits the first transition as one kernel call.
    /// </summary>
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
        string? initialStateJsonOverride = null)
    {
        Guid runId = transition.DeterministicRunId ?? Guid.CreateVersion7();
        var nowUtc = transactions.Clock.GetUtcNow();
        var planned = PlanKernelStart(transactions, activations, routes, poolName, transition, nowUtc);
        if (planned is null)
        {
            return NotApplied;
        }

        await using var fence = await EnterFenceAsync(dataSource, cancellationToken);
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await fence.StageAsync(tx, cancellationToken);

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
            cancellationToken,
            fence: fence);
        if (!seeded)
        {
            await tx.RollbackAsync(cancellationToken);
            return NotApplied;
        }

        var applied = await CommitKernelTransitionAsync(
            ControlKernelFor(null, serviceSchema, poolName), poolName, tenant, run, 0, null, transition, planned.Records, tx, cancellationToken,
            plannedComposition: planned.Composition,
            carriers: transactions.EmbeddedKernel);
        if (!applied.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return NotApplied;
        }

        await fence.CommitAsync(tx, cancellationToken);
        await FlushRelayWakesAsync(planned.Wakes, null);
        return applied;
    }

    /// <summary>
    /// Stages the start of a kernel run in the transaction of a caller. The host plans the first position, the children
    /// and the terminal message before it writes, so no binding runs once the run row exists in that transaction.
    /// For an append, the producer fenced this transaction and inserted the generation under the delivery lock.
    /// </summary>
    /// <returns>The outcome, and the relay wakes to flush after the caller commits.</returns>
    internal static async Task<(KernelAppliedTransitionOutcome Outcome, IReadOnlyList<IOutboxFlushHandle> Wakes)> TryStageKernelStartOnExistingTransactionAsync(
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
        CancellationToken cancellationToken,
        EmbeddedWorkflowKernelService.EmbeddedPoolKernel? appendTo = null)
    {
        _ = deliveryId;
        Guid runId = transition.DeterministicRunId ?? Guid.CreateVersion7();
        var planned = PlanKernelStart(transactions, activations, routes, poolName, transition, nowUtc);
        if (planned is null)
        {
            return (NotApplied, []);
        }

        if (appendTo is not null)
        {
            if (transition.NextIntent is not { } dispatch || planned.Composition is not null ||
                planned.Records.Count > 0 || transition.SideRecords is { Count: > 0 })
            {
                throw new InvalidOperationException("Append-only admission requires a single first dispatch.");
            }

            var appended = await appendTo.EnqueueCallerTxRunAsync(tx, new WorkflowKernel.CallerTxRunRequest(
                poolName, KeyOf(tenant, run), runId, run.DeploymentId, run.GraphDigest, 0,
                transition.Status, transition.NextNode, operationKey, dispatch.InvocationId.ToString("N"),
                transition.StateJson, transition.LoopsJson, transition.StagedDispatch.ToStoredJson(),
                transition.RunOriginJson, dispatch.InvocationId, InitialStateJson: initialStateJson,
                Limits: appendTo.ConfiguredPendingLimits), cancellationToken);
            return (appended.Admitted
                ? new KernelAppliedTransitionOutcome(true, dispatch, poolName, null, true)
                : new KernelAppliedTransitionOutcome(false, null, null, null, false, PendingOverloaded: appended.Full), []);
        }

        var fast = await TryStageCallerTxFastPathAsync(
            transactions,
            tx,
            serviceSchema,
            poolName,
            tenant,
            run,
            runId,
            operationKey,
            transition,
            initialStateJson,
            planned,
            cancellationToken);
        if (fast is { } fastOutcome)
        {
            return fastOutcome;
        }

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
            return (NotApplied, []);
        }

        var applied = await CommitKernelTransitionAsync(
            ControlKernelFor(null, serviceSchema, poolName), poolName, tenant, run, 0, null, transition, planned.Records, tx, cancellationToken,
            plannedComposition: planned.Composition,
            carriers: transactions.EmbeddedKernel);
        return (applied, applied.Applied ? planned.Wakes : []);
    }

    private static async Task<(KernelAppliedTransitionOutcome Outcome, IReadOnlyList<IOutboxFlushHandle> Wakes)?> TryStageCallerTxFastPathAsync(
        WorkflowTransactions transactions,
        NpgsqlTransaction tx,
        string serviceSchema,
        string poolName,
        string tenant,
        WorkflowKernel.Run run,
        Guid runId,
        string? operationKey,
        DurableCoordinator.EmbeddedKernelTransition current,
        string initialStateJson,
        KernelStartPlan planned,
        CancellationToken cancellationToken)
    {
        if (!CanUseLockFreeCallerTxFastPath(transactions, poolName, run, current, planned, out string targetPool, out WorkflowKernel.KernelSideRecord? emission))
        {
            return null;
        }

        string? node = current.NextNode;
        Guid invocation = current.PreparedInvocationId ?? Guid.CreateVersion7();
        string? staged = ResolveCallerTxStagedJson(current, node);
        var request = new WorkflowKernel.CallerTxRunRequest(
            targetPool,
            KeyOf(tenant, run),
            runId,
            run.DeploymentId,
            run.GraphDigest,
            Format: 0,
            current.Status,
            node,
            operationKey,
            node is null ? null : invocation.ToString("N"),
            current.StateJson,
            current.LoopsJson,
            staged,
            current.RunOriginJson,
            invocation,
            emission,
            initialStateJson);
        var result = await ControlKernelFor(null, serviceSchema, targetPool).EnqueueCallerTxRunAsync(tx, request, cancellationToken);
        if (!result.Admitted)
        {
            return (NotApplied, []);
        }

        var applied = new KernelAppliedTransitionOutcome(true, current.NextIntent, targetPool, null, node is not null);
        return (applied, planned.Wakes);
    }

    private static bool CanUseLockFreeCallerTxFastPath(
        WorkflowTransactions transactions,
        string poolName,
        WorkflowKernel.Run run,
        DurableCoordinator.EmbeddedKernelTransition current,
        KernelStartPlan planned,
        out string targetPool,
        out WorkflowKernel.KernelSideRecord? emission)
    {
        targetPool = current.TargetPool ?? poolName;
        emission = null;
        if (run.Generation != 1
            || planned.Composition is not null
            || current.WaitKind != KernelWaitKind.None
            || current.TerminalDispatch is not null
            || (current.NextNode is not null && !current.HasDispatch)
            || current.SideRecords is { Count: > 0 }
            || IsCascadingChildOrForkArmScope(run.Scope)
            || (transactions.EmbeddedKernel is { } embedded && embedded.TryGetPoolKernel(targetPool, out var targetKernel) && targetKernel.NeedsCarrier))
        {
            return false;
        }

        if (planned.Records.Count == 0)
        {
            return true;
        }

        if (planned.Records.Count != 1 || planned.Records[0].Kind != 4)
        {
            return false;
        }

        emission = planned.Records[0];
        return true;
    }

    private static string? ResolveCallerTxStagedJson(DurableCoordinator.EmbeddedKernelTransition current, string? node)
    {
        string currentStagedJson = current.StagedDispatch.ToStoredJson();
        return !string.IsNullOrEmpty(currentStagedJson)
            && (node is not null || currentStagedJson.Contains("\"rb\"", StringComparison.Ordinal))
                ? currentStagedJson
                : null;
    }

    /// <summary>
    /// Plans the first transition of a start before any write: the composition that it enters, and the terminal message of
    /// an end with an emission. It runs the functions of the program and sends nothing to the store.
    /// </summary>
    /// <returns>The plan, or null when the composition cannot be planned.</returns>
    private static KernelStartPlan? PlanKernelStart(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string poolName,
        DurableCoordinator.EmbeddedKernelTransition transition,
        DateTimeOffset nowUtc)
    {
        KernelCompositionPlan? composition = null;
        var effective = transition;
        var wakes = new List<IOutboxFlushHandle>();
        if (EntersComposition(transition))
        {
            composition = PlanKernelComposition(activations, routes, transactions.TerminalMessages, poolName, 0, transition.RunOriginJson, transition, nowUtc);
            switch (composition)
            {
                case KernelCompositionPlan.Start started:
                    wakes.AddRange(started.Wakes);
                    return new KernelStartPlan(composition, [], null, wakes);
                case KernelCompositionPlan.Folded folded:
                    wakes.AddRange(folded.Wakes);
                    effective = folded.Transition;
                    break;
                default:
                    return null;
            }
        }

        var projected = ProjectKernelTerminalMessage(transactions.TerminalMessages, activations, effective, transition.RunOriginJson, 1);
        if (projected is not { } message)
        {
            return new KernelStartPlan(composition, [], null, wakes);
        }

        string endNode = effective.TerminalEndNode ?? throw new InvalidOperationException("Projected terminal message requires a terminal end node.");
        if (composition is KernelCompositionPlan.Folded carrying)
        {
            carrying.Transition.Carry([message.Record]);
            wakes.Add(message.Wake);
            return new KernelStartPlan(composition, [], new KernelStartMessage(endNode, message.EmissionId, message.Schema), wakes);
        }

        wakes.Add(message.Wake);
        return new KernelStartPlan(
            composition, [message.Record], new KernelStartMessage(endNode, message.EmissionId, message.Schema), wakes);
    }

    /// <summary>The plan of the first transition of a start.</summary>
    /// <param name="Composition">The planned composition, or null.</param>
    /// <param name="Records">The rows that commit with the transition.</param>
    /// <param name="Message">The terminal message of an end with an emission, or null.</param>
    /// <param name="Wakes">The relay wakes to flush after the commit.</param>
    private sealed record KernelStartPlan(
        KernelCompositionPlan? Composition, IReadOnlyList<WorkflowKernel.KernelSideRecord> Records, KernelStartMessage? Message, IReadOnlyList<IOutboxFlushHandle> Wakes);

    /// <summary>The terminal message of a start that ends: its end node, emission id and message schema.</summary>
    private sealed record KernelStartMessage(string End, Guid EmissionId, string Schema);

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
        bool generationAlreadyInserted = false,
        WorkflowKernel.FencedCall? fence = null)
    {
        fence ??= WorkflowKernel.FencedCall.None;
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
            PgParamBuilder.For(genCmd.Parameters)
                .Text(tenant)
                .Text(run.Scope)
                .BigInt(run.Generation);
            if (await fence.ScalarInTransactionAsync(genCmd, cancellationToken) is null)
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
                       NULL, $10, NULLIF($11, ''), t.now, t.now
                FROM timing AS t
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                RETURNING run_id, started_at
            ),
            cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ins.run_id, 0, $8, NULL, NULL, $12,
                       CASE WHEN $13 = '{}' THEN '{}' ELSE $13 END,
                       NULL, ins.started_at
                FROM ins
            )
            SELECT count(*)::int FROM ins
            """,
            conn,
            tx);
        PgParamBuilder.For(insCmd.Parameters)
            .Uuid(runId)
            .Text(tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Text(run.DeploymentId)
            .Text(run.GraphDigest)
            .BigInt(run.Generation)
            .Text(operationKey)
            .Text(serviceSchema)
            .Text(originJson ?? string.Empty)
            .Text(initialStateJson)
            .Text(initialLoopsJson);
        return Convert.ToInt32(await fence.ScalarInTransactionAsync(insCmd, cancellationToken), CultureInfo.InvariantCulture) > 0;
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

        await using var scope = WorkflowConnectionScope.Borrow(conn);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var parentTarget = await TryReadParentChildWaitTargetAsync(conn, tx.Transaction, serviceSchema, parent, occurrence, cancellationToken);
        if (parentTarget is not { } target)
        {
            return null;
        }

        var waitRow = await TryReadChildWaitRowAsync(conn, tx.Transaction, target.TargetWaitId, target.ParentRunId, cancellationToken);
        if (waitRow is not { } wait)
        {
            return null;
        }

        var members = JsonSerializer.Deserialize(wait.MembersJson, DurableDefaultJsonContext.Default.KernelChildMemberRecordArray) ?? [];
        var terminals = await ReadChildLinkTerminalsAsync(conn, tx.Transaction, target.ParentRunId, members, cancellationToken);

        var eligibleSet = wait.EligibleIds.ToHashSet();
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

        await FencedCommit.CommitAsync(tx, cancellationToken);
        return new WorkflowChildSelection(target.TargetWaitId, wait.NodeKey, wait.Rev, children.MoveToImmutable(), wait.Winner, wait.Successor);
    }

    private static async ValueTask<(Guid ParentRunId, Guid TargetWaitId)?> TryReadParentChildWaitTargetAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        WorkflowRunIdentity parent,
        Guid? occurrence,
        CancellationToken cancellationToken)
    {
        await using var pCmd = new NpgsqlCommand(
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
            tx);
        PgParamBuilder.For(pCmd.Parameters)
            .Text(serviceSchema)
            .Text(parent.Tenant)
            .Text(parent.Workflow.Name)
            .Int(parent.Workflow.Version)
            .Text(parent.Scope)
            .BigInt(parent.Generation);
        await using var reader = await pCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        Guid parentRunId = row.Guid(0);
        string depId = row.String(1);
        string digest = row.String(2);
        if (!string.Equals(parent.ActivationId, depId, StringComparison.Ordinal) ||
            !string.Equals(parent.GraphDigest, digest, StringComparison.Ordinal))
        {
            return null;
        }

        Guid? activeCursorId = DeserializeStagedDispatch(row.StringOrNull(3))?.CursorId;
        Guid targetWaitId = occurrence ?? activeCursorId ?? Guid.Empty;
        return targetWaitId == Guid.Empty ? null : (parentRunId, targetWaitId);
    }

    private static async ValueTask<(string NodeKey, long Rev, string MembersJson, Guid[] EligibleIds, Guid? Winner, Guid? Successor)?> TryReadChildWaitRowAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid targetWaitId,
        Guid parentRunId,
        CancellationToken cancellationToken)
    {
        await using var wCmd = new NpgsqlCommand(
            """
            SELECT parent_node, parent_revision, members_json::text, eligible_ids, winner_call_id, successor_cursor_id
            FROM bifrost_server.workflow_child_wait
            WHERE wait_id = $1 AND parent_run_id = $2
            """,
            conn,
            tx);
        PgParamBuilder.For(wCmd.Parameters)
            .Uuid(targetWaitId)
            .Uuid(parentRunId);
        await using var reader = await wCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return (
            row.String(0),
            row.Int32(1),
            row.String(2),
            row.Value<Guid[]>(3),
            row.GuidOrNull(4),
            row.GuidOrNull(5));
    }

    private static async Task<Dictionary<Guid, (long? Seq, EdgeKind? Outcome)>> ReadChildLinkTerminalsAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid parentRunId,
        KernelChildMemberRecord[] members,
        CancellationToken cancellationToken)
    {
        var terminals = new Dictionary<Guid, (long? Seq, EdgeKind? Outcome)>();
        if (members.Length == 0)
        {
            return terminals;
        }

        using var callIdsCol = PooledUnnestColumn<Guid>.Rent(members.Length);
        for (int i = 0; i < members.Length; i++)
        {
            callIdsCol[i] = members[i].CallId;
        }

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
        PgParamBuilder.For(lCmd.Parameters)
            .Uuid(parentRunId)
            .Array(NpgsqlDbType.Uuid, callIdsCol);
        await using var reader = await lCmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            Guid cid = row.Guid(0);
            long seq = row.Int64(1);
            EdgeKind? parsedOut = OutcomeEdge(row.String(2));
            terminals[cid] = (seq > 0 ? seq : null, parsedOut);
        }

        return terminals;
    }

    /// <summary>
    /// Builds the ledger entry of a compensable job that succeeded, as a side record that commits with the transition of
    /// that job under its lease check (defect B-10). The entry belongs to the run that did the job: a fork arm writes it
    /// on its own run, with its fork and arm index.
    /// </summary>
    /// <remarks>
    /// The evidence binding runs here, before the kernel call, in a read transaction of its own. When evidence is
    /// registered and it does not confirm the effect, the job gets no entry.
    /// </remarks>
    /// <returns>The entry, or null when the evidence does not confirm the effect.</returns>
    internal static async Task<WorkflowKernel.KernelSideRecord?> ReadKernelLedgerEntryAsync(
        NpgsqlDataSource dataSource,
        ScopedCompensationEvidenceProvider compensationEvidence,
        WorkflowRunIdentity stepRunIdentity,
        string nodeKey,
        Guid invocationId,
        Guid workId,
        Guid effectGuid,
        CancellationToken cancellationToken)
    {
        string effectId = effectGuid.ToString("N");
        var notice = new OutcomeNotification(new DispatchAddress(stepRunIdentity.Tenant, stepRunIdentity.Scope, stepRunIdentity.Generation, invocationId), workId, 1);
        var (registered, verified) = await compensationEvidence.FindOutsideKernelTransactionAsync(dataSource, notice, cancellationToken);
        if (registered)
        {
            if (string.IsNullOrWhiteSpace(verified))
            {
                return null;
            }

            effectId = verified;
        }

        return AppliedLedgerEntry(stepRunIdentity, nodeKey, invocationId, workId, effectId);
    }

    internal static WorkflowKernel.KernelSideRecord AppliedLedgerEntry(
        WorkflowRunIdentity stepRunIdentity, string nodeKey, Guid invocationId, Guid workId, string effectId)
    {
        Guid? fork = null;
        int? armIndex = null;
        if (TryParseForkArmScope(stepRunIdentity.Scope, out _, out Guid barrier, out int arm))
        {
            fork = barrier;
            armIndex = arm;
        }

        return WorkflowKernel.KernelSideRecord.LedgerEntry(
            WorkflowKernel.InvocationId.From(invocationId), WorkflowKernel.WorkId.From(workId), nodeKey, effectId, outcomeRevision: 1, fork, armIndex);
    }

    /// <summary>One ledger entry that a rollback has not compensated yet, in the order in which the rollback takes it.</summary>
    /// <param name="StepOrd">The step ordinal of the entry on its run.</param>
    /// <param name="NodeKey">The node of the job.</param>
    /// <param name="InvocationId">The invocation of the job.</param>
    /// <param name="EffectId">The effect id of the job.</param>
    /// <param name="EntryRun">The run that holds the entry: the run itself or one of its fork arms.</param>
    internal sealed record KernelLedgerItem(long StepOrd, string NodeKey, Guid InvocationId, string EffectId, Guid EntryRun);

    /// <summary>The identity of a rollback: its id, actor, reason and the status of the run when it ends.</summary>
    internal sealed record KernelRollbackIdentity(Guid RollbackId, string? Actor, string Reason, string FinalOutcome);

    /// <summary>
    /// One planned rollback step: the transition, the ledger marks that commit with it, the rollback row and the retry
    /// delay. The step of a rollback that stops with an undo that failed has no row, so the stored rollback stays open.
    /// </summary>
    internal sealed record KernelRollbackStep(
        DurableCoordinator.EmbeddedKernelTransition Transition,
        IReadOnlyList<WorkflowKernel.KernelSideRecord> Marks,
        WorkflowKernel.RollbackRecord? Row,
        TimeSpan? RetryDelay);

    /// <summary>What the start of the rollback of an unhandled step failure did. The set is closed.</summary>
    internal abstract record KernelFailureRollback
    {
        private KernelFailureRollback()
        {
        }

        /// <summary>The first rollback step committed under the claim of the failed step.</summary>
        internal sealed record Started : KernelFailureRollback;

        /// <summary>Nothing committed: the run has no entry to roll back, or the claim did not hold.</summary>
        internal sealed record NotStarted : KernelFailureRollback;

        /// <summary>Nothing committed: a compensation function of the program failed, so the run must go to review.</summary>
        internal sealed record PlanFailed(Exception Error) : KernelFailureRollback;
    }

    /// <summary>
    /// Reads the ledger entries of a run and of its fork arms that are not rolled back, newest first, with no lock. The
    /// commit of the rollback step checks the revision of the run, and a mark changes only an entry that is not rolled back.
    /// </summary>
    internal static async Task<IReadOnlyList<KernelLedgerItem>> ReadPendingKernelLedgerAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await ReadPendingKernelLedgerAsync(connScope.Connection, null, tenant, workflowName, workflowVersion, scope, cancellationToken);
    }

    internal static async Task<IReadOnlyList<KernelLedgerItem>> ReadPendingKernelLedgerAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            WITH RECURSIVE owners(run_id) AS (
                SELECT wr.run_id
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
                UNION
                SELECT a.run_id
                FROM owners AS o
                JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = o.run_id
                JOIN bifrost_server.workflow_arm_outcome AS a ON a.barrier_id = b.barrier_id
            )
            SELECT l.step_ord, l.node_key, l.invocation_id, l.effect_id, l.run_id
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN owners AS o ON o.run_id = l.run_id
            WHERE NOT l.rolled_back
            ORDER BY l.recorded_at DESC, l.arm_index DESC NULLS LAST, l.step_ord DESC
            """,
            conn,
            transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope);
        var items = new List<KernelLedgerItem>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var r = PgRowReader.Over(reader);
            items.Add(new KernelLedgerItem(r.Int64(0), r.String(1), r.Guid(2), r.String(3), r.Guid(4)));
        }

        return items;
    }

    internal static async Task<(StoredKernelRunRow? Row, KernelAppliedTransitionOutcome? RollbackOutcome, bool NotifyCancelled)> CancelOrCompensateKernelRunAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction transaction,
        string serviceSchema,
        WorkflowRunIdentity run,
        long activeGeneration,
        Guid decisionId,
        string actor,
        string reason,
        bool compensate,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        var conn = transaction.Connection ?? throw new InvalidOperationException("Transaction has no open connection.");
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return (null, null, false);
        }

        var lockedRun = await TryLockRunForCancelOrCompensateAsync(conn, transaction, run, serviceSchema, cancellationToken);
        if (lockedRun is not { } locked)
        {
            return (null, null, false);
        }

        if (locked.RunId != WorkflowRunDocument.Key(run) ||
            locked.Generation != run.Generation ||
            !string.Equals(locked.GraphDigest, run.GraphDigest, StringComparison.Ordinal) ||
            !string.Equals(locked.DeploymentId, run.ActivationId, StringComparison.Ordinal))
        {
            return (null, null, false);
        }

        bool isOpen = activeGeneration == run.Generation &&
            (string.Equals(locked.Status, "Running", StringComparison.Ordinal) || string.Equals(locked.Status, "Waiting", StringComparison.Ordinal));
        if (!isOpen)
        {
            var unchanged = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            return (unchanged, null, false);
        }

        var pending = await ReadPendingKernelLedgerAsync(conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        if (pending.Count == 0)
        {
            var cancelled = await CancelKernelRunAsync(dataSource, transaction, serviceSchema, run, activeGeneration, decisionId, actor, reason, cancellationToken);
            return (cancelled, null, cancelled is not null && string.Equals(cancelled.Status, "Cancelled", StringComparison.Ordinal));
        }

        if (!compensate ||
            run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
            await TryReadKernelRollbackStateInTxAsync(conn, transaction, locked.RunId, cancellationToken) is not null)
        {
            var existing = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            return (existing, null, false);
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        var pinnedRun = run with { ActivationId = locked.DeploymentId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, locked.OriginJson, nowUtc);
        if (execution is null)
        {
            var missingActivation = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            return (missingActivation, null, false);
        }

        if (locked.ActiveWorkId is { } workId)
        {
            await ReleaseSingleKernelSlotAsync(conn, transaction, run.Tenant, workId, cancellationToken);
        }

        await DeleteRunQueueEntriesAsync(conn, transaction, run, cancellationToken);
        await ClearActiveWorkLeaseInTxAsync(conn, transaction, locked.RunId, cancellationToken);

        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, locked.DeploymentId, locked.GraphDigest, run.Generation);
        var step = PlanKernelRollbackStep(
            execution,
            routes,
            defaultPool,
            pinnedRun,
            locked.Revision,
            ParseState(locked.StateJson),
            ParseLoops(locked.LoopsJson),
            pending,
            new KernelRollbackIdentity(decisionId, actor, reason, "Cancelled"),
            nowUtc);
        var unwound = await CommitKernelTransitionAsync(
            ControlKernelFor(dataSource, serviceSchema, defaultPool),
            defaultPool,
            run.Tenant,
            kernelRun,
            locked.Revision,
            claim: null,
            step.Transition,
            step.Marks,
            callerTransaction: transaction,
            cancellationToken,
            rollback: step.Row,
            retryDelay: step.RetryDelay,
            fromSucceeded: true,
            carriers: transactions.EmbeddedKernel);
        var updated = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        return (updated, unwound.Applied ? unwound : null, unwound.Applied);
    }

    private sealed record LockedRunForCancelOrCompensate(
        Guid RunId,
        long Generation,
        int Revision,
        string Status,
        Guid? ActiveWorkId,
        string GraphDigest,
        string DeploymentId,
        string? OriginJson,
        string StateJson,
        string LoopsJson);

    private static async ValueTask<LockedRunForCancelOrCompensate?> TryLockRunForCancelOrCompensateAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        await using var lockCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.active_work_id,
                   wr.graph_digest, wr.deployment_id, wr.run_origin::text, wr.staged_dispatch::text,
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
        return new LockedRunForCancelOrCompensate(
            row.Guid(0),
            row.Int64(1),
            row.Int32(2),
            row.String(3),
            row.GuidOrNull(5),
            row.String(6),
            row.String(7),
            row.StringOrNull(8),
            row.String(10),
            row.String(11));
    }

    private static async Task ClearActiveWorkLeaseInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction transaction,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var clearActive = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL
            WHERE run_id = $1
            """,
            conn,
            transaction);
        PgParamBuilder.For(clearActive.Parameters).Uuid(runId);
        await clearActive.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Plans the next step of a rollback from the state of the run and its pending ledger entries. It runs the
    /// compensation functions of the program and sends nothing to the store, so the caller holds no transaction while it
    /// runs (DR-8).
    /// </summary>
    /// <remarks>
    /// Synchronous compensations run one after the other on the state, and each one adds the mark of its entry. The first
    /// compensation that is a dispatch ends the plan: the run dispatches it, and its completion plans the next step. When
    /// no entry is left, the run ends with the final status of the rollback.
    /// </remarks>
    internal static KernelRollbackStep PlanKernelRollbackStep(
        DurableCoordinator.CoordinatorExecution execution,
        DurableDispatchRoutes? routes,
        string defaultPool,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        IReadOnlyList<KernelLedgerItem> pending,
        KernelRollbackIdentity rollback,
        DateTimeOffset now,
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? marks = null,
        int nextAttempt = 1,
        TimeSpan? retryDelay = null)
    {
        var marked = new List<WorkflowKernel.KernelSideRecord>(marks ?? []);
        foreach (var entry in pending)
        {
            var compContext = new CompensationContext(
                entry.InvocationId.ToString("N"), entry.EffectId, rollback.RollbackId, entry.StepOrd, entry.NodeKey);
            var compDef = execution.Table.FindCompensation(entry.NodeKey, compContext)
                ?? throw new InvalidOperationException($"Node '{entry.NodeKey}' no longer declares its recorded compensation.");
            if (compDef.Dispatch is not null)
            {
                Guid cursorId = Guid.CreateVersion7();
                DateTimeOffset deadline = now.AddHours(1);
                var compIntent = execution.Planner.PrepareCompensation(runIdentity, entry.NodeKey, cursorId, state, compContext, deadline, nextAttempt);
                string compPool = routes?.Find(runIdentity.GraphDigest, compIntent.Job)?.Pool ?? defaultPool;
                TimeSpan? delay = retryDelay is { Ticks: > 0 } positive ? positive : null;
                string compStagedJson = JsonSerializer.Serialize(
                    new EmbeddedKernelStagedDispatch(
                        cursorId,
                        compIntent.InvocationId,
                        EmbeddedKernelStagedDispatch.CompactKey(compIntent.InvocationId, compIntent.OperationKey),
                        deadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                        WakeAtUtc: delay is { } d ? (now + d).UtcDateTime.ToString("O", CultureInfo.InvariantCulture) : null,
                        RollbackId: rollback.RollbackId,
                        CompensationStepOrd: entry.StepOrd,
                        CompensationEntryRunId: entry.EntryRun,
                        CompensationOriginalInvocationId: entry.InvocationId,
                        CompensationEffectId: entry.EffectId,
                        CompensationKey: compDef.Compensation,
                        CompensationAttempt: nextAttempt,
                        RollbackFinalOutcome: rollback.FinalOutcome,
                        RollbackActor: rollback.Actor,
                        RollbackReason: rollback.Reason,
                        RollbackCompleted: false),
                    DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                var dispatch = new DurableCoordinator.EmbeddedKernelTransition(
                    expectedRevision,
                    runIdentity,
                    execution.Inputs,
                    execution.IngressActor,
                    execution.WorkClass,
                    "Running",
                    state,
                    loops,
                    cursorId,
                    compIntent,
                    deterministicRunId: null,
                    originJson: null,
                    targetPool: compPool,
                    customStagedJson: compStagedJson);
                return new KernelRollbackStep(
                    dispatch,
                    marked,
                    new WorkflowKernel.RollbackRecord(
                        rollback.RollbackId, rollback.Actor, rollback.Reason, rollback.FinalOutcome, entry.StepOrd,
                        WorkflowKernel.InvocationId.From(compIntent.InvocationId), nextAttempt, Completed: false),
                    delay);
            }

            var syncFn = compDef.Function
                ?? throw new InvalidOperationException($"Node '{entry.NodeKey}' declares neither a synchronous nor an asynchronous compensation.");
            var ctxElem = execution.Walker.CompensationArgument(compContext);
            JsonElement reduced = WorkflowCodeGateway.InvokeCloned(execution.Bindings, syncFn, [state, ctxElem], "compensation-sync").Match(
                static value => value,
                static failure =>
                {
                    failure.Throw();
                    throw failure.Exception;
                });
            if (reduced.ValueKind == JsonValueKind.Undefined)
            {
                throw new InvalidOperationException("The compensation binding did not return a valid workflow state.");
            }

            state = reduced;
            marked.Add(WorkflowKernel.KernelSideRecord.LedgerRolledBack(entry.StepOrd, entry.EntryRun));
            nextAttempt = 1;
            retryDelay = null;
        }

        string settledJson = JsonSerializer.Serialize(
            new EmbeddedKernelStagedDispatch(
                Guid.Empty,
                RollbackId: rollback.RollbackId,
                RollbackFinalOutcome: rollback.FinalOutcome,
                RollbackActor: rollback.Actor,
                RollbackReason: rollback.Reason,
                RollbackCompleted: true),
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        var end = new DurableCoordinator.EmbeddedKernelTransition(
            expectedRevision,
            runIdentity,
            execution.Inputs,
            execution.IngressActor,
            execution.WorkClass,
            rollback.FinalOutcome,
            state,
            loops,
            nextCursorId: null,
            nextIntent: null,
            deterministicRunId: null,
            originJson: null,
            customStagedJson: settledJson);
        return new KernelRollbackStep(
            end,
            marked,
            new WorkflowKernel.RollbackRecord(rollback.RollbackId, rollback.Actor, rollback.Reason, rollback.FinalOutcome, null, null, 0, Completed: true),
            null);
    }

    /// <summary>
    /// Reads the ledger entries that the failure of a step of <paramref name="run"/> rolls back. A fork arm gives its
    /// entries to the rollback of its parent, so it has none.
    /// </summary>
    /// <remarks>
    /// A step that succeeds can fail its run in the same commit, for example when the deadline of the next dispatch passed.
    /// Its entry is then in <paramref name="failed"/> and not yet in the store, and it is the newest entry. The caller holds
    /// the lease of the run, so no other writer takes the ordinal that the store gives to the entry. After an operator
    /// restart a step can apply the effect that it applied before. The store holds one entry for each invocation of a run,
    /// so that step has its stored entry and no second one.
    /// </remarks>
    /// <param name="dataSource">The store of the run.</param>
    /// <param name="run">The run that failed.</param>
    /// <param name="failed">The side records of the transition that fails the run.</param>
    /// <param name="cancellationToken">Stops the read.</param>
    /// <returns>The entries in the order in which the rollback takes them.</returns>
    internal static async Task<IReadOnlyList<KernelLedgerItem>> ReadFailureRollbackLedgerAsync(
        NpgsqlDataSource dataSource,
        WorkflowRunIdentity run,
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? failed,
        CancellationToken cancellationToken)
    {
        if (TryParseForkArmScope(run.Scope, out _, out _, out _))
        {
            return [];
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        var stored = await ReadPendingKernelLedgerAsync(
            conn, null, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        var applied = failed?.Where(static record => record.Kind == WorkflowKernel.KernelSideRecord.LedgerEntryKind).ToArray() ?? [];
        if (applied.Length == 0)
        {
            return stored;
        }

        using var appliedIds = PooledUnnestColumn<Guid>.Rent(applied.Length);
        for (int i = 0; i < applied.Length; i++)
        {
            appliedIds[i] = applied[i].Uuid1 ?? throw new InvalidOperationException("Ledger entry is missing invocation id.");
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.run_id,
                   COALESCE((SELECT max(l.step_ord) FROM bifrost_server.workflow_compensation_ledger AS l WHERE l.run_id = wr.run_id), 0),
                   ARRAY(SELECT l.invocation_id FROM bifrost_server.workflow_compensation_ledger AS l
                         WHERE l.run_id = wr.run_id AND l.invocation_id = ANY ($5))
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .Array(NpgsqlDbType.Uuid, appliedIds);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return stored;
        }

        var row = PgRowReader.Over(reader);
        Guid runId = row.Guid(0);
        long last = row.Int64(1);
        Guid[] known = row.Value<Guid[]>(2);
        var pendingNew = new List<KernelLedgerItem>(applied.Length + stored.Count);
        foreach (var entry in applied)
        {
            Guid invId = entry.Uuid1 ?? throw new InvalidOperationException("Ledger entry is missing invocation id.");
            if (Array.IndexOf(known, invId) >= 0)
            {
                continue;
            }

            string nodeKey = entry.Text1 ?? throw new InvalidOperationException("Ledger entry is missing node key.");
            string effectId = entry.Text2 ?? throw new InvalidOperationException("Ledger entry is missing effect id.");
            pendingNew.Add(new KernelLedgerItem(last + pendingNew.Count + 1, nodeKey, invId, effectId, runId));
        }

        pendingNew.Reverse();
        pendingNew.AddRange(stored);
        return pendingNew;
    }

    /// <summary>
    /// Gives the first step of a rollback the records of the transition that it replaces: the ledger entry of the step and
    /// the evidence of a failure. The settlement of a child or of an arm waits for the end of the rollback.
    /// </summary>
    internal static KernelRollbackStep WithRecordsOfFailure(KernelRollbackStep step, IReadOnlyList<WorkflowKernel.KernelSideRecord>? failed) =>
        failed is { Count: > 0 }
            ? step with { Marks = [.. failed.Where(static record => !record.IsSettlement), .. step.Marks] }
            : step;

    /// <summary>
    /// Plans the first step of the rollback of a run whose step failed with no handler. It runs the compensation functions
    /// of the program and reads no store.
    /// </summary>
    /// <returns>The step, or null when there is no entry to roll back.</returns>
    internal static KernelRollbackStep? PlanKernelFailureRollback(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        WorkflowRunIdentity run,
        int expectedRevision,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        IReadOnlyList<KernelLedgerItem> pending,
        string? runOriginJson,
        string? failureReason,
        DateTimeOffset nowUtc)
    {
        var execution = pending.Count == 0 ? null : DurableCoordinator.CreateKernelExecutionStatic(activations, run, runOriginJson, nowUtc);
        return execution is null
            ? null
            : PlanKernelRollbackStep(
                execution, routes, defaultPool, run, expectedRevision, state, loops, pending,
                new KernelRollbackIdentity(Guid.CreateVersion7(), null, failureReason ?? "unhandled-step-failure", "Failed"), nowUtc);
    }

    /// <summary>
    /// Begins the rollback of a run whose step failed with no handler while the run has ledger entries that are not
    /// rolled back. The step lease of the failed step is the claim: the first rollback step commits under it, as one call
    /// of <c>commit_transition_v1</c> with the marks of its synchronous compensations.
    /// </summary>
    /// <remarks>
    /// The plan runs the compensation functions of the program and reads no store. So each exception of the plan other than
    /// a cancellation is a fault of the program that repeats on each try: the method then writes nothing and gives the
    /// fault, and the caller moves the run to review (DR-5). A fault of the store leaves the method.
    /// </remarks>
    /// <returns>What the attempt did.</returns>
    internal static async Task<KernelFailureRollback> TryStartUnhandledKernelFailureRollbackAsync(
        EmbeddedWorkflowKernelService kernelService,
        WorkflowKernel kernel,
        NpgsqlDataSource dataSource,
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
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? failedRecords,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null)
    {
        var pending = await ReadFailureRollbackLedgerAsync(dataSource, runIdentity, failedRecords, cancellationToken);
        KernelRollbackStep step;
        try
        {
            if (PlanKernelFailureRollback(
                    activations, routes, defaultPool, runIdentity, expectedRevision, currentState, currentLoops, pending, runOriginJson, failureReason,
                    nowUtc) is not { } planned)
            {
                return new KernelFailureRollback.NotStarted();
            }

            step = planned;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return new KernelFailureRollback.PlanFailed(error);
        }

        var unwound = await CommitKernelTransitionAsync(
            kernel,
            defaultPool,
            tenant,
            kernelRun,
            expectedRevision,
            carrierClaim is null ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(sourceWorkId), WorkflowKernel.LeaseId.From(sourceLeaseId)) : null,
            step.Transition,
            WithRecordsOfFailure(step, failedRecords).Marks,
            callerTransaction: null,
            cancellationToken,
            rollback: step.Row,
            retryDelay: step.RetryDelay,
            carrierClaim: carrierClaim,
            carriers: kernelService);
        if (!unwound.Applied)
        {
            return new KernelFailureRollback.NotStarted();
        }

        NotifyKernelAfterTransitionCommit(kernelService, unwound);
        return new KernelFailureRollback.Started();
    }

    /// <summary>
    /// Plans the step after a compensation ran. A success runs the reducer of the compensation, marks its entry and gives
    /// the next rollback step. A failure with attempts left dispatches the same compensation again after its delay. Any
    /// other failure ends the run, and the rollback stays open. It runs the functions of the program and reads no store.
    /// <paramref name="undone"/> gets the reduced state and the mark of the entry before the next step is planned, so a
    /// caller that moves a failed plan to review commits the undo that ran.
    /// </summary>
    /// <returns>The step, or null when the program does not hold the compensation of <paramref name="compStaged"/>.</returns>
    internal static KernelRollbackStep? PlanKernelCompensationOutcome(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        AllocationOutcome outcome,
        DurableTypedResult? typedResult,
        IReadOnlyList<KernelLedgerItem> pending,
        DateTimeOffset nowUtc,
        ref (JsonElement State, WorkflowKernel.KernelSideRecord Mark)? undone)
    {
        var run = payload.RunIdentity;
        int expectedRevision = payload.ExpectedRunRevision;
        string originJson = JsonSerializer.Serialize(
            new EmbeddedKernelRunOrigin(
                payload.Inputs.CapturedAt,
                payload.Inputs.FactsJson,
                payload.IngressActor,
                payload.WorkClass is { } wc ? (int)wc : null,
                ExecutionDeadline: payload.Inputs.ExecutionDeadline),
            DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, run, originJson, nowUtc);
        if (execution is null ||
            !execution.Table.Nodes.TryGetValue(payload.Intent.Node, out var nodeDef) ||
            nodeDef.Compensation?.Dispatch is not { } compDispatch ||
            compStaged.RollbackId is not { } rollbackId)
        {
            return null;
        }

        var rollback = new KernelRollbackIdentity(
            rollbackId, compStaged.RollbackActor, compStaged.RollbackReason ?? string.Empty, compStaged.RollbackFinalOutcome ?? "Failed");
        int currentAttempt = compStaged.CompensationAttempt ?? 1;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            JsonElement nextState = compDispatch.OnSuccess is { } reducer && typedResult is not null
                ? WorkflowCodeGateway.InvokeCloned(execution.Bindings, reducer, [payload.State, typedResult.Value], "compensation-reducer").Match(
                    static value => value,
                    static failure =>
                    {
                        failure.Throw();
                        throw failure.Exception;
                    })
                : payload.State.Clone();
            Guid? entryRun = compStaged.CompensationEntryRunId;
            long? entryStep = compStaged.CompensationStepOrd;
            var rest = FilterRemainingLedgerEntries(pending, entryStep, entryRun);
            WorkflowKernel.KernelSideRecord? mark = entryStep is { } done ? WorkflowKernel.KernelSideRecord.LedgerRolledBack(done, entryRun) : null;
            if (mark is { } entry)
            {
                undone = (nextState, entry);
            }

            return PlanKernelRollbackStep(
                execution, routes, defaultPool, run, expectedRevision, nextState, payload.LoopIterations, rest, rollback, nowUtc,
                marks: mark is { } undoneEntry ? [undoneEntry] : null);
        }

        if (outcome.Kind == AllocationOutcomeKind.Failed && currentAttempt < (compDispatch.Retry?.MaxAttempts ?? 1))
        {
            return PlanKernelRollbackStep(
                execution, routes, defaultPool, run, expectedRevision, payload.State, payload.LoopIterations, pending, rollback, nowUtc,
                nextAttempt: currentAttempt + 1, retryDelay: compDispatch.Retry?.Delay);
        }

        bool review = outcome.Kind == AllocationOutcomeKind.ReviewRequired;
        return new KernelRollbackStep(
            StopRollback(payload, compStaged, review ? "ReviewRequired" : "Failed", payload.State, review ? compStaged.CompensationStepOrd : null, failure: null),
            [],
            Row: null,
            RetryDelay: null);
    }

    private static List<KernelLedgerItem> FilterRemainingLedgerEntries(
        IReadOnlyList<KernelLedgerItem> pending,
        long? entryStep,
        Guid? entryRun)
    {
        var rest = new List<KernelLedgerItem>(pending.Count);
        foreach (var item in pending)
        {
            if (item.StepOrd == entryStep && (entryRun is null || item.EntryRun == entryRun))
            {
                continue;
            }

            rest.Add(item);
        }

        return rest;
    }

    /// <summary>
    /// Makes the transition that ends the work of a compensation step while its rollback stays open. The staged data keeps
    /// the identity of the rollback for the readers of the run.
    /// </summary>
    private static DurableCoordinator.EmbeddedKernelTransition StopRollback(
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        string status,
        JsonElement state,
        long? activeStep,
        WorkflowKernel.DecisionFailure? failure) =>
        new(
            payload.ExpectedRunRevision,
            payload.RunIdentity,
            payload.Inputs,
            payload.IngressActor,
            payload.WorkClass,
            status,
            state,
            payload.LoopIterations,
            nextCursorId: null,
            nextIntent: null,
            deterministicRunId: null,
            originJson: null,
            customStagedJson: JsonSerializer.Serialize(
                compStaged with { CompensationStepOrd = activeStep, RollbackCompleted = false },
                DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch))
        {
            Failure = failure,
        };

    /// <summary>
    /// Plans the step after a compensation ran, and moves the run to review when a function of the program fails (DR-5).
    /// The plan reads no store, so each exception other than a cancellation repeats on each try, and a retry would run the
    /// compensation job that succeeded again. When the reducer of the job ran, its state and the mark of its entry commit
    /// with the review. When it did not, the entry stays pending and the evidence holds the result of the job.
    /// </summary>
    private static KernelRollbackStep? PlanKernelCompensationOutcomeOrReview(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        AllocationOutcome outcome,
        DurableTypedResult? typedResult,
        IReadOnlyList<KernelLedgerItem> pending,
        DateTimeOffset nowUtc)
    {
        (JsonElement State, WorkflowKernel.KernelSideRecord Mark)? finished = null;
        try
        {
            return PlanKernelCompensationOutcome(
                activations, routes, defaultPool, payload, compStaged, outcome, typedResult, pending, nowUtc, ref finished);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            string? evidence = finished is null && typedResult is { } kept && kept.Value.ValueKind != JsonValueKind.Undefined
                ? "{\"result\":" + kept.Value.GetRawText() + "}"
                : null;
            var failure = WorkflowKernel.DecisionFailure.Of(
                error, WorkflowKernel.DecisionInputKind.Job, payload.Intent.Node, payload.Intent.InvocationId.ToString("D"), evidence);
            return new KernelRollbackStep(
                StopRollback(payload, compStaged, "ReviewRequired", finished?.State ?? payload.State, activeStep: null, failure),
                finished is { } undo ? [undo.Mark] : [],
                Row: null,
                RetryDelay: null);
        }
    }

    /// <summary>
    /// Commits the outcome of a compensation step under its step lease, as <see cref="PlanKernelCompensationOutcome"/>
    /// plans it, or the move to review when a function of the program fails.
    /// </summary>
    /// <returns>True when the outcome committed. False when the program has no such compensation or the claim did not hold.</returns>
    internal static async Task<bool> CompleteKernelCompensationStepAsync(
        EmbeddedWorkflowKernelService kernelService,
        WorkflowKernel kernel,
        NpgsqlDataSource dataSource,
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
        CancellationToken cancellationToken,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null)
    {
        var pending = await ReadPendingKernelLedgerAsync(
            dataSource, tenant, kernelRun.WorkflowName, kernelRun.WorkflowVersion, kernelRun.Scope, cancellationToken);
        if (PlanKernelCompensationOutcomeOrReview(
                activations, routes, defaultPool, payload, compStaged, outcome, typedResult, pending, nowUtc) is not { } step)
        {
            return false;
        }

        WorkflowKernel.StepLeaseClaim? claim = carrierClaim is null
            ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(sourceWorkId), WorkflowKernel.LeaseId.From(sourceLeaseId))
            : null;
        var unwound = await CommitKernelTransitionAsync(
            kernel, defaultPool, tenant, kernelRun, expectedRevision, claim, step.Transition, step.Marks, callerTransaction: null, cancellationToken,
            rollback: step.Row, retryDelay: step.RetryDelay, carrierClaim: carrierClaim, carriers: kernelService);
        if (!unwound.Applied)
        {
            return false;
        }

        NotifyKernelAfterTransitionCommit(kernelService, unwound);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        var notice = request.Proof;
        var address = notice.Address;
        Guid compId = DurableCoordinator.CompensationIdentity("visit", address.Tenant, address.InvocationId);
        Guid decDocId = DurableCoordinator.CompensationIdentity("decision", address.Tenant, request.DecisionId);

        var readOutcome = await ReadCompensationSnapshotInTxAsync(
            connScope,
            serviceSchema,
            run,
            request,
            compId,
            decDocId,
            compensationEvidence,
            cancellationToken);
        if (readOutcome.ImmediateAnswer is { } immediate)
        {
            return immediate;
        }

        if (readOutcome.Snapshot is not { } snap)
        {
            return null;
        }

        var pinnedRun = run with { ActivationId = snap.DeploymentId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, snap.OriginJson, transactions.Clock.GetUtcNow());
        if (snap.LedgerNode is null ||
            string.IsNullOrWhiteSpace(snap.VerifiedEffect) ||
            execution is null ||
            execution.Table.FindCompensation(snap.LedgerNode, new CompensationContext(address.InvocationId.ToString("N"), snap.VerifiedEffect))
                is not { Function: { } compFn } compensation)
        {
            return new DurableCompensationResult(false, Reason: "No authored compensation has verified applied effect evidence.");
        }

        JsonElement currentState = ParseState(snap.StateJson);
        var ctxJson = execution.Walker.CompensationArgument(new CompensationContext(compensation.Invocation, compensation.Effect));
        var (compState, compFailure) = WorkflowCodeGateway.InvokeCloned(execution.Bindings, compFn, [currentState, ctxJson], "compensation-sync").Match(
            static value => value.ValueKind == JsonValueKind.Undefined
                ? (default(JsonElement), new WorkflowCodeFailure(
                    new InvalidOperationException("The compensation requires a valid workflow state result."),
                    "compensation-sync"))
                : (value, (WorkflowCodeFailure?)null),
            static err => (default(JsonElement), (WorkflowCodeFailure?)err));
        if (compFailure is not null)
        {
            await CommitOperatorWorkflowFailureToReviewAsync(
                transactions,
                activations,
                pinnedRun,
                snap.DeploymentId,
                run.GraphDigest,
                snap.CurrentRevision,
                snap.OriginJson,
                currentState,
                ParseLoops(snap.LoopsJson),
                snap.LedgerNode,
                request.DecisionId.ToString("D"),
                compFailure,
                transactions.Clock.GetUtcNow(),
                cancellationToken);
            return new DurableCompensationResult(false, Reason: compFailure.Reason);
        }

        return await CommitSucceededRunCompensationAsync(
            dataSource,
            conn,
            serviceSchema,
            run,
            pinnedRun,
            request,
            notice,
            compId,
            decDocId,
            snap.RunId,
            snap.CurrentRevision,
            snap.VerifiedEffect,
            compensation.Compensation,
            compState,
            snap.LoopsJson,
            transactions.Clock,
            cancellationToken);
    }

    private static async Task CommitOperatorWorkflowFailureToReviewAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity pinnedRun,
        string deploymentId,
        string graphDigest,
        int expectedRevision,
        string? originJson,
        JsonElement currentState,
        ImmutableDictionary<string, int> loops,
        string node,
        string inputIdentity,
        WorkflowCodeFailure failure,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(
            pinnedRun.Workflow.Name, pinnedRun.Workflow.Version, pinnedRun.Scope, deploymentId, graphDigest, pinnedRun.Generation);
        var review = DurableCoordinator.ReviewEmbeddedKernelDecision(
            expectedRevision,
            pinnedRun,
            originJson,
            currentState,
            loops,
            DurableWorkflowCodeGateway.ToDecisionFailure(failure, WorkflowKernel.DecisionInputKind.Position, node, inputIdentity),
            nowUtc);
        var committed = await CommitKernelTransitionAsync(
            ControlKernelFor(transactions.DataSource, serviceSchema, defaultPool),
            defaultPool,
            pinnedRun.Tenant,
            kernelRun,
            expectedRevision,
            claim: null,
            review,
            extraRecords: review.SideRecords ?? [],
            callerTransaction: null,
            cancellationToken,
            fromSucceeded: true,
            carriers: transactions.EmbeddedKernel);
        if (committed.Applied)
        {
            NotifyKernelAfterTransitionCommit(transactions, committed);
        }
    }

    private sealed record SucceededRunCompensationSnapshot(
        Guid RunId,
        int CurrentRevision,
        string DeploymentId,
        string? OriginJson,
        string StateJson,
        string LoopsJson,
        string? LedgerNode,
        string? VerifiedEffect);

    private static async Task<(DurableCompensationResult? ImmediateAnswer, SucceededRunCompensationSnapshot? Snapshot)> ReadCompensationSnapshotInTxAsync(
        WorkflowConnectionScope connScope,
        string serviceSchema,
        WorkflowRunIdentity run,
        DurableCompensationRequest request,
        Guid compId,
        Guid decDocId,
        IDurableCompensationEvidence? compensationEvidence,
        CancellationToken cancellationToken)
    {
        var conn = connScope.Connection;
        await using var readTx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var tx = readTx.Transaction;
        var notice = request.Proof;
        var address = notice.Address;

        if (await HasDecisionCollisionForCompensationAsync(conn, tx, serviceSchema, decDocId, compId, cancellationToken))
        {
            await readTx.RollbackAsync(cancellationToken);
            return (new DurableCompensationResult(false, Reason: "The decision already names another compensation."), null);
        }

        if (await TryReadExistingCompensationReceiptAsync(conn, tx, compId, run, request, notice, cancellationToken) is { } existingReceipt)
        {
            await readTx.RollbackAsync(cancellationToken);
            return (existingReceipt, null);
        }

        var runRow = await TryReadRunForCompensationAsync(conn, tx, serviceSchema, run, cancellationToken);
        if (runRow is not { } row)
        {
            await readTx.RollbackAsync(cancellationToken);
            return (null, null);
        }

        if (compensationEvidence is null ||
            run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
            row.Status != "Succeeded")
        {
            await readTx.RollbackAsync(cancellationToken);
            return (new DurableCompensationResult(false, Reason: "The original committed effect could not be established."), null);
        }

        string? ledgerNode = await TryReadUnrolledLedgerNodeAsync(conn, tx, row.RunId, address.InvocationId, notice.WorkId, cancellationToken);
        string? verifiedEffect = await compensationEvidence.FindAppliedEffectAsync(tx, notice, cancellationToken);
        await readTx.RollbackAsync(cancellationToken);

        return (null, new SucceededRunCompensationSnapshot(
            row.RunId,
            row.CurrentRevision,
            row.DeploymentId,
            row.OriginJson,
            row.StateJson,
            row.LoopsJson,
            ledgerNode,
            verifiedEffect));
    }

    private static async ValueTask<bool> HasDecisionCollisionForCompensationAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        Guid decDocId,
        Guid compId,
        CancellationToken cancellationToken)
    {
        await using var decCheck = new NpgsqlCommand(
            "SELECT compensation_id FROM bifrost_server.workflow_compensation_receipt WHERE service_schema = $1 AND decision_doc_id = $2",
            conn,
            tx);
        PgParamBuilder.For(decCheck.Parameters)
            .Text(serviceSchema)
            .Uuid(decDocId);
        return await decCheck.ExecuteScalarAsync(cancellationToken) is Guid existingForDec && existingForDec != compId;
    }

    private static async ValueTask<DurableCompensationResult?> TryReadExistingCompensationReceiptAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid compId,
        WorkflowRunIdentity run,
        DurableCompensationRequest request,
        OutcomeNotification notice,
        CancellationToken cancellationToken)
    {
        await using var existingCmd = new NpgsqlCommand(
            """
            SELECT decision_id, tenant, workflow_name, workflow_version, scope, generation,
                   invocation_id, work_id, proof_revision, effect_id, compensation_key, actor,
                   result_state::text, recorded_at
            FROM bifrost_server.workflow_compensation_receipt
            WHERE compensation_id = $1
            """,
            conn,
            tx);
        PgParamBuilder.For(existingCmd.Parameters).Uuid(compId);
        await using var reader = await existingCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        Guid savedDecId = row.Guid(0);
        string savedTenant = row.String(1);
        string savedWf = row.String(2);
        int savedVer = row.Int32(3);
        string savedScope = row.String(4);
        long savedGen = row.Int64(5);
        Guid savedInv = row.Guid(6);
        Guid savedWork = row.Guid(7);
        long savedProofRev = row.Int64(8);
        string savedEffect = row.String(9);
        string savedCompKey = row.String(10);
        string savedActor = row.String(11);
        string savedStateText = row.String(12);
        DateTimeOffset savedAt = row.DateTimeOffset(13);

        var savedNotice = new OutcomeNotification(new DispatchAddress(savedTenant, savedScope, savedGen, savedInv), savedWork, savedProofRev);
        var savedDoc = new WorkflowCompensationDocument(
            compId,
            savedDecId,
            run,
            savedNotice,
            savedEffect,
            savedCompKey,
            savedActor,
            DetachedJson.ParseElement(savedStateText),
            savedAt);
        bool matches = savedTenant == run.Tenant &&
            savedWf == run.Workflow.Name &&
            savedVer == run.Workflow.Version &&
            savedScope == run.Scope &&
            savedGen == run.Generation &&
            savedNotice == notice &&
            (savedDecId != request.DecisionId || savedActor == request.Actor);
        return matches
            ? new DurableCompensationResult(false, savedDoc)
            : new DurableCompensationResult(false, Reason: "The saved compensation has different evidence.");
    }

    private static async ValueTask<(Guid RunId, int CurrentRevision, string Status, string DeploymentId, string? OriginJson, string StateJson, string LoopsJson)?> TryReadRunForCompensationAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        WorkflowRunIdentity run,
        CancellationToken cancellationToken)
    {
        await using var rCmd = new NpgsqlCommand(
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
            """,
            conn,
            tx);
        PgParamBuilder.For(rCmd.Parameters)
            .Text(serviceSchema)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .BigInt(run.Generation);
        await using var reader = await rCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var r = PgRowReader.Over(reader);
        return (r.Guid(0), r.Int32(1), r.String(2), r.String(3), r.StringOrNull(5), r.String(6), r.String(7));
    }

    private static async ValueTask<string?> TryReadUnrolledLedgerNodeAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var ledCmd = new NpgsqlCommand(
            """
            SELECT node_key
            FROM bifrost_server.workflow_compensation_ledger
            WHERE run_id = $1 AND invocation_id = $2 AND work_id = $3 AND NOT rolled_back
            ORDER BY step_ord DESC
            LIMIT 1
            """,
            conn,
            tx);
        PgParamBuilder.For(ledCmd.Parameters)
            .Uuid(runId)
            .Uuid(invocationId)
            .Uuid(workId);
        return await ledCmd.ExecuteScalarAsync(cancellationToken) as string;
    }

    // Both the recovery fence and the run lock can wait. Date the receipt at the locked revision.
    private static async Task<DurableCompensationResult> CommitSucceededRunCompensationAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        WorkflowRunIdentity run,
        WorkflowRunIdentity pinnedRun,
        DurableCompensationRequest request,
        OutcomeNotification notice,
        Guid compId,
        Guid decDocId,
        Guid runId,
        int currentRev,
        string verifiedEffect,
        string compensationKey,
        JsonElement compState,
        string loopsJson,
        TimeProvider clock,
        CancellationToken cancellationToken)
    {
        await using var fence = await EnterFenceAsync(dataSource, cancellationToken);
        await using var writeTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await fence.StageAsync(writeTx, cancellationToken);
        await using (var lockRun = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE run_id = $1 AND revision = $2 AND status = 'Succeeded' FOR UPDATE",
            conn,
            writeTx))
        {
            PgParamBuilder.For(lockRun.Parameters)
                .Uuid(runId)
                .Int(currentRev);
            if (await fence.ScalarInTransactionAsync(lockRun, cancellationToken) is null)
            {
                await writeTx.RollbackAsync(cancellationToken);
                return new DurableCompensationResult(false, Reason: "The workflow moved while its compensation was planned.");
            }
        }

        var recordedAt = clock.GetUtcNow();
        string compStateText = compState.GetRawText();
        await using (var insRec = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_compensation_receipt
                (compensation_id, decision_doc_id, decision_id, service_schema, tenant, workflow_name, workflow_version,
                 scope, generation, invocation_id, work_id, proof_revision, effect_id, compensation_key, actor, result_state, recorded_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16::jsonb, $17)
            """,
            conn,
            writeTx))
        {
            PgParamBuilder.For(insRec.Parameters)
                .Uuid(compId)
                .Uuid(decDocId)
                .Uuid(request.DecisionId)
                .Text(serviceSchema)
                .Text(run.Tenant)
                .Text(run.Workflow.Name)
                .Int(run.Workflow.Version)
                .Text(run.Scope)
                .BigInt(run.Generation)
                .Uuid(notice.Address.InvocationId)
                .Uuid(notice.WorkId)
                .BigInt(notice.Revision)
                .Text(verifiedEffect)
                .Text(compensationKey)
                .Text(request.Actor)
                .Text(compStateText)
                .TimestampTz(recordedAt);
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
            SELECT upd.run_id, $2 + 1, $5, NULL, NULL, $3, $6, '{"c":"00000000-0000-0000-0000-000000000000","ts":"Cancelled"}', $4
            FROM upd
            """,
            conn,
            writeTx))
        {
            PgParamBuilder.For(updRun.Parameters)
                .Uuid(runId)
                .Int(currentRev)
                .Text(compStateText)
                .TimestampTz(recordedAt)
                .BigInt(run.Generation)
                .Text(loopsJson);
            await updRun.ExecuteNonQueryAsync(cancellationToken);
        }

        await fence.CommitAsync(writeTx, cancellationToken);
        var savedReceipt = new WorkflowCompensationDocument(
            compId,
            request.DecisionId,
            pinnedRun,
            notice,
            verifiedEffect,
            compensationKey,
            request.Actor,
            compState,
            recordedAt);
        return new DurableCompensationResult(true, savedReceipt);
    }

    /// <summary>
    /// Rolls back a kernel run for an operator. The host reads the run and its pending ledger entries with no lock,
    /// plans the first rollback step with no transaction open, and commits it as one call of
    /// <c>commit_transition_v1</c>. A run that waits at a fork whose arms still run is marked for quiescing instead; its
    /// join wake begins the rollback.
    /// </summary>
    /// <remarks>
    /// The commit checks out its own connection, so no connection of the pool is held around it. The commit is fenced on the
    /// revision that the preparation read, and a run that moved since then refuses it. The read after the commit sees the
    /// row that the commit wrote, or a later state of the same rollback.
    /// </remarks>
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
        var preparation = await PrepareOperatorRollbackAsync(transactions, activations, run, request, cancellationToken);
        if (preparation is not OperatorRollbackPreparation.Ready(var snap, var pinnedRun, var execution, var pending, var nowUtc))
        {
            return ((OperatorRollbackPreparation.Settled)preparation).Result;
        }

        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, snap.DeploymentId, snap.GraphDigest, run.Generation);
        JsonElement currentState = ParseState(snap.StateJson);
        var currentLoops = ParseLoops(snap.LoopsJson);
        var rollbackIdentity = new KernelRollbackIdentity(request.DecisionId, request.Actor, request.Reason, "Cancelled");
        var (step, rollbackFailure) = WorkflowCodeGateway.Run(
            (Execution: execution, Routes: routes, DefaultPool: defaultPool, PinnedRun: pinnedRun, CurrentRev: snap.CurrentRev, State: currentState, Loops: currentLoops, Pending: pending, Identity: rollbackIdentity, NowUtc: nowUtc),
            static ctx => PlanKernelRollbackStep(
                ctx.Execution, ctx.Routes, ctx.DefaultPool, ctx.PinnedRun, ctx.CurrentRev, ctx.State, ctx.Loops, ctx.Pending, ctx.Identity, ctx.NowUtc),
            "rollback").Match(
            static planned => (planned, (WorkflowCodeFailure?)null),
            static err => ((KernelRollbackStep?)null, (WorkflowCodeFailure?)err));
        if (rollbackFailure is not null || step is null)
        {
            var failure = rollbackFailure ?? new WorkflowCodeFailure(new InvalidOperationException("Unable to plan workflow rollback."), "rollback");
            await CommitOperatorWorkflowFailureToReviewAsync(
                transactions,
                activations,
                pinnedRun,
                snap.DeploymentId,
                snap.GraphDigest,
                snap.CurrentRev,
                originJson: null,
                currentState,
                currentLoops,
                pending.Count > 0 ? pending[0].NodeKey : string.Empty,
                request.DecisionId.ToString("D"),
                failure,
                nowUtc,
                cancellationToken);
            return new DurableRollbackResult(false, Reason: failure.Reason);
        }

        var unwound = await CommitKernelTransitionAsync(
            ControlKernelFor(dataSource, serviceSchema, defaultPool),
            defaultPool,
            run.Tenant,
            kernelRun,
            snap.CurrentRev,
            claim: null,
            step.Transition,
            step.Marks,
            callerTransaction: null,
            cancellationToken,
            rollback: step.Row,
            retryDelay: step.RetryDelay,
            fromSucceeded: true,
            carriers: transactions.EmbeddedKernel);
        if (!unwound.Applied)
        {
            return new DurableRollbackResult(false, Reason: "Unable to advance workflow rollback.");
        }

        var finalRb = await ReadCommittedKernelRollbackAsync(dataSource, snap.RunId, cancellationToken);
        NotifyKernelAfterTransitionCommit(transactions, unwound);
        return new DurableRollbackResult(true, finalRb, unwound.FirstIntent);
    }

    /// <summary>
    /// Reads what an operator rollback needs and decides whether one can begin. The connection goes back to the pool before
    /// this method returns.
    /// </summary>
    private static async Task<OperatorRollbackPreparation> PrepareOperatorRollbackAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        WorkflowRunIdentity run,
        DurableRollbackRequest request,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return new OperatorRollbackPreparation.Settled(null);
        }

        var snapshot = await TryReadOperatorRollbackSnapshotAsync(conn, serviceSchema, run, cancellationToken);
        if (snapshot is not { } snap)
        {
            return new OperatorRollbackPreparation.Settled(null);
        }

        if (run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
            !run.Scope.StartsWith(RerunChildScopePrefix, StringComparison.Ordinal))
        {
            return new OperatorRollbackPreparation.Settled(new DurableRollbackResult(false, Reason: "Child workflow generations are owned by their parent run."));
        }

        if (await TryReadKernelRollbackStateInTxAsync(conn, null, snap.RunId, cancellationToken) is { } existingRb)
        {
            return new OperatorRollbackPreparation.Settled(
                existingRb.RollbackId == request.DecisionId &&
                existingRb.Actor == request.Actor &&
                existingRb.Reason == request.Reason
                    ? new DurableRollbackResult(false, existingRb)
                    : new DurableRollbackResult(false, existingRb, Reason: "A rollback is already recorded for this workflow generation."));
        }

        var pending = await ReadPendingKernelLedgerAsync(conn, null, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        if (pending.Count == 0)
        {
            return new OperatorRollbackPreparation.Settled(new DurableRollbackResult(false, Reason: "The workflow has no completed compensable visits to roll back."));
        }

        if (snap.Status == "ReviewRequired")
        {
            return new OperatorRollbackPreparation.Settled(new DurableRollbackResult(false, Reason: "The active forward visit cannot be rolled back while awaiting operator review."));
        }

        if (snap.Status == "Running" && snap.LeaseLive)
        {
            return new OperatorRollbackPreparation.Settled(new DurableRollbackResult(false, Reason: "The active forward visit is claimed and has not yet reached a terminal boundary."));
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        var pinnedRun = run with { ActivationId = snap.DeploymentId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, snap.OriginJson, nowUtc);
        if (execution is null)
        {
            return new OperatorRollbackPreparation.Settled(new DurableRollbackResult(false, Reason: "The workflow activation is unavailable."));
        }

        if (snap.Status == "Waiting" && snap.CurrentNode is not null && execution.Table.Nodes.TryGetValue(snap.CurrentNode, out var curDef)
            && curDef.Kind == NodeKind.Fork
            && DeserializeStagedDispatch(snap.StagedJson) is { CursorId: var forkId })
        {
            if (await TryQuiesceKernelForkAsync(dataSource, conn, serviceSchema, snap.RunId, pinnedRun, snap.CurrentRev, forkId, request, cancellationToken) is { } quiesced)
            {
                return new OperatorRollbackPreparation.Settled(quiesced);
            }

            pending = await ReadPendingKernelLedgerAsync(conn, null, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        }

        return new OperatorRollbackPreparation.Ready(snap, pinnedRun, execution, pending, nowUtc);
    }

    private static async Task<WorkflowRollbackState?> ReadCommittedKernelRollbackAsync(
        NpgsqlDataSource dataSource,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await TryReadKernelRollbackStateInTxAsync(connScope.Connection, null, runId, cancellationToken);
    }

    private abstract record OperatorRollbackPreparation
    {
        private OperatorRollbackPreparation()
        {
        }

        /// <summary>The request has its answer and no step commits.</summary>
        /// <param name="Result">The answer, or null when the store has no such run.</param>
        internal sealed record Settled(DurableRollbackResult? Result) : OperatorRollbackPreparation;

        /// <summary>The first rollback step can be planned from these values and committed at the revision of the snapshot.</summary>
        internal sealed record Ready(
            OperatorRollbackSnapshot Snapshot,
            WorkflowRunIdentity PinnedRun,
            DurableCoordinator.CoordinatorExecution Execution,
            IReadOnlyList<KernelLedgerItem> Pending,
            DateTimeOffset NowUtc) : OperatorRollbackPreparation;
    }

    private sealed record OperatorRollbackSnapshot(
        Guid RunId,
        int CurrentRev,
        string Status,
        string? CurrentNode,
        bool LeaseLive,
        string DeploymentId,
        string GraphDigest,
        string? OriginJson,
        string? StagedJson,
        string StateJson,
        string LoopsJson);

    private static async ValueTask<OperatorRollbackSnapshot?> TryReadOperatorRollbackSnapshotAsync(
        NpgsqlConnection conn,
        string serviceSchema,
        WorkflowRunIdentity run,
        CancellationToken cancellationToken)
    {
        await using var rCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.revision, wr.status, wr.current_node,
                   (wr.active_work_id IS NOT NULL AND wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()),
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
            """,
            conn);
        PgParamBuilder.For(rCmd.Parameters)
            .Text(serviceSchema)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .BigInt(run.Generation);
        await using var reader = await rCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new OperatorRollbackSnapshot(
            row.Guid(0),
            row.Int32(1),
            row.String(2),
            row.StringOrNull(3),
            row.Boolean(4),
            row.String(5),
            row.String(6),
            row.StringOrNull(7),
            row.StringOrNull(8),
            row.String(9),
            row.String(10));
    }

    /// <summary>
    /// Marks the open fork of a waiting run for quiescing and records the rollback, when arms of the fork still run. The
    /// run does not move: the join wake of the fork begins the rollback when the last arm settles. No binding runs here.
    /// </summary>
    /// <returns>The accepted result, or null when the fork has no running arm and the rollback can begin now.</returns>
    private static async Task<DurableRollbackResult?> TryQuiesceKernelForkAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        Guid runId,
        WorkflowRunIdentity pinnedRun,
        int expectedRevision,
        Guid forkId,
        DurableRollbackRequest request,
        CancellationToken cancellationToken)
    {
        await using var fence = await EnterFenceAsync(dataSource, cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await fence.StageAsync(tx, cancellationToken);
        await using (var lockRun = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE run_id = $1 AND revision = $2 AND status = 'Waiting' FOR NO KEY UPDATE",
            conn,
            tx))
        {
            PgParamBuilder.For(lockRun.Parameters)
                .Uuid(runId)
                .Int(expectedRevision);
            if (await fence.ScalarInTransactionAsync(lockRun, cancellationToken) is null)
            {
                await tx.RollbackAsync(cancellationToken);
                return new DurableRollbackResult(false, Reason: "Unable to advance workflow rollback.");
            }
        }

        await using (var quiesce = new NpgsqlCommand(
            "UPDATE bifrost_server.workflow_join_barrier SET quiescing = true WHERE barrier_id = $1 AND NOT joined AND remaining_arms > 0 RETURNING remaining_arms",
            conn,
            tx))
        {
            PgParamBuilder.For(quiesce.Parameters).Uuid(forkId);
            if (await quiesce.ExecuteScalarAsync(cancellationToken) is not int)
            {
                await tx.RollbackAsync(cancellationToken);
                return null;
            }
        }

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
        await fence.CommitAsync(tx, cancellationToken);
        return new DurableRollbackResult(true, new WorkflowRollbackState(request.DecisionId, request.Reason, request.Actor, EdgeKind.Cancelled, forkId));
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
        var conn = context.Transaction.Connection ?? throw new InvalidOperationException("Transaction has no open connection.");
        var tx = context.Transaction;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        var address = request.Parent;

        var kernelWork = await TryResolveRerunParentWorkAsync(
            transactions.DataSource,
            conn,
            tx,
            serviceSchema,
            address,
            request.ParentWorkId,
            cancellationToken);
        if (kernelWork is null ||
            kernelWork.RunRow.Scope != address.Scope ||
            kernelWork.RunRow.Generation != address.Generation ||
            kernelWork.InvocationId != address.InvocationId)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.NotFound);
        }

        var (reconstructedIntent, reconstructFailure) = DurableCoordinator.TryReconstructKernelIntentStatic(activations, kernelWork).Match(
            static intent => (intent, (WorkflowCodeFailure?)null),
            static err => ((DispatchIntent?)null, (WorkflowCodeFailure?)err));
        if (reconstructFailure is not null)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        if (reconstructedIntent is not { } originalIntent ||
            !await access.AllowsAsync(principal, originalIntent, request, cancellationToken))
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.NotFound);
        }

        if (await HasRerunDecisionCollisionAsync(conn, tx, address.Tenant, request.DecisionId, request.ParentWorkId, cancellationToken))
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
        }

        if (await TryReadExistingWorkRerunResultAsync(conn, tx, request, principal, address, cancellationToken) is { } existingResult)
        {
            return existingResult;
        }

        if (request.ExpectedWorkRevision != 1)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
        }

        var row = kernelWork.RunRow;
        if (originalIntent.Executable is null ||
            WorkflowProgramResolver.For(activations).FindPinnedActivation(row.Tenant, row.ActivationId, row.GraphDigest) is not { } activation ||
            !activation.Manifest.Workers.Contains(originalIntent.Executable) ||
            routes.Find(row.GraphDigest, originalIntent.Job) is not { } route)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        var lockedRun = await TryLockRunForWorkRerunAsync(conn, tx, WorkflowRunDocument.Key(originalIntent.Run), cancellationToken);
        if (lockedRun is not { } locked)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.NotFound);
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        if (originalIntent.AdmissionDeadline <= nowUtc)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.DeadlineElapsed);
        }

        bool isCancelled = kernelWork.TerminalOutcome == AllocationOutcomeKind.Cancelled &&
            locked.Status is "Cancelled" or "Stopped";
        bool isReview = locked.Status == "ReviewRequired" &&
            !string.IsNullOrEmpty(kernelWork.StepNode);

        if (!isCancelled && !isReview)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        Guid inheritedEffectId = kernelWork.StepStaged?.InheritedEffectId
            ?? (Guid.TryParseExact(kernelWork.StepEffectScope ?? row.CurrentEffectScope, "N", out var parsedEff) ? parsedEff : kernelWork.InvocationId);

        var eligibility = isCancelled
            ? await ValidateCancelledWorkRerunAsync(context, request, kernelWork, row, locked.StopDecisionId, cancellationToken)
            : await ValidateReviewWorkRerunAsync(context, request, kernelWork, row, originalIntent, inheritedEffectId, effects, journal, nowUtc, cancellationToken);
        if (!eligibility.Eligible)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        Guid rootWork = await ResolveRootWorkIdAsync(conn, tx, request.ParentWorkId, cancellationToken);
        return await StageIssuedKernelWorkRerunAsync(
            conn,
            tx,
            context,
            serviceSchema,
            principal,
            request,
            kernelWork,
            originalIntent,
            route.Pool,
            inheritedEffectId,
            eligibility.Transfer,
            rootWork,
            isCancelled,
            nowUtc,
            cancellationToken);
    }

    private static async ValueTask<ResolvedKernelWork?> TryResolveRerunParentWorkAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        DispatchAddress address,
        Guid parentWorkId,
        CancellationToken cancellationToken)
    {
        var kernelWork = await TryResolveKernelWorkByWorkIdAsync(
            dataSource,
            conn,
            tx,
            serviceSchema,
            address.Tenant,
            parentWorkId,
            cancellationToken);
        if (kernelWork is not null)
        {
            return kernelWork;
        }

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
        PgParamBuilder.For(priorMatchCmd.Parameters)
            .Uuid(parentWorkId)
            .Text(serviceSchema)
            .Text(address.Tenant)
            .Text(address.Scope)
            .BigInt(address.Generation)
            .Uuid(address.InvocationId);
        if (await priorMatchCmd.ExecuteScalarAsync(cancellationToken) is null)
        {
            return null;
        }

        var byInv = await TryResolveKernelWorkByInvocationIdAsync(
            dataSource,
            conn,
            tx,
            serviceSchema,
            address.Tenant,
            address.InvocationId,
            cancellationToken);
        return byInv is not null ? byInv with { WorkId = parentWorkId } : null;
    }

    private static async ValueTask<bool> HasRerunDecisionCollisionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string tenant,
        Guid decisionId,
        Guid parentWorkId,
        CancellationToken cancellationToken)
    {
        await using var decCollisionCmd = new NpgsqlCommand(
            "SELECT parent_work_id FROM bifrost_server.workflow_work_rerun WHERE tenant = $1 AND decision_id = $2",
            conn,
            tx);
        PgParamBuilder.For(decCollisionCmd.Parameters)
            .Text(tenant)
            .Uuid(decisionId);
        return await decCollisionCmd.ExecuteScalarAsync(cancellationToken) is Guid otherParent && otherParent != parentWorkId;
    }

    private static async ValueTask<WorkflowWorkRerunResult?> TryReadExistingWorkRerunResultAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        WorkflowWorkRerun request,
        RemoteJobPrincipal principal,
        DispatchAddress address,
        CancellationToken cancellationToken)
    {
        await using var priorCmd = new NpgsqlCommand(
            """
            SELECT decision_id, expected_work_revision, actor, reason, root_work_id, child_scope,
                   child_invocation_id, child_work_id, parent_outcome_revision, external_case_id,
                   external_case_revision, issued_at
            FROM bifrost_server.workflow_work_rerun
            WHERE parent_work_id = $1
            """,
            conn,
            tx);
        PgParamBuilder.For(priorCmd.Parameters).Uuid(request.ParentWorkId);
        await using var reader = await priorCmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        Guid savedDecId = row.Guid(0);
        long savedExpRev = row.Int64(1);
        string savedActor = row.String(2);
        string savedReason = row.String(3);
        Guid rootWorkId = row.Guid(4);
        string childScope = row.String(5);
        Guid childInvId = row.Guid(6);
        Guid priorChildWorkId = row.Guid(7);
        long parentOutRev = row.Int64(8);
        Guid? extCase = row.GuidOrNull(9);
        long? extRev = row.Int64OrNull(10);
        DateTimeOffset issuedAt = row.DateTimeOffset(11);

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

    private static async ValueTask<(string Status, Guid? StopDecisionId)?> TryLockRunForWorkRerunAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var lockRunCmd = new NpgsqlCommand(
            "SELECT status, stop_decision_id FROM bifrost_server.workflow_run WHERE run_id = $1 FOR UPDATE",
            conn,
            tx);
        PgParamBuilder.For(lockRunCmd.Parameters).Uuid(runId);
        await using var lockReader = await lockRunCmd.ExecuteReaderAsync(cancellationToken);
        if (!await lockReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(lockReader);
        return (row.String(0), row.GuidOrNull(1));
    }

    private static async ValueTask<(bool Eligible, WorkflowEffectTransfer? Transfer)> ValidateCancelledWorkRerunAsync(
        WorkflowTransactionContext context,
        WorkflowWorkRerun request,
        ResolvedKernelWork kernelWork,
        StoredKernelRunRow row,
        Guid? lockedStopDecisionId,
        CancellationToken cancellationToken)
    {
        if (request.ExternalEffect is not null ||
            kernelWork.StepStaged?.EffectTransfer is not null ||
            kernelWork.Attempt > 0 ||
            lockedStopDecisionId is null ||
            TryParseForkArmScope(row.Scope, out _, out _, out _) ||
            row.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
            await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, request.Parent, cancellationToken, unclaimed: true))
        {
            return (false, null);
        }

        return (true, null);
    }

    private static async ValueTask<(bool Eligible, WorkflowEffectTransfer? Transfer)> ValidateReviewWorkRerunAsync(
        WorkflowTransactionContext context,
        WorkflowWorkRerun request,
        ResolvedKernelWork kernelWork,
        StoredKernelRunRow row,
        DispatchIntent originalIntent,
        Guid inheritedEffectId,
        IWorkerEffectPlan? effects,
        WorkflowEffectJournal? journal,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        if (effects is null || journal is null || originalIntent.Executable is null)
        {
            return (false, null);
        }

        var address = request.Parent;
        var isoReq = new IsolatedWorkerRequest(
            Guid.CreateVersion7(),
            address,
            inheritedEffectId,
            row.ActivationId,
            originalIntent.Executable,
            originalIntent.InputSchema,
            originalIntent.ResultSchema,
            DetachedJson.ParseElement(originalIntent.InputBytes.AsSpan()),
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
            if (manifest is not { Count: 1 })
            {
                return (false, null);
            }

            var declaredIntent = manifest.Single();
            if (declaredIntent.Key.OccurrenceId != inheritedEffectId ||
                (priorTransfer is not null && (priorTransfer.CaseId != reviewed.CaseId || priorTransfer.Intent != declaredIntent)))
            {
                return (false, null);
            }

            var transfer = await journal.VerifyTransferAsync(
                context,
                priorTransfer?.Original ?? address,
                priorTransfer?.OriginalWorkId ?? request.ParentWorkId,
                reviewed,
                declaredIntent,
                cancellationToken);
            return transfer is not null ? (true, transfer) : (false, null);
        }

        if (kernelWork.StepStaged?.EffectTransfer is not null ||
            manifest is not { Count: 0 } ||
            await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken))
        {
            return (false, null);
        }

        return (true, null);
    }

    private static async ValueTask<Guid> ResolveRootWorkIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid parentWorkId,
        CancellationToken cancellationToken)
    {
        await using var rootLookup = new NpgsqlCommand(
            "SELECT root_work_id FROM bifrost_server.workflow_work_rerun WHERE child_work_id = $1 LIMIT 1",
            conn,
            tx);
        PgParamBuilder.For(rootLookup.Parameters).Uuid(parentWorkId);
        return await rootLookup.ExecuteScalarAsync(cancellationToken) is Guid foundRoot ? foundRoot : parentWorkId;
    }

    private static async Task<WorkflowWorkRerunResult> StageIssuedKernelWorkRerunAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        WorkflowTransactionContext context,
        string serviceSchema,
        RemoteJobPrincipal principal,
        WorkflowWorkRerun request,
        ResolvedKernelWork kernelWork,
        DispatchIntent originalIntent,
        string pool,
        Guid inheritedEffectId,
        WorkflowEffectTransfer? transfer,
        Guid rootWork,
        bool forkNewRun,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        var row = kernelWork.RunRow;
        var address = request.Parent;
        Guid childInvocationId = Guid.CreateVersion7();
        Guid childWorkId = Guid.CreateVersion7();
        Guid childCursorId = Guid.CreateVersion7();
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
                EmbeddedKernelStagedDispatch.CompactKey(childInvocationId, replacementIntent.OperationKey),
                replacementIntent.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                InheritedEffectId: inheritedEffectId,
                EffectTransfer: transfer),
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        string effectScope = inheritedEffectId.ToString("N");

        bool advanced = forkNewRun
            ? await SeedAndAdvanceForkedRerunRunAsync(
                conn,
                tx,
                serviceSchema,
                address.Tenant,
                row,
                targetRunIdentity,
                targetScope,
                replacementIntent.OperationKey,
                kernelWork,
                effectScope,
                stagedJson,
                nowUtc,
                cancellationToken)
            : await AdvanceReviewRerunRunAsync(
                conn,
                tx,
                row,
                kernelWork,
                effectScope,
                stagedJson,
                nowUtc,
                cancellationToken);
        if (!advanced)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
        }

        await EnqueueRerunWorkInTxAsync(
            conn,
            tx,
            pool,
            address.Tenant,
            row.WorkflowName,
            row.WorkflowVersion,
            targetScope,
            childInvocationId,
            nowUtc,
            childWorkId,
            cancellationToken);

        const long parentOutcomeRev = 2;
        await InsertWorkRerunReceiptInTxAsync(
            conn,
            tx,
            serviceSchema,
            principal.ActorId,
            request,
            row,
            rootWork,
            targetScope,
            childInvocationId,
            childWorkId,
            childCursorId,
            parentOutcomeRev,
            nowUtc,
            cancellationToken);

        context.StageQueuedCarrierWake(pool);

        var issuedReceipt = new WorkflowWorkRerunReceipt(
            new WorkflowWorkLineage(request.ParentWorkId, rootWork),
            replacementIntent.Address,
            new AllocationReceipt(childInvocationId, childWorkId, nowUtc),
            parentOutcomeRev);
        return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Issued, issuedReceipt);
    }

    private static async Task<bool> SeedAndAdvanceForkedRerunRunAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string tenant,
        StoredKernelRunRow row,
        WorkflowRunIdentity targetRunIdentity,
        string targetScope,
        string? operationKey,
        ResolvedKernelWork kernelWork,
        string effectScope,
        string stagedJson,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        string originJson = row.Origin is not null
            ? JsonSerializer.Serialize(row.Origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin)
            : string.Empty;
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
            tenant,
            forkedKernelRun,
            forkedRunId,
            operationKey,
            originJson,
            kernelWork.StepStateJson,
            row.LoopsJson,
            cancellationToken);
        if (!seeded)
        {
            return false;
        }

        await using var updForked = new NpgsqlCommand(
            """
            WITH upd AS (
                UPDATE bifrost_server.workflow_run
                SET revision = 1,
                    status = 'Running',
                    current_node = $2,
                    current_effect_scope = $3,
                    staged_dispatch = $4,
                    updated_at = $5
                WHERE run_id = $1
                RETURNING run_id
            )
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT upd.run_id, 1, 1, $2, $3, $6, $7, $4, $5
            FROM upd
            """,
            conn,
            tx);
        PgParamBuilder.For(updForked.Parameters)
            .Uuid(forkedRunId)
            .Text(kernelWork.StepNode)
            .Text(effectScope)
            .Text(stagedJson)
            .TimestampTz(nowUtc)
            .Text(kernelWork.StepStateJson)
            .Text(string.IsNullOrWhiteSpace(row.LoopsJson) ? "{}" : row.LoopsJson);
        await updForked.ExecuteNonQueryAsync(cancellationToken);
        return true;
    }

    private static async Task<bool> AdvanceReviewRerunRunAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        StoredKernelRunRow row,
        ResolvedKernelWork kernelWork,
        string effectScope,
        string stagedJson,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        await using var updReview = new NpgsqlCommand(
            """
            WITH upd AS (
                UPDATE bifrost_server.workflow_run
                SET revision = $2 + 1,
                    status = 'Running',
                    current_node = $3,
                    current_effect_scope = $4,
                    staged_dispatch = $5,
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
            SELECT upd.run_id, $2 + 1, $9, $3, $4, $7, $8, $5, $6
            FROM upd
            RETURNING run_id
            """,
            conn,
            tx);
        PgParamBuilder.For(updReview.Parameters)
            .Uuid(row.RunId)
            .Int(row.Revision)
            .Text(kernelWork.StepNode)
            .Text(effectScope)
            .Text(stagedJson)
            .TimestampTz(nowUtc)
            .Text(kernelWork.StepStateJson)
            .Text(string.IsNullOrWhiteSpace(row.LoopsJson) ? "{}" : row.LoopsJson)
            .BigInt(row.Generation);
        return await updReview.ExecuteScalarAsync(cancellationToken) is not null;
    }

    private static async Task EnqueueRerunWorkInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string pool,
        string tenant,
        string workflowName,
        int workflowVersion,
        string targetScope,
        Guid childInvocationId,
        DateTimeOffset nowUtc,
        Guid childWorkId,
        CancellationToken cancellationToken)
    {
        await using var enqueueCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind, reserved_work_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, 3, $8)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = NULL,
                queue_kind = 3,
                reserved_work_id = EXCLUDED.reserved_work_id
            """,
            conn,
            tx);
        PgParamBuilder.For(enqueueCmd.Parameters)
            .Text(pool)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(targetScope)
            .Uuid(childInvocationId)
            .TimestampTz(nowUtc)
            .Uuid(childWorkId);
        await enqueueCmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task InsertWorkRerunReceiptInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string actorId,
        WorkflowWorkRerun request,
        StoredKernelRunRow row,
        Guid rootWork,
        string targetScope,
        Guid childInvocationId,
        Guid childWorkId,
        Guid childCursorId,
        long parentOutcomeRev,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        await using var recCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_work_rerun
                (parent_work_id, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                 parent_invocation_id, decision_id, expected_work_revision, actor, reason, root_work_id,
                 child_scope, child_invocation_id, child_work_id, child_cursor_id, parent_outcome_revision,
                 external_case_id, external_case_revision, issued_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
            """,
            conn,
            tx);
        PgParamBuilder.For(recCmd.Parameters)
            .Uuid(request.ParentWorkId)
            .Text(serviceSchema)
            .Text(request.Parent.Tenant)
            .Text(row.WorkflowName)
            .Int(row.WorkflowVersion)
            .Text(row.Scope)
            .BigInt(row.Generation)
            .Uuid(request.Parent.InvocationId)
            .Uuid(request.DecisionId)
            .BigInt(request.ExpectedWorkRevision)
            .Text(actorId)
            .Text(request.Reason)
            .Uuid(rootWork)
            .Text(targetScope)
            .Uuid(childInvocationId)
            .Uuid(childWorkId)
            .Uuid(childCursorId)
            .BigInt(parentOutcomeRev)
            .Uuid(request.ExternalEffect?.CaseId)
            .BigInt(request.ExternalEffect?.Revision)
            .TimestampTz(nowUtc);
        await recCmd.ExecuteNonQueryAsync(cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(runId)
            .Text(serviceSchema)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope)
            .BigInt(run.Generation)
            .Uuid(rollbackId)
            .Text(actor)
            .Text(reason)
            .Text(finalOutcome)
            .Uuid(quiescingForkId)
            .BigInt(activeStepOrd)
            .Uuid(activeCompInv)
            .Int(activeAttempt)
            .Bool(completed);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<WorkflowRollbackState?> TryReadKernelRollbackStateInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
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
        PgParamBuilder.For(cmd.Parameters).Uuid(runId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        EdgeKind finalEdge = row.String(3) switch
        {
            "Failed" or "Failure" => EdgeKind.Failure,
            "Superseded" => EdgeKind.Superseded,
            _ => EdgeKind.Cancelled,
        };
        return new WorkflowRollbackState(
            row.Guid(0),
            row.String(1),
            row.StringOrNull(2),
            finalEdge,
            row.GuidOrNull(4),
            row.Int64OrNull(5),
            row.GuidOrNull(6),
            row.Int32(7),
            row.Boolean(8));
    }

    /// <summary>
    /// Decides whether a kernel visit owns the carrier lease of an effect claim (defect B-16). The caller already holds
    /// the generation row. The first statement locks the run row of the claim and returns its lease expiry, so a writer
    /// of the lease makes the decision wait. The second statement samples the clock once, after the lock. An expiry
    /// equal to the sample is stale, and the decision takes no time from the caller.
    /// </summary>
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

        await using var batch = new NpgsqlBatch(conn, context.Transaction);
        var cmd = new NpgsqlBatchCommand(
            """
            SELECT wr.staged_dispatch::text, wr.lease_expires_at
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
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr.tenant
                    AND g.scope = wr.scope
                    AND g.generation = $3)
            LIMIT 1
            FOR NO KEY UPDATE OF wr
            """);
        PgParamBuilder.For(cmd.Parameters)
            .Text(claim.Address.Tenant)
            .Text(claim.Address.Scope)
            .BigInt(claim.Address.Generation)
            .Uuid(claim.WorkId)
            .Uuid(claim.Address.InvocationId)
            .Uuid(claim.LeaseId);
        batch.BatchCommands.Add(cmd);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT clock_timestamp()"));

        string? stagedJson = null;
        DateTime? expiry = null;
        await using (var reader = await batch.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                var row = PgRowReader.Over(reader);
                stagedJson = row.StringOrNull(0);
                expiry = row.StructOrNull<DateTime>(1);
            }

            _ = await reader.NextResultAsync(cancellationToken);
            _ = await reader.ReadAsync(cancellationToken);
            var now = PgRowReader.Over(reader).Value<DateTime>(0);
            if (expiry is not { } value || value <= now)
            {
                return (false, null);
            }
        }

        WorkflowEffectTransfer? transfer = DeserializeStagedDispatch(stagedJson)?.EffectTransfer;
        return (true, transfer);
    }
}
