// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.Composition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using Bifrost.Collections;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// The composition protocol of the embedded host (DR-8): children and fork arms start through
/// <c>start_children_v1</c>, a child or an arm that ends settles on its link or barrier in its own commit, and a
/// parent is planned from one snapshot when its run-ready row is served.
/// </summary>
/// <remarks>
/// <para>
/// The host plans every child and arm before the kernel call, with no transaction open: the input of each child, its
/// first position and its pool. The kernel function makes the ownership decision and inserts the new runs, so the
/// transition locks one existing run.
/// </para>
/// <para>
/// A child or an arm whose first position is a dispatch is inserted at that dispatch with its staged dispatch. Any
/// other first position (a wait, a subworkflow, a fork, an end) is inserted with no staged dispatch. The pool that
/// claims the start row of that run plans the position under the lease and commits it as the first transition of the
/// run (<see cref="EmbeddedWorkflowKernelService"/>). An arm that ends at its entry is not a run: the join plans it
/// again from the state of the fork checkpoint, with the same pure walk.
/// </para>
/// </remarks>
internal static partial class EmbeddedWorkflowKernelStore
{
    /// <summary>The number of compositions that one transition can fold: a fork whose arms all end at entry, or a child set that is complete.</summary>
    private const int MaxFoldedCompositions = 64;

    /// <summary>
    /// Gives the settlement of a run that ends as a child or as a fork arm: the side record that writes its outcome on
    /// the link or the barrier of its parent in the commit of the end (defect B-2).
    /// </summary>
    /// <param name="scope">The scope of the run that ends.</param>
    /// <param name="status">The final status of the run.</param>
    /// <returns>The side record, or null for a run that is no child and no arm, or for a status that is not final.</returns>
    internal static WorkflowKernel.KernelSideRecord? SettlementOf(string scope, string status)
    {
        WorkflowKernel.RunEnd? end = status switch
        {
            "Succeeded" => WorkflowKernel.RunEnd.Completed,
            "Failed" or "TimedOut" => WorkflowKernel.RunEnd.Failed,
            "Cancelled" or "Stopped" => WorkflowKernel.RunEnd.Cancelled,
            _ => null,
        };
        if (end is not { } outcome || !IsCascadingChildOrForkArmScope(scope))
        {
            return null;
        }

        if (TryParseForkArmScope(scope, out _, out Guid barrier, out int armIndex))
        {
            return WorkflowKernel.KernelSideRecord.ArmSettled(WorkflowKernel.VisitId.From(barrier), armIndex, outcome);
        }

        return TryExtractChildCallId(scope) is { } call
            ? WorkflowKernel.KernelSideRecord.ChildSettled(WorkflowKernel.ChildCallId.From(call), outcome)
            : null;
    }

    /// <summary>Reads the outcome word of a link or of an arm outcome row as the edge that the program folds.</summary>
    internal static EdgeKind OutcomeEdge(string? outcome) => outcome switch
    {
        "Completed" or "Success" or "Succeeded" => EdgeKind.Success,
        "Cancelled" => EdgeKind.Cancelled,
        _ => EdgeKind.Failure,
    };

    /// <summary>
    /// Releases an inline-transferred parent join lease back to a <c>QueueKindRunReady</c> (<c>6</c>) row when the post-join
    /// continuation cannot execute inline (for example, because it requires rollback or multi-child composition).
    /// </summary>
    internal static async Task ReleaseUnfoldedParentJoinLeaseAsync(
        NpgsqlDataSource dataSource,
        string pool,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid barrierId,
        Guid parentWorkId,
        Guid parentLeaseId,
        CancellationToken cancellationToken)
    {
        using var columns = PooledUnnestBatch.Open();
        using var tenants = columns.Rent<string>(1);
        using var names = columns.Rent<string>(1);
        using var versions = columns.Rent<int>(1);
        using var scopes = columns.Rent<string>(1);
        using var workIds = columns.Rent<Guid>(1);
        using var leaseIds = columns.Rent<Guid>(1);
        using var pools = columns.Rent<string>(1);
        using var barriers = columns.Rent<Guid>(1);
        tenants[0] = tenant;
        names[0] = workflowName;
        versions[0] = workflowVersion;
        scopes[0] = scope;
        workIds[0] = parentWorkId;
        leaseIds[0] = parentLeaseId;
        pools[0] = pool;
        barriers[0] = barrierId;

        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var tx = await connScope.Connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            WITH req AS MATERIALIZED (
                SELECT u.tenant, u.workflow_name, u.workflow_version, u.scope, u.work_id, u.lease_id, u.pool, u.barrier_id
                FROM unnest($1::text[], $2::text[], $3::integer[], $4::text[], $5::uuid[], $6::uuid[], $7::text[], $8::uuid[])
                     AS u(tenant, workflow_name, workflow_version, scope, work_id, lease_id, pool, barrier_id)
            ),
            locked_run AS MATERIALIZED (
                SELECT wr.run_id, req.tenant, req.workflow_name, req.workflow_version, req.scope, req.work_id, req.pool, req.barrier_id
                FROM req
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = req.tenant
                 AND wr.workflow_name = req.workflow_name
                 AND wr.workflow_version = req.workflow_version
                 AND wr.scope >= req.scope
                 AND wr.scope <= req.scope
                 AND wr.status = 'Running'
                 AND wr.active_work_id = req.work_id
                 AND wr.lease_id = req.lease_id
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                FOR NO KEY UPDATE OF wr
            ),
            del_slot AS MATERIALIZED (
                DELETE FROM bifrost_server.workflow_slot AS s
                USING locked_run AS lr
                WHERE s.tenant = lr.tenant AND s.work_id = lr.work_id
                RETURNING s.pool, s.tenant
            ),
            agg_pool AS (
                SELECT ds.pool, count(*)::integer AS cnt
                FROM del_slot AS ds
                GROUP BY ds.pool
            ),
            dec_pool AS (
                UPDATE bifrost_allocation.pool AS p
                SET active_count = greatest(0, p.active_count - ap.cnt)
                FROM agg_pool AS ap
                WHERE p.pool = ap.pool
            ),
            agg_tenant AS (
                SELECT ds.pool, ds.tenant, count(*)::integer AS cnt
                FROM del_slot AS ds
                GROUP BY ds.pool, ds.tenant
            ),
            dec_tenant AS (
                UPDATE bifrost_allocation.pool_tenant_active AS pta
                SET active_count = greatest(0, pta.active_count - at.cnt)
                FROM agg_tenant AS at
                WHERE pta.pool = at.pool AND pta.tenant = at.tenant
            ),
            upd_run AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET status = 'Waiting',
                    active_work_id = NULL,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = clock_timestamp()
                FROM locked_run AS lr
                WHERE wr.run_id = lr.run_id
                RETURNING lr.pool, lr.tenant, lr.workflow_name, lr.workflow_version, lr.scope, lr.barrier_id
            )
            INSERT INTO bifrost_server.workflow_queue AS q (
                pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT ur.pool, ur.tenant, ur.workflow_name, ur.workflow_version, ur.scope, ur.barrier_id, clock_timestamp(), clock_timestamp(), 6::smallint
            FROM upd_run AS ur
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = EXCLUDED.not_before,
                queue_kind = 6
            """,
            connScope.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, tenants)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, names)
            .Array(NpgsqlTypes.NpgsqlDbType.Integer, versions)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, scopes)
            .Array(NpgsqlTypes.NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlTypes.NpgsqlDbType.Uuid, leaseIds)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, pools)
            .Array(NpgsqlTypes.NpgsqlDbType.Uuid, barriers);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
    }

    /// <summary>
    /// Plans the composition that <paramref name="transition"/> enters. It runs the functions of the program and sends
    /// nothing to the store, so the caller holds no transaction while it runs (DR-8).
    /// </summary>
    /// <param name="activations">The activations of the host.</param>
    /// <param name="routes">The dispatch routes of the host.</param>
    /// <param name="terminalMessages">The projection of terminal messages, or null.</param>
    /// <param name="defaultPool">The pool of the parent wake and of a child that names no pool.</param>
    /// <param name="expectedRevision">The revision of the parent before the composition transition.</param>
    /// <param name="runOriginJson">The origin of the parent, which each child keeps.</param>
    /// <param name="transition">The transition that enters a subworkflow node or a fork. Its side records, such as the ledger entry of the job that led to it, commit with the plan.</param>
    /// <param name="now">The recorded instant of the plan.</param>
    /// <param name="composesFromRevision">
    /// The revision from which the composition command runs, when it is not <paramref name="expectedRevision"/>: an
    /// input that is applied first moves the run one revision. It only names the ids of the calls and of the wait.
    /// </param>
    /// <returns>
    /// The start of the children, or the transition that follows when the composition starts no run: a fork whose arms
    /// all end at entry, or a child set that is complete at once. Null when the program does not hold the node.
    /// </returns>
    internal static KernelCompositionPlan? PlanKernelComposition(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DurableTerminalMessages? terminalMessages,
        string defaultPool,
        int expectedRevision,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition,
        DateTimeOffset now,
        int? composesFromRevision = null)
    {
        var current = transition;
        int idRevision = checked((composesFromRevision ?? expectedRevision) + 1);
        List<WorkflowKernel.KernelSideRecord>? carried = transition.SideRecords is { Count: > 0 } incoming ? [.. incoming] : null;
        List<IOutboxFlushHandle>? wakes = null;
        for (int hop = 0; hop < MaxFoldedCompositions; hop++)
        {
            if (!EntersComposition(current))
            {
                return FinalizeFoldedComposition(transition, current, carried, wakes);
            }

            var parent = DurableCoordinator.CreateKernelExecutionStatic(activations, current.RunIdentity, runOriginJson, now);
            if (parent is null || current.NextNode is not { } nextNode || !parent.Table.Nodes.TryGetValue(nextNode, out var node))
            {
                return null;
            }

            using var hopBudget = DurableCoordinator.BeginTransitionBudget(parent.Bindings);
            var hopPlan = current.WaitKind == KernelWaitKind.Subworkflow
                ? PlanSubworkflowCompositionHop(
                    activations, routes, defaultPool, parent, current, nextNode, node, expectedRevision, idRevision, runOriginJson, carried, wakes, now)
                : PlanForkCompositionHop(
                    activations, routes, terminalMessages, defaultPool, parent, current, nextNode, expectedRevision, runOriginJson, ref carried, ref wakes, now);
            if (hopPlan is null)
            {
                return null;
            }

            if (hopPlan is KernelCompositionPlan.Folded next)
            {
                current = next.Transition;
                continue;
            }

            return hopPlan;
        }

        throw new InvalidOperationException("One transition folded more compositions than the limit allows.");
    }

    private static KernelCompositionPlan.Folded FinalizeFoldedComposition(
        DurableCoordinator.EmbeddedKernelTransition initial,
        DurableCoordinator.EmbeddedKernelTransition current,
        List<WorkflowKernel.KernelSideRecord>? carried,
        List<IOutboxFlushHandle>? wakes)
    {
        if (carried is { Count: > 0 } && !ReferenceEquals(current, initial))
        {
            current.Carry(carried);
        }

        return new KernelCompositionPlan.Folded(current, wakes ?? []);
    }

    private static KernelCompositionPlan? PlanSubworkflowCompositionHop(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        DurableCoordinator.CoordinatorExecution parent,
        DurableCoordinator.EmbeddedKernelTransition current,
        string nextNode,
        NodeDefinition node,
        int expectedRevision,
        int idRevision,
        string? runOriginJson,
        List<WorkflowKernel.KernelSideRecord>? carried,
        List<IOutboxFlushHandle>? wakes,
        DateTimeOffset now)
    {
        if (node.Subworkflow is not { } link)
        {
            return null;
        }

        if (link.MaxOutstanding is { } limit)
        {
            var set = PlanKernelChildSet(
                activations, routes, defaultPool, parent, current.RunIdentity, expectedRevision, idRevision, nextNode, link, limit,
                current.StateElement, current.LoopIterations, runOriginJson, [], consumed: null, now);
            if (set is null)
            {
                return null;
            }

            return set is KernelCompositionPlan.Folded ? set : Carrying(set, carried, wakes);
        }

        Guid call = DurableCoordinator.ChildCallId(current.RunIdentity, idRevision, nextNode);
        JsonElement input = WorkflowCodeGateway.InvokeCloned(parent.Bindings, link.Input, [current.StateElement], "child-input").Match(
            static value => value,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });
        if (input.ValueKind == JsonValueKind.Undefined)
        {
            throw new InvalidOperationException("The subworkflow input must be valid state for the pinned schema.");
        }

        var child = PlanKernelChild(activations, routes, defaultPool, current.RunIdentity, link.Workflow, call, itemKey: null, input, runOriginJson, now);
        if (child is null)
        {
            return null;
        }

        return Carrying(
            new KernelCompositionPlan.Start(
                WorkflowKernel.Composition.Children(WorkflowKernel.VisitId.From(call)),
                nextNode,
                current.StateJson,
                current.LoopsJson,
                [child.Value.Run],
                child.Value.FirstIntent,
                Consumed: null,
                MembersJson: null,
                parent.Activation.Manifest),
            carried,
            wakes);
    }

    private static KernelCompositionPlan? PlanForkCompositionHop(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DurableTerminalMessages? terminalMessages,
        string defaultPool,
        DurableCoordinator.CoordinatorExecution parent,
        DurableCoordinator.EmbeddedKernelTransition current,
        string nextNode,
        int expectedRevision,
        string? runOriginJson,
        ref List<WorkflowKernel.KernelSideRecord>? carried,
        ref List<IOutboxFlushHandle>? wakes,
        DateTimeOffset now)
    {
        var fork = DurableCoordinator.FindCachedFork(parent.Table, nextNode)
            ?? throw new InvalidOperationException("The fork does not have a compiled all-terminal join.");
        if (fork.Arms.Length > 32)
        {
            throw new InvalidOperationException("A durable fork supports at most 32 declared arms.");
        }

        Guid barrier = current.PreparedInvocationId ?? Guid.CreateVersion7();
        var arms = new List<WorkflowKernel.ChildRunStart>(fork.Arms.Length);
        var states = ImmutableArray.CreateBuilder<KernelForkArmOutcome>(fork.Arms.Length);
        DispatchIntent? firstIntent = null;
        for (int index = 0; index < fork.Arms.Length; index++)
        {
            if (!TryPlanForkArmHop(
                activations,
                routes,
                terminalMessages,
                defaultPool,
                parent,
                current,
                fork,
                barrier,
                index,
                expectedRevision,
                runOriginJson,
                now,
                arms,
                states,
                ref firstIntent,
                ref carried,
                ref wakes))
            {
                return null;
            }
        }

        if (arms.Count > 0)
        {
            return Carrying(
                new KernelCompositionPlan.Start(
                    WorkflowKernel.Composition.Fork(WorkflowKernel.VisitId.From(barrier), fork.Join),
                    nextNode,
                    current.StateJson,
                    current.LoopsJson,
                    arms,
                    firstIntent,
                    Consumed: null,
                    MembersJson: null,
                    parent.Activation.Manifest),
                carried,
                wakes);
        }

        var joinFunction = parent.Table.Nodes[fork.Join].Function
            ?? throw new InvalidOperationException("Compiled fork join node is missing its merge binding.");
        JsonElement merged = DurableCoordinator.InvokeJoinMerge(
            parent.Bindings, joinFunction, current.StateElement, states.MoveToImmutable());
        var afterJoin = DurableCoordinator.ResolveKernelCursorStatic(
            parent, parent.Table.FindEdge(fork.Join, EdgeKind.Next)?.Target, merged, current.LoopIterations, stateAlreadyCloned: true);
        var joined = DurableCoordinator.PlanResolvedKernelCursorStatic(
            parent, routes, expectedRevision, current.RunIdentity, afterJoin.Node, afterJoin.State, afterJoin.Iterations, now,
            terminalEndNode: afterJoin.End);
        return joined is null ? null : new KernelCompositionPlan.Folded(joined, []);
    }

    private static bool TryPlanForkArmHop(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DurableTerminalMessages? terminalMessages,
        string defaultPool,
        DurableCoordinator.CoordinatorExecution parent,
        DurableCoordinator.EmbeddedKernelTransition current,
        WorkflowForkPlan fork,
        Guid barrier,
        int index,
        int expectedRevision,
        string? runOriginJson,
        DateTimeOffset now,
        List<WorkflowKernel.ChildRunStart> arms,
        ImmutableArray<KernelForkArmOutcome>.Builder states,
        ref DispatchIntent? firstIntent,
        ref List<WorkflowKernel.KernelSideRecord>? carried,
        ref List<IOutboxFlushHandle>? wakes)
    {
        var resolved = DurableCoordinator.ResolveKernelCursorStatic(parent, fork.Arms[index].Entry, current.StateElement, current.LoopIterations);
        if (EndsAtEntry(resolved.Node, fork.Join))
        {
            states.Add(new KernelForkArmOutcome(fork.Arms[index].Label, resolved.State, "succeeded"));
            if (resolved.End is { } end
                && ProjectKernelArmMessage(terminalMessages, parent, current.RunIdentity, expectedRevision + 1, resolved.State, current.LoopIterations, end, fork.Arms[index].Label) is { } message)
            {
                (carried ??= []).Add(message.Record);
                (wakes ??= []).Add(message.Wake);
            }

            return true;
        }

        string scope = string.Create(CultureInfo.InvariantCulture, $"{current.RunIdentity.Scope}{ForkScopeMarker}{barrier:N}:{index}");
        var armIdentity = current.RunIdentity with { Scope = scope, Generation = 1 };
        var armExecution = DurableCoordinator.CreateKernelExecutionStatic(activations, armIdentity, runOriginJson, now);
        var first = armExecution is null
            ? null
            : DurableCoordinator.PlanResolvedKernelCursorStatic(armExecution, routes, 0, armIdentity, resolved.Node, resolved.State, resolved.Iterations, now);
        if (first is null)
        {
            return false;
        }

        firstIntent ??= first.NextIntent;
        arms.Add(PositionOf(
            WorkflowKernel.ChildRunStart.Arm(
                KeyOf(armIdentity),
                WorkflowRunDocument.Key(armIdentity),
                index,
                WorkflowKernel.InvocationId.From(first.HasDispatch ? first.PreparedInvocationId ?? Guid.CreateVersion7() : Guid.CreateVersion7()),
                armIdentity.ActivationId ?? string.Empty,
                armIdentity.GraphDigest,
                first.StateJson),
            first,
            defaultPool,
            runOriginJson));
        return true;
    }

    /// <summary>
    /// Sends the planned start of children or arms: one exchange that commits the state of the parent, its links or
    /// its barrier, the new runs and their start queue rows.
    /// </summary>
    /// <param name="kernel">The kernel that sends the call.</param>
    /// <param name="dataSource">The store, which records the activation of the children one time, or null in a caller transaction.</param>
    /// <param name="serviceSchema">The service schema of the host.</param>
    /// <param name="pool">The pool of the parent wake.</param>
    /// <param name="tenant">The tenant.</param>
    /// <param name="run">The parent run.</param>
    /// <param name="expectedRevision">The revision of the parent before the transition.</param>
    /// <param name="claim">The step lease of the parent, or null for a parent that holds no lease.</param>
    /// <param name="plan">The planned start.</param>
    /// <param name="callerTransaction">The transaction of a caller that owns the commit, or null.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <param name="waitForLock">False gives a result that is not applied at once when the parent is locked.</param>
    /// <returns>
    /// The applied outcome with one pool hint for each pool of a new run, or an outcome that is not applied. An outcome
    /// that is not applied has <c>QueuedDispatch</c> true when the parent was locked, so the caller can send the same
    /// start again.
    /// </returns>
    internal static async Task<KernelAppliedTransitionOutcome> StartKernelChildrenAsync(
        WorkflowKernel kernel,
        NpgsqlDataSource? dataSource,
        string serviceSchema,
        string pool,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        WorkflowKernel.StepLeaseClaim? claim,
        KernelCompositionPlan.Start plan,
        NpgsqlTransaction? callerTransaction,
        CancellationToken cancellationToken,
        bool waitForLock = true,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null,
        EmbeddedWorkflowKernelService? carriers = null,
        WorkflowKernel.InvocationId? lapsedCarrier = null)
    {
        carriers ??= (kernel as EmbeddedWorkflowKernelService.EmbeddedPoolKernel)?.Host;
        IReadOnlyList<WorkflowKernel.ChildRunStart> runs = plan.Runs;
        HashSet<EmbeddedWorkflowKernelService.EmbeddedPoolKernel>? overflowCarrierPools = null;
        HashSet<EmbeddedWorkflowKernelService.EmbeddedPoolKernel>? inlineCarrierPools = null;
        if (carriers is not null && runs.Any(static child => child.FirstDispatch is not null))
        {
            runs = AssignChildRunCarriers(carriers, pool, tenant, runs, out inlineCarrierPools, out overflowCarrierPools);
        }

        if (callerTransaction is { Connection: { } callerConnection })
        {
            await EnsureKernelActivationRecordedAsync(null, callerConnection, callerTransaction, serviceSchema, plan.Activation, cancellationToken);
        }
        else if (dataSource is not null)
        {
            await EnsureKernelActivationRecordedAsync(dataSource, serviceSchema, plan.Activation, cancellationToken);
        }

        var startRequest = new WorkflowKernel.ChildrenStart
        {
            Parent = KeyOf(tenant, run),
            Generation = WorkflowKernel.RunGeneration.From(run.Generation),
            Revision = expectedRevision == 0 ? WorkflowKernel.RunRevision.Seeded : WorkflowKernel.RunRevision.From(expectedRevision),
            Claim = claim,
            CarrierClaim = carrierClaim,
            LapsedCarrier = lapsedCarrier,
            Composition = plan.Composition,
            Node = plan.Node,
            StateJson = plan.StateJson,
            LoopsJson = plan.LoopsJson,
            StagedJson = JsonSerializer.Serialize(
                new EmbeddedKernelStagedDispatch(plan.Composition.Visit.Value), DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch),
            Pool = pool,
            Children = runs,
            Consumed = plan.Consumed,
            MembersJson = plan.MembersJson,
            SideRecords = plan.SideRecords,
            WaitForLock = waitForLock,
            CallerTransaction = callerTransaction,
        };
        var result = await kernel.StartChildrenAsync(startRequest, cancellationToken);
        if (inlineCarrierPools is { Count: > 0 } nonEmptyInlinePools && IsCarrierCapacityBusy(result))
        {
            foreach (var inlinePool in nonEmptyInlinePools)
            {
                (overflowCarrierPools ??= []).Add(inlinePool);
            }

            runs = [.. plan.Runs];
            result = await kernel.StartChildrenAsync(startRequest with { Children = runs }, cancellationToken);
        }

        (bool applied, bool busy) = result.Match(
            applied: static _ => (true, false),
            stale: static _ => (false, false),
            busy: static _ => (false, true),
            conflict: static _ => (false, false),
            notFound: static _ => (false, false),
            superseded: static _ => (false, false),
            terminal: static _ => (false, false),
            invalid: static invalid => throw new InvalidOperationException("The kernel refused the start of the children: " + invalid.Reason));
        if (!applied)
        {
            return new KernelAppliedTransitionOutcome(false, null, null, null, busy);
        }

        if (overflowCarrierPools is not null)
        {
            foreach (var overflowPool in overflowCarrierPools)
            {
                overflowPool.MarkQueuedCarrierStarts();
            }
        }

        return new KernelAppliedTransitionOutcome(true, plan.FirstIntent, pool, null, false, BuildChildPoolHints(pool, runs, plan.Consumed));
    }

    private static WorkflowKernel.ChildRunStart[] AssignChildRunCarriers(
        EmbeddedWorkflowKernelService carriers,
        string defaultPool,
        string tenant,
        IReadOnlyList<WorkflowKernel.ChildRunStart> runs,
        out HashSet<EmbeddedWorkflowKernelService.EmbeddedPoolKernel>? inlineCarrierPools,
        out HashSet<EmbeddedWorkflowKernelService.EmbeddedPoolKernel>? overflowCarrierPools)
    {
        inlineCarrierPools = null;
        overflowCarrierPools = null;
        var poolCounts = new Dictionary<string, int>(StringComparer.Ordinal);
        var keyCounts = new Dictionary<(string Pool, string Key), int>();
        var assigned = new WorkflowKernel.ChildRunStart[runs.Count];
        for (int i = 0; i < runs.Count; i++)
        {
            assigned[i] = AssignSingleChildCarrier(
                carriers,
                defaultPool,
                tenant,
                runs[i],
                poolCounts,
                keyCounts,
                ref inlineCarrierPools,
                ref overflowCarrierPools);
        }

        return assigned;
    }

    private static WorkflowKernel.ChildRunStart AssignSingleChildCarrier(
        EmbeddedWorkflowKernelService carriers,
        string defaultPool,
        string tenant,
        WorkflowKernel.ChildRunStart child,
        Dictionary<string, int> poolCounts,
        Dictionary<(string Pool, string Key), int> keyCounts,
        ref HashSet<EmbeddedWorkflowKernelService.EmbeddedPoolKernel>? inlineCarrierPools,
        ref HashSet<EmbeddedWorkflowKernelService.EmbeddedPoolKernel>? overflowCarrierPools)
    {
        string childPoolName = child.Pool ?? defaultPool;
        if (child.FirstDispatch is not { } first ||
            !carriers.TryGetPoolKernel(childPoolName, out var childPool) ||
            carriers.CarrierFor(childPool, tenant, RunOf(child), first, inheritedEffectId: null, continuation: false) is not { } childCarrier)
        {
            return child;
        }

        int poolCeiling = childCarrier.Pending.PoolCeiling(childCarrier.Request.WorkClass);
        int tenantCeiling = childCarrier.Pending.TenantCeiling(childCarrier.Request.WorkClass);
        int nextPoolCount = poolCounts.GetValueOrDefault(childPoolName) + 1;
        if (!TryReserveInlineFairnessBudget(childPoolName, childCarrier, nextPoolCount, poolCeiling, tenantCeiling, keyCounts))
        {
            (overflowCarrierPools ??= []).Add(childPool);
            return child;
        }

        poolCounts[childPoolName] = nextPoolCount;
        (inlineCarrierPools ??= []).Add(childPool);
        return child with { Carrier = childCarrier };
    }

    private static bool TryReserveInlineFairnessBudget(
        string childPoolName,
        CarrierIntent childCarrier,
        int nextPoolCount,
        int poolCeiling,
        int tenantCeiling,
        Dictionary<(string Pool, string Key), int> keyCounts)
    {
        if (nextPoolCount > poolCeiling || nextPoolCount > tenantCeiling)
        {
            return false;
        }

        if (childCarrier.Limits.FairnessKey is not { } fairnessLimits)
        {
            return true;
        }

        var keyPair = (childPoolName, childCarrier.Request.FairnessKey ?? string.Empty);
        int nextKeyCount = keyCounts.GetValueOrDefault(keyPair) + 1;
        if (nextKeyCount > fairnessLimits.Pending)
        {
            return false;
        }

        keyCounts[keyPair] = nextKeyCount;
        return true;
    }

    private static bool IsCarrierCapacityBusy(WorkflowKernel.ChildrenStartResult result) =>
        result.Match(
            applied: static _ => false,
            stale: static _ => false,
            busy: static facts => facts.Revision is null,
            conflict: static _ => false,
            notFound: static _ => false,
            superseded: static _ => false,
            terminal: static _ => false,
            invalid: static _ => false);

    private static List<KernelPoolNotification> BuildChildPoolHints(
        string defaultPool,
        IReadOnlyList<WorkflowKernel.ChildRunStart> runs,
        WorkflowKernel.ChildCallId? consumed)
    {
        var hints = new List<KernelPoolNotification>();
        var seenPools = new HashSet<string>(StringComparer.Ordinal);
        foreach (var child in runs)
        {
            string childPool = child.Pool ?? defaultPool;
            if (seenPools.Add(childPool))
            {
                hints.Add(new KernelPoolNotification(childPool, QueuedDispatch: true));
            }
        }

        if (consumed is not null)
        {
            hints.Add(new KernelPoolNotification(defaultPool, QueuedDispatch: false, ScheduledWakeAtUtc: DateTimeOffset.UnixEpoch));
        }

        return hints;
    }

    /// <summary>
    /// Plans the wake of a parent that waits for children or for a join, from the one snapshot
    /// <paramref name="view"/>. It sends nothing to the store.
    /// </summary>
    /// <param name="host">The services of the host.</param>
    /// <param name="identity">The parent run.</param>
    /// <param name="view">The snapshot: the state of the parent, its visit, the children or the arms, and the ledger entries.</param>
    /// <param name="deriveEntryArms">False drops the arms that ended at entry. Only the broken control of a test passes false.</param>
    /// <returns>The plan: an input with its transition, a refill of a child set, a rollback, or a probe when nothing is ready.</returns>
    internal static KernelParentWake PlanKernelParentWake(
        KernelWaitHost host,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        bool deriveEntryArms = true)
    {
        var key = KeyOf(identity);
        if (view.Visit is not { } visitId || view.Node is not { } node || view.StateJson is null)
        {
            return new KernelParentWake.Nothing();
        }

        var visit = WorkflowKernel.VisitId.From(visitId);
        var execution = DurableCoordinator.CreateKernelExecutionStatic(host.Activations, identity, view.OriginJson, view.Now);
        if (execution is null || !execution.Table.Nodes.TryGetValue(node, out var definition))
        {
            return new KernelParentWake.Nothing();
        }

        using var wakeBudget = DurableCoordinator.BeginTransitionBudget(execution.Bindings);
        JsonElement state = ParseState(view.StateJson);
        var loops = ParseLoops(view.LoopsJson);
        bool openLedger = view.Ledger.Any(static entry => !entry.RolledBack);
        if (view.VisitKind == WorkflowKernel.WaitKindFork)
        {
            return PlanForkParentWake(host, identity, view, key, visit, node, execution, state, loops, openLedger, deriveEntryArms);
        }

        if (view.VisitKind != WorkflowKernel.WaitKindChildren || definition.Subworkflow is not { } link)
        {
            return new KernelParentWake.Nothing();
        }

        return PlanChildrenParentWake(host, identity, view, key, visit, node, link, execution, state, loops, openLedger);
    }

    private static KernelParentWake PlanForkParentWake(
        KernelWaitHost host,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        WorkflowKernel.RunKey key,
        WorkflowKernel.VisitId visit,
        string node,
        DurableCoordinator.CoordinatorExecution execution,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        bool openLedger,
        bool deriveEntryArms)
    {
        if (view.VisitStatus == "Pending" || DurableCoordinator.FindCachedFork(execution.Table, node) is not { } fork)
        {
            return new KernelParentWake.Probe(WorkflowKernel.WaitInput.JoinWake(key, visit));
        }

        var arms = ImmutableArray.CreateBuilder<KernelForkArmOutcome>(fork.Arms.Length);
        bool failed = false;
        for (int index = 0; index < fork.Arms.Length; index++)
        {
            var settled = FindSettledArm(view.Arms, index);
            if (settled is { StateJson: { } armState })
            {
                var edge = OutcomeEdge(settled.Outcome);
                failed |= edge == EdgeKind.Failure;
                arms.Add(new KernelForkArmOutcome(
                    fork.Arms[index].Label, ParseState(armState), DurableCoordinator.OutcomeName(edge)));
                continue;
            }

            if (!deriveEntryArms)
            {
                continue;
            }

            var resolved = DurableCoordinator.ResolveKernelCursorStatic(execution, fork.Arms[index].Entry, state, loops);
            if (!EndsAtEntry(resolved.Node, fork.Join))
            {
                return new KernelParentWake.Probe(WorkflowKernel.WaitInput.JoinWake(key, visit));
            }

            arms.Add(new KernelForkArmOutcome(fork.Arms[index].Label, resolved.State, "succeeded"));
        }

        if (view.VisitStatus == "Quiescing" || (failed && openLedger))
        {
            return new KernelParentWake.Rollback(
                visit,
                node,
                failed ? "unhandled-fork-arm-failure" : "fork-quiesced-rollback",
                failed ? "Failed" : "Cancelled",
                Fork: true);
        }

        var joinFunction = execution.Table.Nodes[fork.Join].Function
            ?? throw new InvalidOperationException("Compiled fork join node is missing its merge binding.");
        JsonElement merged = DurableCoordinator.InvokeJoinMerge(execution.Bindings, joinFunction, state, arms.ToImmutable());
        var afterJoin = DurableCoordinator.ResolveKernelCursorStatic(
            execution, execution.Table.FindEdge(fork.Join, EdgeKind.Next)?.Target, merged, loops, stateAlreadyCloned: true);
        var joined = DurableCoordinator.PlanResolvedKernelCursorStatic(
            execution, host.Routes, view.Revision, identity, afterJoin.Node, afterJoin.State, afterJoin.Iterations, view.Now,
            terminalEndNode: afterJoin.End);
        return joined is null
            ? new KernelParentWake.Nothing()
            : new KernelParentWake.Input(WorkflowKernel.WaitInput.JoinWake(key, visit), joined);
    }

    private static WorkflowKernel.SettledArm? FindSettledArm(IReadOnlyList<WorkflowKernel.SettledArm> arms, int armIndex)
    {
        for (int i = 0; i < arms.Count; i++)
        {
            if (arms[i].ArmIndex == armIndex)
            {
                return arms[i];
            }
        }

        return null;
    }

    private static KernelParentWake PlanChildrenParentWake(
        KernelWaitHost host,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        WorkflowKernel.RunKey key,
        WorkflowKernel.VisitId visit,
        string node,
        SubworkflowDefinition link,
        DurableCoordinator.CoordinatorExecution execution,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        bool openLedger)
    {
        var winner = view.Children.FirstOrDefault(static child => child is { Outcome: not null, StateJson: not null, CanWin: true });
        if (winner is null)
        {
            return new KernelParentWake.Probe(WorkflowKernel.WaitInput.ChildWake(key, visit, call: null));
        }

        var outcome = OutcomeEdge(winner.Outcome);
        JsonElement childState = ParseState(winner.StateJson);
        if (link.MaxOutstanding is { } limit)
        {
            return PlanChildSetWinnerWake(host, identity, view, key, visit, node, link, limit, execution, state, loops, winner, outcome, childState);
        }

        if (outcome == EdgeKind.Failure && openLedger)
        {
            return new KernelParentWake.Rollback(visit, node, "subworkflow-failed", "Failed", Fork: false);
        }

        DurableCoordinator.EmbeddedKernelTransition? next;
        if (outcome == EdgeKind.Success)
        {
            JsonElement folded = execution.Walker.FoldChild(link, state, winner.Call.Value, outcome, childState);
            var resolved = DurableCoordinator.ResolveKernelCursorStatic(
                execution, execution.Table.FindEdge(node, EdgeKind.Next)?.Target, folded, loops, stateAlreadyCloned: true);
            next = DurableCoordinator.PlanResolvedKernelCursorStatic(
                execution, host.Routes, view.Revision, identity, resolved.Node, resolved.State, resolved.Iterations, view.Now,
                terminalEndNode: resolved.End, terminalChildCall: winner.Call.Value);
        }
        else
        {
            next = DurableCoordinator.PlanResolvedKernelCursorStatic(
                execution, host.Routes, view.Revision, identity, nodeKey: null, state, loops, view.Now,
                terminalStatusWhenNull: outcome == EdgeKind.Cancelled ? "Cancelled" : "Failed");
        }

        return next is null
            ? new KernelParentWake.Nothing()
            : new KernelParentWake.Input(WorkflowKernel.WaitInput.ChildWake(key, visit, winner.Call), next);
    }

    private static KernelParentWake PlanChildSetWinnerWake(
        KernelWaitHost host,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        WorkflowKernel.RunKey key,
        WorkflowKernel.VisitId visit,
        string node,
        SubworkflowDefinition link,
        int limit,
        DurableCoordinator.CoordinatorExecution execution,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        WorkflowKernel.SettledChild winner,
        EdgeKind outcome,
        JsonElement childState)
    {
        if (winner.ItemKey is not { } winnerKey)
        {
            return new KernelParentWake.Nothing();
        }

        JsonElement folded = ChildSelectionRules.Fold(execution.Bindings, link, state, new(winnerKey, winner.Call.Value, outcome, childState)).Clone();
        var retained = new List<KernelChildMemberRecord>(view.Children.Count);
        foreach (var child in view.Children)
        {
            if (child.Call != winner.Call && child.ItemKey is { } itemKey)
            {
                retained.Add(new KernelChildMemberRecord(itemKey, child.Call.Value));
            }
        }

        var set = PlanKernelChildSet(
            host.Activations, host.Routes, host.Pool, execution, identity, view.Revision, checked(view.Revision + 1), node, link, limit, folded,
            loops, view.OriginJson, retained, winner.Call, view.Now);
        return set switch
        {
            KernelCompositionPlan.Start refill => new KernelParentWake.Refill(refill),
            KernelCompositionPlan.Folded after => new KernelParentWake.Input(WorkflowKernel.WaitInput.ChildWake(key, visit, winner.Call), after.Transition),
            _ => new KernelParentWake.Nothing(),
        };
    }

    /// <summary>
    /// Serves the run-ready row of a parent that waits for children or for a join: one snapshot is planned through the
    /// one planner, and the result is applied as one wait input or as one refill of a child set.
    /// </summary>
    /// <remarks>
    /// A locked parent gives <c>Busy</c>. The host sends the same proposal again, with no new read and no new decision
    /// (DR-7, rule 2). If the host stops first, the claim of the run-ready row ends and another host of the pool serves
    /// it. When nothing is ready, the host sends the wake with no proposal, and the function computes the queue row
    /// again.
    /// </remarks>
    internal static async Task ApplyKernelParentWakeAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        CancellationToken cancellationToken)
    {
        var wake = PlanKernelParentWakeOrReview(host, identity, view);
        TimeSpan pause = TimeSpan.FromMilliseconds(2);
        for (int attempt = 0; attempt < 12; attempt++)
        {
            var (done, code) = await TryDispatchParentWakeOnceAsync(host, tenant, run, identity, view, wake, cancellationToken);
            if (done || code != WorkflowKernel.WaitInputCode.Busy)
            {
                return;
            }

            await Task.Delay(pause, cancellationToken);
            pause = pause < TimeSpan.FromMilliseconds(256) ? pause * 2 : pause;
        }
    }

    private static async Task<(bool Done, WorkflowKernel.WaitInputCode Code)> TryDispatchParentWakeOnceAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        KernelParentWake wake,
        CancellationToken cancellationToken)
    {
        switch (wake)
        {
            case KernelParentWake.Input input:
                return await TryApplyParentWakeInputAsync(host, tenant, run, identity, view, input, cancellationToken);
            case KernelParentWake.Refill refill:
                return await TryApplyParentWakeRefillAsync(host, tenant, run, view, refill, cancellationToken);
            case KernelParentWake.Rollback rollback:
                var rbCode = await BeginKernelRollbackAtWakeAsync(host, tenant, run, identity, view, rollback, cancellationToken);
                return (rbCode == WorkflowKernel.WaitInputCode.Applied, rbCode);
            case KernelParentWake.Review review:
                var revCode = await ApplyKernelParentReviewAsync(host, review, cancellationToken);
                return (revCode == WorkflowKernel.WaitInputCode.Applied, revCode);
            case KernelParentWake.Probe probe:
                _ = await host.Kernel.ApplyWaitInputsAsync([probe.Wake], host.Options(host.Pool, waitForLock: false), cancellationToken);
                return (true, WorkflowKernel.WaitInputCode.Applied);
            default:
                return (true, WorkflowKernel.WaitInputCode.Applied);
        }
    }

    private static async Task<(bool Done, WorkflowKernel.WaitInputCode Code)> TryApplyParentWakeInputAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        KernelParentWake.Input input,
        CancellationToken cancellationToken)
    {
        var outcome = await ApplyKernelInputAsync(
            host, tenant, run, input.Wake, view.Revision, view.OriginJson, input.Transition, cancellationToken, waitForLock: false);
        if (!outcome.Applied)
        {
            return (false, outcome.Code);
        }

        await CompleteKernelWaitCommitAsync(host, tenant, run, outcome, cancellationToken);
        if (AppliedOf(outcome.Result) is { BufferedSignal: { } buffered } applied && input.Transition.NextNode is { } nextNode)
        {
            await ConsumeBufferedKernelSignalsAsync(
                host, tenant, run, identity, applied.Revision.Value, nextNode, input.Transition.StateElement,
                input.Transition.LoopIterations, view.OriginJson, buffered, applied.Now, cancellationToken);
        }

        return (true, WorkflowKernel.WaitInputCode.Applied);
    }

    private static async Task<(bool Done, WorkflowKernel.WaitInputCode Code)> TryApplyParentWakeRefillAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowKernel.RunSnapshot view,
        KernelParentWake.Refill refill,
        CancellationToken cancellationToken)
    {
        var started = await StartKernelChildrenAsync(
            host.Kernel, host.DataSource, host.ServiceSchema, host.Pool, tenant, run, view.Revision, claim: null, refill.Start,
            callerTransaction: null, cancellationToken, waitForLock: false, carriers: host.Service);
        if (started.Applied)
        {
            NotifyKernelAfterTransitionCommit(host.Service, started);
            return (true, WorkflowKernel.WaitInputCode.Applied);
        }

        return (!started.QueuedDispatch, WorkflowKernel.WaitInputCode.Busy);
    }

    /// <summary>
    /// Plans the wake of a parent, and turns a plan that fails into a move to review. A selection of a child set that
    /// breaks the selection rules, an expression that the evaluator refuses, or a function of the program that throws
    /// fails the same way on every serve of the run-ready row, so the host does not plan it again: the parent goes to
    /// review with the evidence of the failure, in the commit of the wake input (DR-5). The plan reads no store, so each
    /// exception other than a cancellation is such a failure.
    /// </summary>
    internal static KernelParentWake PlanKernelParentWakeOrReview(KernelWaitHost host, WorkflowRunIdentity identity, WorkflowKernel.RunSnapshot view)
    {
        try
        {
            return PlanKernelParentWake(host, identity, view);
        }
        catch (Exception failure) when (failure is not OperationCanceledException
            && view is { Visit: not null, Node: not null, StateJson: not null })
        {
            return ReviewKernelParentWake(identity, view, failure);
        }
    }

    /// <summary>Makes the wake that moves a parent to review, with the evidence of a plan that failed (DR-5).</summary>
    /// <param name="identity">The parent run.</param>
    /// <param name="view">The snapshot of the parent, with its open visit. The run keeps the state of the snapshot.</param>
    /// <param name="failure">The failure of the plan.</param>
    /// <returns>The wake with its proposal.</returns>
    internal static KernelParentWake.Review ReviewKernelParentWake(WorkflowRunIdentity identity, WorkflowKernel.RunSnapshot view, Exception failure)
    {
        bool join = view.VisitKind == WorkflowKernel.WaitKindFork;
        var key = KeyOf(identity);
        var visit = WorkflowKernel.VisitId.From(view.Visit!.Value);
        var proposal = new WorkflowKernel.WaitProposal(
            WorkflowKernel.RunRevision.From(view.Revision),
            WorkflowKernel.WaitSuccessor.Review(WorkflowKernel.DecisionFailure.Of(
                failure,
                join ? WorkflowKernel.DecisionInputKind.Arm : WorkflowKernel.DecisionInputKind.Child,
                view.Node!,
                visit.Value.ToString("D"))),
            view.StateJson!)
        {
            LoopsJson = string.IsNullOrEmpty(view.LoopsJson) ? "{}" : view.LoopsJson,
        };
        return new KernelParentWake.Review(join
            ? WorkflowKernel.WaitInput.JoinWake(key, visit, proposal)
            : WorkflowKernel.WaitInput.ChildWake(key, visit, call: null, proposal));
    }

    /// <summary>Sends the wake that moves a parent to review.</summary>
    private static async Task<WorkflowKernel.WaitInputCode> ApplyKernelParentReviewAsync(
        KernelWaitHost host, KernelParentWake.Review review, CancellationToken cancellationToken) =>
        (await host.Kernel.ApplyWaitInputsAsync([review.Wake], host.Options(host.Pool, waitForLock: false), cancellationToken))[0].Code;

    /// <summary>
    /// Plans the first rollback step of a parent whose child or fork arm failed while the parent has ledger entries that
    /// are not rolled back, or whose fork an operator rollback waits for.
    /// </summary>
    /// <remarks>
    /// The decision and the step are planned from the one snapshot of the wake, with no transaction open: the synchronous
    /// compensations run on the state of the snapshot. The ledger entries come from the snapshot, newest first, in the
    /// order that the rollback readers use. <c>recorded</c> is the rollback that an operator recorded for a fork that
    /// quiesces, or null.
    /// </remarks>
    /// <returns>The step, or null when the program does not hold the workflow.</returns>
    internal static KernelRollbackStep? PlanKernelRollbackAtWake(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        KernelParentWake.Rollback rollback,
        KernelRollbackIdentity? recorded)
    {
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, identity, view.OriginJson, view.Now);
        if (execution is null)
        {
            return null;
        }

        KernelLedgerItem[] pending =
        [
            .. view.Ledger
                .Where(static entry => !entry.RolledBack)
                .OrderByDescending(static entry => entry.RecordedAt)
                .ThenByDescending(static entry => entry.ArmIndex ?? int.MinValue)
                .ThenByDescending(static entry => entry.StepOrdinal)
                .Select(static entry => new KernelLedgerItem(entry.StepOrdinal, entry.Node, entry.Invocation, entry.EffectId, entry.RunId)),
        ];
        return PlanKernelRollbackStep(
            execution, routes, defaultPool, identity, view.Revision, ParseState(view.StateJson), ParseLoops(view.LoopsJson), pending,
            recorded ?? new KernelRollbackIdentity(Guid.CreateVersion7(), null, rollback.Reason, rollback.FinalOutcome), view.Now);
    }

    /// <summary>
    /// Starts the rollback that <see cref="PlanKernelRollbackAtWake"/> plans. The step commits as one call of
    /// <c>commit_transition_v1</c>, which closes the link or the barrier of the parent in the same commit. A compensation
    /// function that fails would fail the same way at each serve of the run-ready row, so the parent goes to review
    /// instead (DR-5).
    /// </summary>
    /// <returns>The result code of the call, so the wake can send the same plan again when the parent is busy.</returns>
    private static async Task<WorkflowKernel.WaitInputCode> BeginKernelRollbackAtWakeAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity identity,
        WorkflowKernel.RunSnapshot view,
        KernelParentWake.Rollback rollback,
        CancellationToken cancellationToken)
    {
        var recorded = view.VisitStatus == "Quiescing"
            ? await ReadRecordedKernelRollbackAsync(host.DataSource, identity, cancellationToken)
            : null;
        KernelRollbackStep step;
        try
        {
            if (PlanKernelRollbackAtWake(host.Activations, host.Routes, host.Pool, identity, view, rollback, recorded) is not { } planned)
            {
                return WorkflowKernel.WaitInputCode.NotFound;
            }

            step = planned;
        }
        catch (Exception failure) when (failure is not OperationCanceledException && view is { Visit: not null, Node: not null, StateJson: not null })
        {
            return await ApplyKernelParentReviewAsync(host, ReviewKernelParentWake(identity, view, failure), cancellationToken);
        }

        var unwound = await CommitKernelTransitionAsync(
            host.Kernel,
            host.Pool,
            tenant,
            run,
            view.Revision,
            claim: null,
            step.Transition,
            step.Marks,
            callerTransaction: null,
            cancellationToken,
            rollback: step.Row,
            close: rollback.Fork ? WorkflowKernel.ParentVisitClose.Barrier(rollback.Visit) : WorkflowKernel.ParentVisitClose.ChildLink(rollback.Visit),
            retryDelay: step.RetryDelay,
            carriers: host.Service);
        if (!unwound.Applied)
        {
            return unwound.QueuedDispatch ? WorkflowKernel.WaitInputCode.Busy : WorkflowKernel.WaitInputCode.Stale;
        }

        NotifyKernelAfterTransitionCommit(host.Service, unwound);
        if (step.Transition.NextNode is null && IsCascadingChildOrForkArmScope(run.Scope))
        {
            host.Service?.HintParentWake();
        }

        return WorkflowKernel.WaitInputCode.Applied;
    }

    /// <summary>
    /// Reads the rollback that an operator recorded for a run whose fork quiesces, with no lock. The join wake continues
    /// that rollback with its id, actor, reason and final status.
    /// </summary>
    private static async Task<KernelRollbackIdentity?> ReadRecordedKernelRollbackAsync(
        NpgsqlDataSource dataSource, WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT rb.rollback_id, rb.actor, rb.reason, rb.final_outcome
            FROM bifrost_server.workflow_rollback AS rb
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = rb.run_id
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
            """);
        PgParamBuilder.For(cmd.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new KernelRollbackIdentity(
            row.Guid(0),
            row.StringOrNull(1),
            row.String(2),
            row.String(3));
    }

    /// <summary>Tells whether a planned transition enters a subworkflow node or a fork.</summary>
    internal static bool EntersComposition(DurableCoordinator.EmbeddedKernelTransition transition) =>
        transition is { WaitKind: KernelWaitKind.Subworkflow or KernelWaitKind.Fork, NextNode: not null, HasDispatch: false };

    private static bool EndsAtEntry(string? node, string join) => node is null || string.Equals(node, join, StringComparison.Ordinal);

    private static KernelCompositionPlan Carrying(
        KernelCompositionPlan plan, List<WorkflowKernel.KernelSideRecord>? carried, List<IOutboxFlushHandle>? wakes) =>
        plan is KernelCompositionPlan.Start start && (carried is { Count: > 0 } || wakes is { Count: > 0 })
            ? start with { SideRecords = carried ?? [], Wakes = wakes ?? [] }
            : plan;

    /// <summary>
    /// Plans one registration of a child set: the selection of the program from <paramref name="state"/> and the
    /// members that the set keeps, then the members that it starts.
    /// </summary>
    /// <returns>The start, or the transition after the set when the selection is complete, or null.</returns>
    private static KernelCompositionPlan? PlanKernelChildSet(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        DurableCoordinator.CoordinatorExecution parent,
        WorkflowRunIdentity parentIdentity,
        int expectedRevision,
        int idRevision,
        string node,
        SubworkflowDefinition link,
        int limit,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        string? runOriginJson,
        IReadOnlyList<KernelChildMemberRecord> retained,
        WorkflowKernel.ChildCallId? consumed,
        DateTimeOffset now)
    {
        var selection = ChildSelectionRules.TryRead(parent.Bindings, link.Input, state, retained.Select(static member => member.Key), limit).Match(
            static plan => plan,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });
        if (selection.Complete)
        {
            var resolved = DurableCoordinator.ResolveKernelCursorStatic(
                parent, parent.Table.FindEdge(node, EdgeKind.Next)?.Target, state, loops, stateAlreadyCloned: true);
            var after = DurableCoordinator.PlanResolvedKernelCursorStatic(
                parent, routes, expectedRevision, parentIdentity, resolved.Node, resolved.State, resolved.Iterations, now, terminalEndNode: resolved.End);
            return after is null ? null : new KernelCompositionPlan.Folded(after, []);
        }

        Guid wait = DurableCoordinator.ChildCallId(parentIdentity, idRevision, node);
        var members = new List<KernelChildMemberRecord>(retained.Count + selection.Starts.Length);
        members.AddRange(retained);
        var runs = new List<WorkflowKernel.ChildRunStart>(selection.Starts.Length);
        DispatchIntent? firstIntent = null;
        foreach (var start in selection.Starts)
        {
            Guid call = ChildSelectionRules.Id(wait, start.Key);
            members.Add(new KernelChildMemberRecord(start.Key, call));
            var child = PlanKernelChild(activations, routes, defaultPool, parentIdentity, link.Workflow, call, start.Key, start.Input.Clone(), runOriginJson, now);
            if (child is null)
            {
                return null;
            }

            firstIntent ??= child.Value.FirstIntent;
            runs.Add(child.Value.Run);
        }

        var eligibleKeys = selection.Eligible.ToHashSet(StringComparer.Ordinal);
        WorkflowKernel.ChildCallId[] eligible =
        [
            .. members.Where(eligibleKeys, static (eligibleKeys, member) => eligibleKeys.Contains(member.Key)).Select(static member => WorkflowKernel.ChildCallId.From(member.CallId)),
        ];
        string loopsJson = loops.IsEmpty
            ? "{}"
            : JsonSerializer.Serialize(loops, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32);
        return new KernelCompositionPlan.Start(
            WorkflowKernel.Composition.Children(WorkflowKernel.VisitId.From(wait), eligible),
            node,
            state.GetRawText(),
            loopsJson,
            runs,
            firstIntent,
            consumed,
            JsonSerializer.Serialize([.. members], DurableDefaultJsonContext.Default.KernelChildMemberRecordArray),
            parent.Activation.Manifest);
    }

    /// <summary>Plans one child: its run, its first position and its pool.</summary>
    private static (WorkflowKernel.ChildRunStart Run, DispatchIntent? FirstIntent)? PlanKernelChild(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        WorkflowRunIdentity parentIdentity,
        VersionedKey workflow,
        Guid call,
        string? itemKey,
        JsonElement input,
        string? runOriginJson,
        DateTimeOffset now)
    {
        var identity = parentIdentity with
        {
            Scope = $"{DurableCoordinator.ChildScopePrefix}{call:N}",
            Generation = 1,
            Workflow = workflow,
        };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, identity, runOriginJson, now);
        if (execution is null)
        {
            return null;
        }

        var resolved = DurableCoordinator.ResolveKernelCursorStatic(
            execution, execution.Table.Entry, input, ImmutableDictionary<string, int>.Empty, stateAlreadyCloned: true);
        var first = DurableCoordinator.PlanResolvedKernelCursorStatic(
            execution, routes, 0, identity, resolved.Node, resolved.State, resolved.Iterations, now,
            terminalEndNode: resolved.End, terminalChildCall: call);
        if (first is null)
        {
            return null;
        }

        var run = WorkflowKernel.ChildRunStart.Child(
            KeyOf(identity),
            WorkflowRunDocument.Key(identity),
            WorkflowKernel.ChildCallId.From(call),
            WorkflowKernel.InvocationId.From(first.HasDispatch ? first.PreparedInvocationId ?? Guid.CreateVersion7() : Guid.CreateVersion7()),
            identity.ActivationId ?? string.Empty,
            identity.GraphDigest,
            first.NextNode is null ? input.GetRawText() : first.StateJson,
            itemKey) with
        {
            StateSchema = execution.Table.StateSchema,
        };
        return (PositionOf(run, first, defaultPool, runOriginJson), first.NextIntent);
    }

    /// <summary>
    /// Gives a new run its first position. A dispatch has its node, its effect scope and its staged dispatch, as a
    /// start through the lane has. Any other position has the node alone, and a run that ends at entry has no node:
    /// the pool that claims the run plans that position under the lease.
    /// </summary>
    private static WorkflowKernel.ChildRunStart PositionOf(
        WorkflowKernel.ChildRunStart run, DurableCoordinator.EmbeddedKernelTransition first, string defaultPool, string? runOriginJson)
    {
        bool dispatch = first.HasDispatch && first.NextNode is not null;
        string firstStagedJson = first.StagedDispatch.ToStoredJson();
        return run with
        {
            Node = first.NextNode,
            EffectScope = dispatch ? run.Invocation.Value.ToString("N") : null,
            StagedJson = dispatch && !string.IsNullOrEmpty(firstStagedJson) ? firstStagedJson : null,
            LoopsJson = first.NextNode is null ? null : first.LoopsJson,
            OriginJson = runOriginJson,
            Pool = dispatch ? first.TargetPool ?? defaultPool : defaultPool,
            FirstDispatch = dispatch ? first.NextIntent : null,
        };
    }

    /// <summary>Gives the run key of a planned child or arm, which names the run on the intent of its first step.</summary>
    private static WorkflowKernel.Run RunOf(WorkflowKernel.ChildRunStart child) =>
        new(child.Run.WorkflowName, child.Run.WorkflowVersion, child.Run.Scope, child.DeploymentId, child.GraphDigest, 1);

    /// <summary>Projects the terminal message of an arm that ends at entry at an emitting end node, before the kernel call.</summary>
    private static (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake)? ProjectKernelArmMessage(
        DurableTerminalMessages? terminalMessages,
        DurableCoordinator.CoordinatorExecution execution,
        WorkflowRunIdentity identity,
        int committedRevision,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        string end,
        string arm)
    {
        if (terminalMessages is null
            || !execution.Table.Nodes.TryGetValue(end, out var definition)
            || definition.Emit is not { } emission)
        {
            return null;
        }

        var arrival = BuildKernelTerminalArrival(
            execution, identity, committedRevision, state, loops, end, terminalApproval: null, terminalApprovalGrant: null, terminalDispatch: null,
            terminalChildCall: null, arm: arm);
        var message = terminalMessages.ProjectKernelMessage(execution.Activation, execution.Bindings, emission, arrival);
        return (message.Record, message.Wake);
    }

    private static async Task EnsureKernelActivationRecordedAsync(
        NpgsqlDataSource dataSource, string serviceSchema, ActivationManifest manifest, CancellationToken cancellationToken)
    {
        if (RecordedKernelActivations.TryGetValue(dataSource, out var confirmed) && confirmed.ContainsKey((serviceSchema, manifest.Identity)))
        {
            return;
        }

        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await EnsureKernelActivationRecordedAsync(dataSource, scope.Connection, null, serviceSchema, manifest, cancellationToken);
    }

    /// <summary>
    /// The plan of a composition: the start of its children or arms, or the transition that follows a composition that
    /// starts no run. The set is closed.
    /// </summary>
    internal abstract record KernelCompositionPlan
    {
        private KernelCompositionPlan()
        {
        }

        /// <summary>The children or arms to start, and what the parent waits for.</summary>
        /// <param name="Composition">The children with their wait id, or the fork with its barrier id.</param>
        /// <param name="Node">The subworkflow node or the fork at which the parent waits.</param>
        /// <param name="StateJson">The state of the new checkpoint of the parent.</param>
        /// <param name="LoopsJson">The loop counters of the new checkpoint of the parent.</param>
        /// <param name="Runs">The planned runs. A refill of a child set can have none.</param>
        /// <param name="FirstIntent">The dispatch of the first run that starts at a dispatch, or null.</param>
        /// <param name="Consumed">The settled member that a refill of a child set consumes, or null.</param>
        /// <param name="MembersJson">The member list of a child set, or null.</param>
        /// <param name="Activation">The activation of the parent, which the children share.</param>
        internal sealed record Start(
            WorkflowKernel.Composition Composition,
            string Node,
            string StateJson,
            string LoopsJson,
            IReadOnlyList<WorkflowKernel.ChildRunStart> Runs,
            DispatchIntent? FirstIntent,
            WorkflowKernel.ChildCallId? Consumed,
            string? MembersJson,
            ActivationManifest Activation) : KernelCompositionPlan
        {
            /// <summary>Gets the terminal messages of the arms that ended at entry. They commit with the start.</summary>
            internal IReadOnlyList<WorkflowKernel.KernelSideRecord> SideRecords { get; init; } = [];

            /// <summary>Gets the relay wakes of those messages, for after the commit.</summary>
            internal IReadOnlyList<IOutboxFlushHandle> Wakes { get; init; } = [];
        }

        /// <summary>The transition that follows a composition that starts no run. It carries the terminal messages of the arms that ended at entry.</summary>
        /// <param name="Transition">The transition. It enters no composition.</param>
        /// <param name="Wakes">The relay wakes of the carried messages, for after the commit.</param>
        internal sealed record Folded(DurableCoordinator.EmbeddedKernelTransition Transition, IReadOnlyList<IOutboxFlushHandle> Wakes) : KernelCompositionPlan;
    }

    /// <summary>The plan of a parent wake. The set is closed.</summary>
    internal abstract record KernelParentWake
    {
        private KernelParentWake()
        {
        }

        /// <summary>A wait input with the transition that the planner made from the snapshot.</summary>
        internal sealed record Input(WorkflowKernel.WaitInput Wake, DurableCoordinator.EmbeddedKernelTransition Transition) : KernelParentWake;

        /// <summary>The refill of an open child set: one settled member is consumed and more members start.</summary>
        internal sealed record Refill(KernelCompositionPlan.Start Start) : KernelParentWake;

        /// <summary>The rollback of the parent in place of the fold or the merge.</summary>
        internal sealed record Rollback(WorkflowKernel.VisitId Visit, string Node, string Reason, string FinalOutcome, bool Fork) : KernelParentWake;

        /// <summary>The plan failed for a reason that repeats: the wake moves the parent to review with the evidence.</summary>
        internal sealed record Review(WorkflowKernel.WaitInput Wake) : KernelParentWake;

        /// <summary>Nothing is ready: the wake goes with no proposal, and the function computes the queue row again.</summary>
        internal sealed record Probe(WorkflowKernel.WaitInput Wake) : KernelParentWake;

        /// <summary>The snapshot names no wait that this host can plan.</summary>
        internal sealed record Nothing : KernelParentWake;
    }
}
