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
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Durable.Workflow.Recovery;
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
        IReadOnlyList<KernelPoolNotification>? ExtraNotifications = null,
        bool PendingOverloaded = false);

    internal static Guid? TryExtractChildCallId(string scope) =>
        scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
        scope.Length == DurableCoordinator.ChildScopePrefix.Length + 32 &&
        Guid.TryParseExact(scope.AsSpan(DurableCoordinator.ChildScopePrefix.Length), "N", out Guid callId)
            ? callId
            : null;

    /// <summary>Describes how a kernel run reached its end node, for the projection of its terminal message.</summary>
    private static WorkflowTerminalArrival BuildKernelTerminalArrival(
        DurableCoordinator.CoordinatorExecution execution,
        WorkflowRunIdentity runIdentity,
        int committedRevision,
        JsonElement finalState,
        ImmutableDictionary<string, int> finalLoops,
        string terminalEndNode,
        WorkflowApprovalDocument? terminalApproval,
        string? terminalApprovalGrant,
        OutcomeNotification? terminalDispatch,
        Guid? terminalChildCall,
        string? arm = null)
    {
        var pinnedRun = runIdentity with { ActivationId = execution.Activation.Manifest.Identity };
        var runSnapshot = new WorkflowRunDocument(
            WorkflowRunDocument.Key(pinnedRun),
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
        return new WorkflowTerminalArrival(
            runSnapshot,
            terminalEndNode,
            terminalApproval,
            terminalApprovalGrant,
            terminalDispatch,
            terminalChildCall ?? runSnapshot.ParentCallId,
            arm);
    }

    /// <summary>
    /// Commits a planned transition as one kernel call, with no binding of the program running during the call. A wait
    /// goes to <c>register_wait_v1</c>, a planned composition to <c>start_children_v1</c>, and a dispatch or an end to
    /// <c>commit_transition_v1</c>, with the side records of the transition and <paramref name="extraRecords"/>.
    /// </summary>
    /// <param name="kernel">The kernel that sends the call.</param>
    /// <param name="defaultPool">The pool of a wait, of a parent wake and of a dispatch that names no pool.</param>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run.</param>
    /// <param name="expectedRevision">The revision from which the host planned.</param>
    /// <param name="claim">The step lease of the caller, or null.</param>
    /// <param name="transition">The planned transition.</param>
    /// <param name="extraRecords">Rows that the host made before the call: ledger marks of a rollback step, a terminal message.</param>
    /// <param name="callerTransaction">The transaction of a caller that owns the commit, or null.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <param name="plannedComposition">The composition that the host planned for a transition that enters one, or null.</param>
    /// <param name="rollback">The rollback row that the transition writes, or null.</param>
    /// <param name="close">The parent visit that the transition closes, or null.</param>
    /// <param name="retryDelay">The delay of a retried dispatch, or null.</param>
    /// <param name="fromSucceeded">True for an operator rollback that leaves a run that succeeded.</param>
    /// <param name="lapsedCarrier">The intent of a carried step whose admission window passed, or null. Such a transition commits only through <c>commit_transition_v1</c> to an end or to a dispatch outside a carrier pool.</param>
    /// <param name="carrierClaim">
    /// The carrier lease of a carried step, or null (task 4.1, DR-8). It is the claim in place of <paramref name="claim"/>,
    /// and the commit completes the allocator intent of the step.
    /// </param>
    /// <param name="carriers">
    /// The kernel service that decides whether a dispatch successor needs a carrier, or null for the service of
    /// <paramref name="kernel"/> when it is a pool kernel. A successor in a pool that needs a carrier gets its allocator
    /// intent in the commit (<c>commit_transition_v1</c> with a carrier, <c>start_children_v1</c> with the intents of the
    /// children), never a queue row.
    /// </param>
    /// <returns>The applied outcome with its pool hints, or an outcome that is not applied. Nothing is written then.</returns>
    internal static async Task<KernelAppliedTransitionOutcome> CommitKernelTransitionAsync(
        WorkflowKernel kernel,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        WorkflowKernel.StepLeaseClaim? claim,
        DurableCoordinator.EmbeddedKernelTransition transition,
        IReadOnlyList<WorkflowKernel.KernelSideRecord> extraRecords,
        NpgsqlTransaction? callerTransaction,
        CancellationToken cancellationToken,
        KernelCompositionPlan? plannedComposition = null,
        WorkflowKernel.RollbackRecord? rollback = null,
        WorkflowKernel.ParentVisitClose? close = null,
        TimeSpan? retryDelay = null,
        bool fromSucceeded = false,
        WorkflowKernel.InvocationId? lapsedCarrier = null,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null,
        EmbeddedWorkflowKernelService? carriers = null)
    {
        if (claim is not null && carrierClaim is not null)
        {
            throw new ArgumentException("A step holds a kernel lease or a carrier lease, not both.", nameof(carrierClaim));
        }

        carriers ??= (kernel as EmbeddedWorkflowKernelService.EmbeddedPoolKernel)?.Host;
        var current = transition;
        if (EntersComposition(current))
        {
            if (plannedComposition is KernelCompositionPlan.Start children)
            {
                return await StartKernelChildrenAsync(
                    kernel, null, kernel.KernelServiceSchema, defaultPool, tenant, run, expectedRevision, claim, children, callerTransaction, cancellationToken,
                    carrierClaim: carrierClaim, carriers: carriers, lapsedCarrier: lapsedCarrier);
            }

            if (plannedComposition is not KernelCompositionPlan.Folded folded)
            {
                return NotApplied;
            }

            current = folded.Transition;
        }

        if (current.WaitKind is KernelWaitKind.Sleep or KernelWaitKind.Signal or KernelWaitKind.Approval
            && current.NextNode is not null
            && !current.HasDispatch)
        {
            var registered = await RegisterKernelWaitAsync(
                kernel, defaultPool, tenant, run, expectedRevision, claim, current, callerTransaction, cancellationToken, carrierClaim, lapsedCarrier);
            return registered is null
                ? NotApplied
                : new KernelAppliedTransitionOutcome(
                    true, null, defaultPool, registered.BufferedSignal is not null ? registered.Now : registered.Deadline, false);
        }

        string? node = current.NextNode;
        if (node is not null && !current.HasDispatch)
        {
            return NotApplied;
        }

        string targetPool = current.TargetPool ?? defaultPool;
        CarrierIntent? carrier = node is not null && carriers is not null && carriers.TryGetPoolKernel(targetPool, out var targetKernel)
            ? carriers.CarrierFor(targetKernel, tenant, run, current, continuation: expectedRevision != 0, firstGrantDelay: retryDelay)
            : null;
        Guid invocation = carrier?.Request.InvocationId ?? current.PreparedInvocationId ?? Guid.CreateVersion7();
        string? staged = !string.IsNullOrEmpty(current.StagedJson) && (node is not null || current.StagedJson.Contains("\"rb\"", StringComparison.Ordinal))
            ? current.StagedJson
            : null;
        if (staged is null && node is null && current.TerminalDispatch is { } dispatch)
        {
            staged = JsonSerializer.Serialize(
                new EmbeddedKernelStagedDispatch(Guid.Empty, dispatch.Address.InvocationId),
                DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        }

        IReadOnlyList<WorkflowKernel.KernelSideRecord> records = current.SideRecords is { Count: > 0 } own
            ? (extraRecords.Count > 0 ? [.. extraRecords, .. own] : own)
            : extraRecords;
        var result = await kernel.CommitTransitionAsync(
            new WorkflowKernel.TransitionCommit
            {
                Run = KeyOf(tenant, run),
                Generation = WorkflowKernel.RunGeneration.From(run.Generation),
                Revision = expectedRevision == 0 ? WorkflowKernel.RunRevision.Seeded : WorkflowKernel.RunRevision.From(expectedRevision),
                Claim = claim,
                CarrierSource = carrierClaim,
                FromSucceeded = fromSucceeded,
                Close = close,
                Status = current.Status,
                Node = node,
                EffectScope = node is null ? null : invocation.ToString("N"),
                StateJson = current.StateJson,
                LoopsJson = current.LoopsJson,
                StagedJson = staged,
                Pool = node is null ? null : targetPool,
                Invocation = node is null ? null : WorkflowKernel.InvocationId.From(invocation),
                RetryDelay = node is null || carrier is not null ? null : retryDelay,
                Carrier = carrier,
                Rollback = rollback,
                SideRecords = records,
                CallerTransaction = callerTransaction,
                LapsedCarrier = lapsedCarrier,
            },
            cancellationToken);
        var (committed, carrierRefusal) = result.Match<(WorkflowKernel.CommittedTransition? Committed, WorkflowKernel.CarrierRefusal? Refusal)>(
            applied: static value => (value, null),
            stale: static () => (null, null),
            busy: static () => (null, null),
            notFound: static () => (null, null),
            superseded: static () => (null, null),
            terminal: static () => (null, null),
            invalid: static invalid => throw new InvalidOperationException("The kernel refused the transition: " + invalid.Reason),
            carrierRefused: static refusal => (null, refusal));
        if (committed is null)
        {
            return new KernelAppliedTransitionOutcome(
                false,
                null,
                null,
                null,
                result.Code == WorkflowKernel.WaitInputCode.Busy,
                PendingOverloaded: carrierRefusal == WorkflowKernel.CarrierRefusal.PendingOverloaded);
        }

        List<KernelPoolNotification>? parentWake = node is null && IsCascadingChildOrForkArmScope(run.Scope)
            ? [new KernelPoolNotification(defaultPool, QueuedDispatch: false, ScheduledWakeAtUtc: committed.Now)]
            : null;
        DateTimeOffset? due = node is not null && carrier is null && retryDelay is { Ticks: > 0 } delay ? committed.Now + delay : null;
        return new KernelAppliedTransitionOutcome(true, current.NextIntent, targetPool, due, node is not null && due is null, parentWake);
    }

    internal sealed record PlannedContinuation(
        DurableCoordinator.EmbeddedKernelTransition Transition,
        IReadOnlyList<WorkflowKernel.KernelSideRecord> Sides,
        KernelCompositionPlan? Composition,
        IReadOnlyList<IOutboxFlushHandle> Wakes);

    /// <summary>Run the workflow functions before opening the transaction that checks and commits the step.</summary>
    internal static PlannedContinuation PlanContinuation(
        string pool,
        int expectedRevision,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowTransactions? transactions,
        DateTimeOffset nowUtc)
    {
        KernelCompositionPlan? composition = null;
        if (transition.Failure is null && EntersComposition(transition))
        {
            try
            {
                composition = PlanKernelComposition(
                    activations, routes, transactions?.TerminalMessages, pool, expectedRevision, runOriginJson, transition, nowUtc);
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                var failure = WorkflowKernel.DecisionFailure.Of(
                    error,
                    WorkflowKernel.DecisionInputKind.Position,
                    transition.NextNode ?? string.Empty,
                    expectedRevision.ToString(CultureInfo.InvariantCulture));
                var priorSides = transition.SideRecords;
                transition = DurableCoordinator.ReviewEmbeddedKernelDecision(
                    expectedRevision,
                    transition.RunIdentity,
                    runOriginJson,
                    transition.StateElement,
                    transition.LoopIterations,
                    failure,
                    nowUtc);
                if (priorSides is { Count: > 0 })
                {
                    transition.Carry(priorSides);
                }
            }
        }

        var (effective, message) = ProjectKernelTerminalMessageOrReview(
            transactions?.TerminalMessages,
            activations,
            composition is KernelCompositionPlan.Folded folded ? folded.Transition : transition,
            runOriginJson,
            expectedRevision,
            WorkflowKernel.DecisionInputKind.Position,
            expectedRevision.ToString(CultureInfo.InvariantCulture),
            nowUtc);
        List<WorkflowKernel.KernelSideRecord> commitSides = [];
        if (message is { } projected)
        {
            commitSides.Add(projected.Record);
        }

        if (effective.Failure is { } decisionFailure)
        {
            commitSides.Add(WorkflowKernel.KernelSideRecord.DecisionFailed(decisionFailure));
        }

        var wakes = new List<IOutboxFlushHandle>();
        if (composition is KernelCompositionPlan.Start { } started)
        {
            wakes.AddRange(started.Wakes);
        }
        else if (composition is KernelCompositionPlan.Folded { } foldedPlan)
        {
            wakes.AddRange(foldedPlan.Wakes);
        }

        if (message is { } emitted)
        {
            wakes.Add(emitted.Wake);
        }

        return effective.Failure is not null
            ? new(effective, commitSides, null, wakes)
            : new(transition, commitSides, composition, wakes);
    }

    /// <summary>
    /// Commits the continuation of an overdue queued start that the sweeper planned. The composition and the terminal
    /// message are planned before the call, and the transition commits as one kernel call, which replaces the queue row of
    /// the run. A run that moved since the sweeper read it commits nothing. With <paramref name="lapsedCarrier"/>, the
    /// continuation is that of a carried step whose admission window passed, and the same call frees its pending row.
    /// </summary>
    internal static async Task<KernelAppliedTransitionOutcome> CommitOverdueKernelContinuationAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string pool,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowTransactions? transactions,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        WorkflowKernel.InvocationId? lapsedCarrier = null)
    {
        var plan = PlanContinuation(pool, expectedRevision, runOriginJson, transition, activations, routes, transactions, nowUtc);
        var applied = await CommitKernelTransitionAsync(
            ControlKernelFor(dataSource, serviceSchema, pool),
            pool,
            tenant,
            run,
            expectedRevision,
            claim: null,
            plan.Transition,
            plan.Sides,
            callerTransaction: null,
            cancellationToken,
            plannedComposition: plan.Composition,
            lapsedCarrier: lapsedCarrier,
            carriers: transactions?.EmbeddedKernel);
        if (!applied.Applied)
        {
            return applied;
        }

        await FlushRelayWakesAsync(
            plan.Wakes, transactions is null ? null : error => transactions.ReportOutboxFlushFailure(ExecutionTransaction.Outcome, Guid.Empty, error));
        return applied;
    }

    /// <summary>Reads the lapsed carriers of kernel runs among the overdue pending rows <paramref name="overdue"/> (U-12).</summary>
    internal static Task<IReadOnlyList<WorkflowKernel.LapsedCarrier>> ReadLapsedCarriersAsync(
        NpgsqlDataSource dataSource, string serviceSchema, IReadOnlyList<DispatchAddress> overdue, CancellationToken cancellationToken) =>
        ControlKernelFor(dataSource, serviceSchema, "__kernel_ctrl:" + serviceSchema).ReadLapsedCarriersAsync(overdue, cancellationToken);

    /// <summary>Frees the pending row of a lapsed carrier whose run is no longer carried (U-12).</summary>
    internal static ValueTask<bool> RetireLapsedCarrierAsync(
        NpgsqlDataSource dataSource, string serviceSchema, WorkflowKernel.LapsedCarrier lapsed, CancellationToken cancellationToken) =>
        ControlKernelFor(dataSource, serviceSchema, "__kernel_ctrl:" + serviceSchema).RetireLapsedCarrierAsync(lapsed, cancellationToken);

    /// <summary>Stamps the settled children and arms that no later wake of their parent stamps (task 4.3).</summary>
    internal static ValueTask<int> StampHeldSettlementsAsync(NpgsqlDataSource dataSource, string serviceSchema, CancellationToken cancellationToken) =>
        ControlKernelFor(dataSource, serviceSchema, "__kernel_ctrl:" + serviceSchema).StampHeldSettlementsAsync(64, cancellationToken);

    /// <summary>Gets the outcome of a transition that committed nothing.</summary>
    private static KernelAppliedTransitionOutcome NotApplied => new(false, null, null, null, false);

    /// <summary>
    /// Projects the terminal message of a transition that ends at an emitting end node, before the kernel call, so no
    /// binding runs while a kernel transaction is open (DR-8). The record commits with the end.
    /// </summary>
    /// <returns>The side record and the relay wake, or null when the end emits nothing or the host has no terminal messages.</returns>
    internal static (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake, Guid EmissionId, string Schema)? ProjectKernelTerminalMessage(
        DurableTerminalMessages? terminalMessages,
        WorkflowActivationCatalog activations,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string? runOriginJson,
        int committedRevision)
    {
        if (terminalMessages is null || transition.NextNode is not null || transition.TerminalEndNode is not { } end)
        {
            return null;
        }

        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, transition.RunIdentity, runOriginJson, DateTimeOffset.UnixEpoch);
        if (execution is null || !execution.Table.Nodes.TryGetValue(end, out var definition) || definition.Emit is not { } emission)
        {
            return null;
        }

        var arrival = BuildKernelTerminalArrival(
            execution, transition.RunIdentity, committedRevision, transition.StateElement, transition.LoopIterations, end,
            transition.TerminalApproval, transition.TerminalApprovalGrant, transition.TerminalDispatch, transition.TerminalChildCall);
        var message = terminalMessages.ProjectKernelMessage(execution.Activation, execution.Bindings, emission, arrival);
        return (message.Record, message.Wake, message.EmissionId, message.Schema);
    }

    /// <summary>
    /// Projects the terminal message of a transition that ends at an emitting end node, and turns a projection that fails
    /// into a move to review (DR-5). The projection is a function of the program. When it throws, or when its message does
    /// not keep the emission identity, the same end fails in the same way on each try. So the run goes to
    /// <c>ReviewRequired</c> with the evidence and with the state that it had at the end, and nothing runs the step, the
    /// timer or the wake again.
    /// </summary>
    /// <remarks>
    /// Each host path that commits an end of a run that exists calls this method. The rows that the end carries, for
    /// example a ledger entry, commit with the review. The settlement of a child or of an arm does not, because a review
    /// is not an outcome.
    /// </remarks>
    /// <param name="terminalMessages">The terminal messages of the host, or null when it has none.</param>
    /// <param name="activations">The programs of the host.</param>
    /// <param name="transition">The transition.</param>
    /// <param name="runOriginJson">The origin of the run, or null.</param>
    /// <param name="expectedRevision">The revision that the transition replaces.</param>
    /// <param name="inputKind">The kind of the input that led to the end.</param>
    /// <param name="inputIdentity">The identity of that input.</param>
    /// <param name="now">The time of the plan, used when the run has no origin.</param>
    /// <returns>The transition to commit, and its message, or null when it has none.</returns>
    internal static (DurableCoordinator.EmbeddedKernelTransition Transition, (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake)? Message)
        ProjectKernelTerminalMessageOrReview(
            DurableTerminalMessages? terminalMessages,
            WorkflowActivationCatalog activations,
            DurableCoordinator.EmbeddedKernelTransition transition,
            string? runOriginJson,
            int expectedRevision,
            WorkflowKernel.DecisionInputKind inputKind,
            string inputIdentity,
            DateTimeOffset now)
    {
        try
        {
            return ProjectKernelTerminalMessage(terminalMessages, activations, transition, runOriginJson, checked(expectedRevision + 1)) is { } message
                ? (transition, (message.Record, message.Wake))
                : (transition, null);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            var review = DurableCoordinator.ReviewEmbeddedKernelDecision(
                expectedRevision,
                transition.RunIdentity,
                runOriginJson,
                transition.StateElement,
                transition.LoopIterations,
                WorkflowKernel.DecisionFailure.Of(error, inputKind, transition.TerminalEndNode ?? string.Empty, inputIdentity),
                now);
            if (transition.CarriedRecords is { Count: > 0 } carried)
            {
                review.Carry(carried);
            }

            return (review, null);
        }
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

    private static async Task<(WorkflowSignalCursorDocument? Cursor, string? StoredSchema, string? StoredSha256)> TryLoadKernelSignalCursorWithFingerprintAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        Guid cursorId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT sc.cursor_id, sc.tenant, sc.workflow_name, sc.workflow_version, sc.scope, sc.generation,
                   sc.node_key, sc.signal_name, sc.payload_schema, sc.opened_at, sc.timeout_at, sc.wake_token,
                   sc.status, sc.delivery_id, sc.actor, sc.resolved_at, sc.successor_invocation,
                   wr.graph_digest, wr.deployment_id, ws.payload_schema, ws.payload_sha256
            FROM bifrost_server.workflow_signal_cursor AS sc
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = sc.tenant
             AND wr.workflow_name = sc.workflow_name
             AND wr.workflow_version = sc.workflow_version
             AND wr.scope = sc.scope
            LEFT JOIN bifrost_server.workflow_signal AS ws
              ON ws.tenant = sc.tenant
             AND ws.workflow_name = sc.workflow_name
             AND ws.workflow_version = sc.workflow_version
             AND ws.scope = sc.scope
             AND ws.deduplication_id = sc.delivery_id
            WHERE sc.cursor_id = $1
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(cursorId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null, null);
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
        string? storedSchema = await reader.IsDBNullAsync(19, cancellationToken) ? null : reader.GetString(19);
        string? storedSha256 = await reader.IsDBNullAsync(20, cancellationToken) ? null : reader.GetString(20);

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
        var cursor = new WorkflowSignalCursorDocument(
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
        return (cursor, storedSchema, storedSha256);
    }

    private static async Task<DispatchIntent?> TryReconstructKernelIntentByInvocationOnConnectionAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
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
            var activation = WorkflowProgramResolver.For(activations).FindPinnedActivation(run.Tenant, run.ActivationId, run.GraphDigest);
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
        NotifyKernelAfterTransitionCommit(transactions.EmbeddedKernel, applied, transactions.DataSource);

    internal static void NotifyKernelAfterTransitionCommit(
        EmbeddedWorkflowKernelService? kernelService,
        KernelAppliedTransitionOutcome applied,
        NpgsqlDataSource? fallbackDataSource = null)
    {
        if (!applied.Applied)
        {
            return;
        }

        NpgsqlDataSource? dataSource = kernelService?.WorkloadDataSource ?? fallbackDataSource;
        var readyService = kernelService is { IsReady: true } ? kernelService : null;

        if (applied.TargetPool is { Length: > 0 } targetPool)
        {
            if (readyService is not null && readyService.TryGetPoolKernel(targetPool, out var targetKernel))
            {
                if (applied.ScheduledWakeAtUtc is { } dueWake)
                {
                    targetKernel.RecordTimedWaitParked();
                    targetKernel.ArmLocalWakeTimer(dueWake, notifyPeers: true);
                }
                else if (applied.QueuedDispatch && targetKernel.NeedsCarrier)
                {
                    targetKernel.WakeCarrierIntake();
                }
                else if (applied.QueuedDispatch)
                {
                    targetKernel.RecordQueuedWaiterAdded();
                    readyService.TriggerTimedPoolSweep(targetPool);
                }
            }
            else if (applied.QueuedDispatch && dataSource is not null)
            {
                EmbeddedWorkflowKernelService.NotifyRemoteQueuedCarrierStart(dataSource, targetPool);
            }
        }

        if (applied.ExtraNotifications is { Count: > 0 } extras)
        {
            foreach (var extra in extras)
            {
                if (string.IsNullOrEmpty(extra.Pool))
                {
                    continue;
                }

                if (readyService is not null && readyService.TryGetPoolKernel(extra.Pool, out var extraKernel))
                {
                    if (extra.ScheduledWakeAtUtc is { } extraWake)
                    {
                        extraKernel.RecordTimedWaitParked();
                        extraKernel.ArmLocalWakeTimer(extraWake, notifyPeers: true);
                    }
                    else if (extra.QueuedDispatch && extraKernel.NeedsCarrier)
                    {
                        extraKernel.WakeCarrierIntake();
                    }
                    else if (extra.QueuedDispatch)
                    {
                        extraKernel.RecordQueuedWaiterAdded();
                        readyService.TriggerTimedPoolSweep(extra.Pool);
                    }
                }
                else if (extra.QueuedDispatch && dataSource is not null)
                {
                    EmbeddedWorkflowKernelService.NotifyRemoteQueuedCarrierStart(dataSource, extra.Pool);
                }
            }
        }
    }
}
