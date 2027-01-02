// =============================================================================
// <copyright file="ServerWorkflowRuntime.Compensation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Buffers;
using Bifrost.Contracts.Generated;
using Bifrost.Durable;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// The compensations of published programs on the server. The planners and the store functions are those of the embedded
/// host (<see cref="EmbeddedWorkflowKernelStore"/>): this file turns their rollback steps into the stored forms of the
/// server and sends them from the commit points of the server.
/// </summary>
/// <remarks>
/// <para>
/// A compensable job that succeeded gets a ledger entry in the commit of its step. The entry names the effect id that the
/// worker saw, because a hand-off keeps the invocation of the grant for each step of a run, and the ledger holds one entry
/// for each invocation of a run.
/// </para>
/// <para>
/// A step that ends the run as failed begins the rollback in its place when entries are open. Each rollback step is one
/// call of <c>commit_transition_v1</c>: the state, the marks of the ledger, the rollback row, the queue row of the next
/// compensation job and the release of the lease commit together (U-10). The queue row names its rollback step, so any
/// host of the pool goes on with the rollback after a restart (U-12). A child rolls back its own entries, and the entries
/// of a fork arm are part of the rollback of its parent.
/// </para>
/// </remarks>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>One attempt: the stored rollback step counts the authored attempts of a compensation job, not the lane.</summary>
    private static readonly RetryPolicy CountedByRollback = new(1, TimeSpan.Zero);

    /// <summary>Gives the ledger entry of a step whose job is compensable and succeeded, or null.</summary>
    private static WorkflowKernel.KernelSideRecord? LedgerEntryOf(
        ServerProgram program, WorkflowRunIdentity run, string node, AllocatedWorkGrant grant, Guid effectId, AllocationOutcome outcome) =>
        outcome.Kind == AllocationOutcomeKind.Succeeded &&
        program.Table(run.Workflow.Name, run.Workflow.Version) is { } table &&
        table.Nodes.TryGetValue(node, out var definition) &&
        definition.Compensation is not null
            ? EmbeddedWorkflowKernelStore.AppliedLedgerEntry(run, node, effectId, grant.WorkId, effectId.ToString("N"))
            : null;

    /// <summary>Gives the rollback step that a stored dispatch names, or null for the dispatch of a node.</summary>
    private static EmbeddedKernelStagedDispatch? RollbackStepOf(string? stagedJson) =>
        stagedJson is not null &&
        stagedJson.Contains("\"rb\"", StringComparison.Ordinal) &&
        JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch) is { RollbackId: not null } staged
            ? staged
            : null;

    /// <summary>
    /// Begins the rollback of a run whose step failed with no handler, in place of the end of the run, when the run has
    /// ledger entries that are not rolled back.
    /// </summary>
    /// <returns>The outcome of the grant, or null when there is nothing to roll back and the end of the run commits as it is.</returns>
    private async ValueTask<AllocationOutcome?> TryBeginRollbackAsync(
        ServerPoolLane lane,
        ServerProgram program,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        DispatchedGrantPayload payload,
        ServerTransition failed,
        AllocationOutcome outcome,
        string? reason,
        CancellationToken cancellationToken)
    {
        var run = DescribeRun(payload);
        return failed is { IsSettled: true, RunStatus: ServerWorkflowRunStatus.Failed } &&
            await this.PlanRollbackOfFailureAsync(
                program, program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion), failed, failed.ExpectedRunRevision,
                payload.ContinuationContext!.CurrentNode!, WorkflowKernel.DecisionInputKind.Job, grant.InvocationId.ToString("D"), reason, cancellationToken) is { } step
                ? await this.CommitStepOfRollbackAsync(lane, run, grant, lease, step, outcome, cancellationToken)
                : null;
    }

    /// <summary>Plans the first rollback step of a run that a transition fails, with the records of that transition.</summary>
    /// <param name="program">The program of the run.</param>
    /// <param name="identity">The run.</param>
    /// <param name="failed">The transition that ends the run as failed.</param>
    /// <param name="revision">The revision from which the step commits.</param>
    /// <param name="node">The node that the run leaves.</param>
    /// <param name="kind">The kind of the input that failed the run.</param>
    /// <param name="input">The identity of that input.</param>
    /// <param name="reason">The reason of the failure, or null.</param>
    /// <param name="cancellationToken">Stops the read of the ledger.</param>
    /// <returns>The step in the stored forms of the server, or null when the run has nothing to roll back.</returns>
    private async ValueTask<EmbeddedWorkflowKernelStore.KernelRollbackStep?> PlanRollbackOfFailureAsync(
        ServerProgram program,
        WorkflowRunIdentity identity,
        ServerTransition failed,
        int revision,
        string node,
        WorkflowKernel.DecisionInputKind kind,
        string input,
        string? reason,
        CancellationToken cancellationToken)
    {
        if (program.Table(identity.Workflow.Name, identity.Workflow.Version) is not { } table ||
            !table.Nodes.Values.Any(static node => node.Compensation is not null))
        {
            return null;
        }

        var pending = await EmbeddedWorkflowKernelStore.ReadFailureRollbackLedgerAsync(this.dataSource, identity, failed.SideRecords, cancellationToken);
        if (pending.Count == 0)
        {
            return null;
        }

        var envelope = failed.Continuation.NextState;
        var state = UnwrapOrSerializeJsonElement(envelope.Payload);
        var loops = LoopsOf(failed.Continuation.LoopIterations);
        var now = await this.PortablePlanInstantAsync(program, cancellationToken);
        EmbeddedWorkflowKernelStore.KernelRollbackStep? stored;
        try
        {
            var planned = EmbeddedWorkflowKernelStore.PlanKernelFailureRollback(
                program.Catalog, routes: null, this.options.DefaultPool, identity, revision, state, loops, pending,
                runOriginJson: null, reason, now);
            stored = planned is null ? null : this.ToStoredRollbackStep(program, envelope, planned);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            stored = this.ReviewRollbackFailure(program, identity, envelope, state, loops, revision, node, kind, input, now, error);
        }

        return stored is null ? null : EmbeddedWorkflowKernelStore.WithRecordsOfFailure(stored, failed.SideRecords);
    }

    /// <summary>
    /// Gives a transition of a wait input the first step of the rollback that replaces its end, when it ends the run as
    /// failed and applied steps are open. A run leaves a wait in this way when the deadline of the next step passed.
    /// </summary>
    /// <remarks>
    /// The step is planned here with no transaction open, and only a run that waits is read, so no step of the run can add a
    /// ledger entry before the input commits. The input checks the revision.
    /// </remarks>
    private async ValueTask PlanRollbackAfterInputAsync(
        ServerProgram program,
        WorkflowRunIdentity identity,
        ServerTransition transition,
        int revision,
        string node,
        string? input,
        CancellationToken cancellationToken)
    {
        if (transition.EndsFailed)
        {
            transition.Rollback = await this.PlanRollbackOfFailureAsync(
                program, identity, transition, revision + 1, node, WorkflowKernel.DecisionInputKind.Position, input ?? node, reason: null, cancellationToken);
        }
    }

    /// <summary>
    /// Applies a wait input and begins the rollback of the run in one transaction: the input takes the run out of its wait,
    /// and the first rollback step commits from that revision.
    /// </summary>
    private async ValueTask<(WorkflowKernel.WaitInputCode Code, DateTimeOffset Now, bool NextWaitsForSignal)> ApplyInputThenRollBackAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        WorkflowKernel.WaitInput input,
        ServerTransition transition,
        EmbeddedWorkflowKernelStore.KernelRollbackStep step,
        CancellationToken cancellationToken)
    {
        var applied = await this.ApplyInputThenAsync(
            expectedRevision,
            input,
            transition,
            (owner: this, tenant, run, step, cancellationToken),
            static (state, transaction) => state.owner.SendRollbackStepAsync(
                state.owner.kernel, state.tenant, state.run, state.step, claim: null, carrier: null, close: null, transaction, state.cancellationToken),
            cancellationToken);
        applied.Committed?.Invoke();
        return (applied.Code, applied.Now, false);
    }

    /// <summary>
    /// Commits the outcome of a compensation job: the next step of its rollback, the same job again when the program allows
    /// one more attempt, or the end of the run.
    /// </summary>
    private async ValueTask<AllocationOutcome> CompleteCompensationAsync(
        ServerPoolLane lane,
        ServerProgram program,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        DispatchedGrantPayload payload,
        EmbeddedKernelStagedDispatch staged,
        StepExecutionOutcome stepOutcome,
        CancellationToken cancellationToken)
    {
        if (payload.ContinuationContext is not { CurrentState: { } envelope, CurrentNode: { Length: > 0 } node } context)
        {
            return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableStepUnplanned");
        }

        var run = DescribeRun(payload);
        var identity = program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
        var pending = await EmbeddedWorkflowKernelStore.ReadPendingKernelLedgerAsync(
            this.dataSource, grant.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken);
        var state = UnwrapOrSerializeJsonElement(envelope.Payload);
        var loops = LoopsOf(context.LoopIterations);
        var now = await this.PortablePlanInstantAsync(program, cancellationToken);
        var effective = stepOutcome.Outcome;
        (JsonElement State, WorkflowKernel.KernelSideRecord Mark)? undo = null;
        EmbeddedWorkflowKernelStore.KernelRollbackStep? step;
        try
        {
            var planned = program.PlanCompensationOutcome(
                identity, context.ExpectedRunRevision, node, state, loops, grant.InvocationId, staged, stepOutcome.Outcome,
                stepOutcome.Result, pending, this.options.DefaultPool, now, ref undo);
            effective = planned?.Outcome ?? stepOutcome.Outcome;
            step = planned is null ? null : this.ToStoredRollbackStep(program, envelope, planned.Value.Step);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            step = this.ReviewRollbackFailure(
                program, identity, envelope, state, loops, context.ExpectedRunRevision, node, WorkflowKernel.DecisionInputKind.Job,
                grant.InvocationId.ToString("D"), now, error, undo);
        }

        if (step is null)
        {
            return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableStepUnplanned");
        }

        var outcome = new AllocationOutcome(
            effective.Kind,
            ResultReference: effective.Kind == AllocationOutcomeKind.Succeeded ? stepOutcome.Result?.Value.GetRawText() : null,
            Reason: effective.Reason);
        return await this.CommitStepOfRollbackAsync(lane, run, grant, lease, step, outcome, cancellationToken);
    }

    /// <summary>
    /// Moves a failed rollback decision to review with its evidence (DR-5). The state and ledger mark of an undo
    /// that ran before the failure must commit with the review.
    /// </summary>
    private EmbeddedWorkflowKernelStore.KernelRollbackStep ReviewRollbackFailure(
        ServerProgram program,
        WorkflowRunIdentity identity,
        StateEnvelopeV1 envelope,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        int expectedRevision,
        string node,
        WorkflowKernel.DecisionInputKind kind,
        string input,
        DateTimeOffset now,
        Exception error,
        (JsonElement State, WorkflowKernel.KernelSideRecord Mark)? undone = null)
    {
        var review = DurableCoordinator.ReviewEmbeddedKernelDecision(
            expectedRevision,
            identity,
            runOriginJson: null,
            undone?.State ?? state,
            loops,
            WorkflowKernel.DecisionFailure.Of(error, kind, node, input),
            now);
        return this.ToStoredRollbackStep(
            program, envelope, new EmbeddedWorkflowKernelStore.KernelRollbackStep(review, undone is { } entry ? [entry.Mark] : [], Row: null, RetryDelay: null));
    }

    /// <summary>
    /// Gives a planned rollback step the stored forms of the server: the state in the envelope of the run, the job of the
    /// compensation beside its rollback step, and the served pool of that job.
    /// </summary>
    /// <exception cref="InvalidOperationException">The compensation job runs in a pool that takes no work from the queue.</exception>
    private EmbeddedWorkflowKernelStore.KernelRollbackStep ToStoredRollbackStep(
        ServerProgram program, StateEnvelopeV1 envelope, EmbeddedWorkflowKernelStore.KernelRollbackStep step)
    {
        var planned = step.Transition;
        string stagedJson = planned.StagedDispatch.ToStoredJson();
        ServerPoolLane? target = null;
        string storedState = this.ToStoredState(envelope, planned.StateJson, out JsonElement statePayload);
        if (planned.NextIntent is { } intent)
        {
            target = this.LaneOf(this.ServedPoolOf(program, intent.Job));
            if (!target.Kernel.QueueDeniedStarts || this.AdmitThroughAllocatorOnly)
            {
                throw new InvalidOperationException(
                    $"The pool '{target.Name}' admits work only through the allocator, and a compensation job starts from the queue of its pool.");
            }

            var stored = JsonNode.Parse(stagedJson)!.AsObject();
            string compDispatchJson = BuildStagedDispatchEnvelope(
                ToStagedDispatch(intent),
                envelope,
                statePayload,
                isPortableProgram: false).ToStoredJson();
            foreach (var (name, value) in JsonNode.Parse(compDispatchJson)!.AsObject())
            {
                stored[name] = value?.DeepClone();
            }

            stagedJson = stored.ToJsonString();
        }

        return step with
        {
            Transition = new DurableCoordinator.EmbeddedKernelTransition(
                planned.ExpectedRunRevision,
                planned.RunIdentity,
                new WorkflowActivationInputs(this.clock.GetUtcNow(), "{}"),
                ingressActor: null,
                workClass: null,
                planned.Status,
                DetachedJson.ParseElement(storedState),
                planned.LoopIterations,
                nextCursorId: null,
                planned.NextIntent,
                deterministicRunId: null,
                originJson: null,
                targetPool: target?.Name,
                customStagedJson: stagedJson)
            {
                Failure = planned.Failure,
            },
        };
    }

    /// <summary>
    /// Commits a rollback step under the lease of the step that ran. An effect permit gives a run a carrier lease with the
    /// same ids, and another host can answer the permit, so only the store knows the form: a kernel claim that does not
    /// hold goes again as a carrier claim.
    /// </summary>
    /// <returns>The outcome of the grant: <paramref name="outcome"/> when the step is committed, or what the refusal of the store means.</returns>
    private async ValueTask<AllocationOutcome> CommitStepOfRollbackAsync(
        ServerPoolLane lane,
        WorkflowKernel.Run run,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        EmbeddedWorkflowKernelStore.KernelRollbackStep step,
        AllocationOutcome outcome,
        CancellationToken cancellationToken)
    {
        var leaseId = WorkflowKernel.LeaseId.From(lease.LeaseId);
        for (int round = 0; round < StepCommitLimit; round++)
        {
            bool applied = grant.KernelLease &&
                await this.CommitRollbackStepAsync(
                    lane.Kernel, grant.Tenant, run, step, new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(grant.WorkId), leaseId),
                    carrier: null, close: null, cancellationToken) == WorkflowKernel.WaitInputCode.Applied;
            applied = applied ||
                await this.CommitRollbackStepAsync(
                    lane.Kernel, grant.Tenant, run, step, claim: null,
                    new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(grant.WorkId), leaseId),
                    close: null, cancellationToken) == WorkflowKernel.WaitInputCode.Applied;
            if (applied)
            {
                this.workReleasedByWaitRegistration[grant.WorkId] = 0;
                return outcome;
            }

            if (await this.ResolveRefusedCommitAsync(grant, lease, run, step.Transition.ExpectedRunRevision, outcome, cancellationToken) is { } decided)
            {
                return decided;
            }
        }

        return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "StepCommitRefused");
    }

    /// <summary>
    /// Sends one stored rollback step through <c>commit_transition_v1</c>, and then wakes the pool of the compensation job,
    /// or the waiters and the parent of a run that ended.
    /// </summary>
    /// <returns><c>Applied</c>, <c>Busy</c> when another transaction holds the run, or <c>Stale</c>. Only <c>Applied</c> wrote.</returns>
    private async ValueTask<WorkflowKernel.WaitInputCode> CommitRollbackStepAsync(
        WorkflowKernel source,
        string tenant,
        WorkflowKernel.Run run,
        EmbeddedWorkflowKernelStore.KernelRollbackStep step,
        WorkflowKernel.StepLeaseClaim? claim,
        WorkflowKernel.CarrierLeaseClaim? carrier,
        WorkflowKernel.ParentVisitClose? close,
        CancellationToken cancellationToken)
    {
        var (code, committed) = await this.SendRollbackStepAsync(source, tenant, run, step, claim, carrier, close, transaction: null, cancellationToken);
        committed?.Invoke();
        return code;
    }

    /// <summary>Sends one stored rollback step. With a transaction, the caller commits it and then runs the returned work.</summary>
    /// <returns>The code, and the work after the commit when the code is <c>Applied</c>.</returns>
    private async ValueTask<(WorkflowKernel.WaitInputCode Code, Action? Committed)> SendRollbackStepAsync(
        WorkflowKernel source,
        string tenant,
        WorkflowKernel.Run run,
        EmbeddedWorkflowKernelStore.KernelRollbackStep step,
        WorkflowKernel.StepLeaseClaim? claim,
        WorkflowKernel.CarrierLeaseClaim? carrier,
        WorkflowKernel.ParentVisitClose? close,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var committed = await EmbeddedWorkflowKernelStore.CommitKernelTransitionAsync(
            source,
            this.options.DefaultPool,
            tenant,
            run,
            step.Transition.ExpectedRunRevision,
            claim,
            step.Transition,
            step.Marks,
            callerTransaction: transaction,
            cancellationToken,
            rollback: step.Row,
            close: close,
            retryDelay: step.RetryDelay,
            carrierClaim: carrier);
        if (!committed.Applied)
        {
            return (committed.QueuedDispatch ? WorkflowKernel.WaitInputCode.Busy : WorkflowKernel.WaitInputCode.Stale, null);
        }

        var follow = new RollbackCommit(this, tenant, run, step, committed.TargetPool, committed.ScheduledWakeAtUtc);
        return (WorkflowKernel.WaitInputCode.Applied, follow.Notify);
    }

    private sealed class RollbackCommit(
        ServerWorkflowRuntime owner, string tenant, WorkflowKernel.Run run, EmbeddedWorkflowKernelStore.KernelRollbackStep step, string? pool, DateTimeOffset? wakeAt)
    {
        public void Notify() => owner.FollowRollbackStep(tenant, run, step, pool, wakeAt);
    }

    /// <summary>Wakes the pool of the next compensation job after the commit of a rollback step, or the waiters and the parent of a run that ended.</summary>
    private void FollowRollbackStep(
        string tenant, WorkflowKernel.Run run, EmbeddedWorkflowKernelStore.KernelRollbackStep step, string? pool, DateTimeOffset? wakeAt)
    {
        if (step.Transition.IsSettled)
        {
            this.PulseAttachWaiters(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
            this.HintParentOf(run.Scope);
            return;
        }

        this.EvictObservedSnapshotDetached(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
        var target = this.LaneOf(pool);
        if (wakeAt is not null)
        {
            target.Kernel.RecordTimedWaitParked();
        }
        else
        {
            target.Kernel.RecordQueuedWaiterAdded();
        }

        this.ArmLocalWakeTimer(wakeAt ?? this.clock.GetUtcNow(), notifyPeers: true, target.Name);
    }

    /// <summary>
    /// Refuses an operator verb that gives a new generation to a run with a rollback, open or complete. The checkpoints of
    /// a rollback name the undone node with the job of its compensation, so a restart from one would run that job as the
    /// job of the node, and the ledger of the run would no longer agree with its steps.
    /// </summary>
    /// <exception cref="WorkflowOperatorConflictException">The run has a rollback.</exception>
    private static async ValueTask RefuseAfterRollbackAsync(NpgsqlTransaction transaction, LockedRunHead locked, string scope, CancellationToken cancellationToken)
    {
        if (ServerProgramPlanner.IsProgramDeployment(locked.DeploymentId) &&
            await EmbeddedWorkflowKernelStore.TryReadKernelRollbackStateInTxAsync(transaction.Connection!, transaction, locked.RunId, cancellationToken) is { } rollback)
        {
            throw new WorkflowOperatorConflictException(
                rollback.Completed
                    ? $"Workflow run '{scope}' rolled back its completed steps, and a new generation cannot continue from them. Start a new run."
                    : $"Workflow run '{scope}' rolls back its completed steps, and a new generation would lose the rollback.");
        }
    }

    /// <summary>
    /// Refuses the restart of a fork arm that ended. The join has its outcome, so the parent never takes a second one. The
    /// rollback of the parent undoes the steps of the arm one time, so an effect that the arm applies again would stay.
    /// </summary>
    /// <exception cref="WorkflowOperatorConflictException">The run is an arm that gave its outcome to its join.</exception>
    private static async ValueTask RefuseEndedArmAsync(NpgsqlTransaction transaction, Guid runId, string scope, CancellationToken cancellationToken)
    {
        if (EmbeddedWorkflowKernelStore.TryParseForkArmScope(scope, out _, out Guid barrier, out _) &&
            await ServerWorkflowStore.HasArmOutcomeAsync(transaction, barrier, runId, cancellationToken))
        {
            throw new WorkflowOperatorConflictException(
                $"Workflow run '{scope}' is a fork arm that gave its outcome to its join, and its parent cannot take a second one. Restart the parent from a step before the fork, or start a new run.");
        }
    }
}
