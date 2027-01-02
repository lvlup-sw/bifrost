// =============================================================================
// <copyright file="ServerWorkflowRuntime.Composition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// The forks and the subworkflows of published programs on the server. The planner and the store functions are those of
/// the embedded host (<see cref="EmbeddedWorkflowKernelStore"/>): this file turns their plans into the stored forms of
/// the server and sends them from the commit points of the server.
/// </summary>
/// <remarks>
/// <para>
/// A child or an arm is a run of its own. <c>start_children_v1</c> moves the parent to <c>Waiting</c>, writes its links
/// or its barrier and inserts the new runs with their queue rows in one commit, which also releases the place of the
/// parent. So a parent that waits holds no lease, no place and no worker. The pools claim the new runs as they claim
/// each queued step.
/// </para>
/// <para>
/// The end of a child or of an arm settles its link or its arm in the commit of that end, and the settlement that
/// completes the wait writes the run-ready row of the parent. The timed sweep of the pool of the parent serves that row
/// from one snapshot. A second settlement of the same child or arm writes nothing.
/// </para>
/// </remarks>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>The kind of the resident payload of a claimed child or arm whose first position is not a dispatch.</summary>
    private const string RestingRunKind = "workflow-resting";

    /// <summary>
    /// Each attempt sends one wake. Delays of 2, 4, 8, 16 and 32 ms followed by 23 delays of 64 ms keep the
    /// total backoff at 1,534 ms while a locked parent gets another chance within 64 ms of the row becoming free.
    /// The run-ready row stays for a later sweep if the parent is still busy.
    /// </summary>
    private const int ParentWakeLimit = 29;

    /// <summary>
    /// Plans the fork or the subworkflow that a plan enters, with the planner of the embedded host. A composition that
    /// starts no run gives the plan that follows it. A composition that fails moves the run to review with the evidence
    /// (DR-5), but at a start it throws, because a start that fails stores nothing.
    /// </summary>
    /// <returns>The plan to commit, and the children or arms to start, or null when it starts none.</returns>
    private (DurableCoordinator.EmbeddedKernelTransition Planned, EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start? Children) PlanComposition(
        ServerProgram program,
        string deploymentId,
        DurableCoordinator.EmbeddedKernelTransition planned,
        StateEnvelopeV1 envelope,
        DateTimeOffset now,
        int expectedRevision,
        int? composesFromRevision)
    {
        if (planned.Failure is not null || !EmbeddedWorkflowKernelStore.EntersComposition(planned))
        {
            return (planned, null);
        }

        try
        {
            return EmbeddedWorkflowKernelStore.PlanKernelComposition(
                program.Catalog,
                routes: null,
                terminalMessages: null,
                this.options.DefaultPool,
                expectedRevision,
                runOriginJson: null,
                planned,
                now,
                composesFromRevision) switch
            {
                EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start start => (planned, this.ToServerStart(program, deploymentId, envelope, start)),
                EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded folded => (folded.Transition, null),
                _ => throw new InvalidOperationException($"The program cannot start the children of the node '{planned.NextNode}'."),
            };
        }
        catch (Exception error) when (error is not OperationCanceledException && expectedRevision > 0)
        {
            var review = DurableCoordinator.ReviewEmbeddedKernelDecision(
                expectedRevision,
                planned.RunIdentity,
                runOriginJson: null,
                planned.StateElement,
                planned.LoopIterations,
                WorkflowKernel.DecisionFailure.Of(
                    error,
                    WorkflowKernel.DecisionInputKind.Position,
                    planned.NextNode ?? string.Empty,
                    expectedRevision.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                now);
            if (planned.SideRecords is { Count: > 0 } carried)
            {
                review.Carry(carried);
            }

            return (review, null);
        }
    }

    /// <summary>
    /// Gives the planned start the stored forms of the server: the states in envelopes, the staged dispatches, the
    /// deployment of the parent, and the served pool of each first job.
    /// </summary>
    /// <exception cref="InvalidOperationException">A new run has its first job in a pool that takes no start from the queue.</exception>
    private EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start ToServerStart(
        ServerProgram program, string deploymentId, StateEnvelopeV1 parent, EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start start)
    {
        var runs = new WorkflowKernel.ChildRunStart[start.Runs.Count];
        for (int i = 0; i < runs.Length; i++)
        {
            var planned = start.Runs[i];
            var lane = this.LaneOf(planned.FirstDispatch is { } first ? this.ServedPoolOf(program, first.Job) : null);
            if (!lane.Kernel.QueueDeniedStarts || this.AdmitThroughAllocatorOnly)
            {
                throw new InvalidOperationException(
                    $"The pool '{lane.Name}' admits work only through the allocator, and a child run or a fork arm starts from the queue of its pool.");
            }

            var childEnvelope = planned.Call is null ? parent : parent with { SchemaId = planned.StateSchema, SchemaVersion = 1 };
            string storedChildState = this.ToStoredState(childEnvelope, planned.StateJson, out JsonElement childPayload);
            runs[i] = planned with
            {
                DeploymentId = deploymentId,
                StateJson = storedChildState,
                StagedJson = planned.FirstDispatch is { } dispatch
                    ? BuildStagedDispatchEnvelope(ToStagedDispatch(dispatch), childEnvelope, childPayload, isPortableProgram: true).ToStoredJson()
                    : null,
                Pool = lane.Name,
            };
        }

        return start with { Runs = runs, StateJson = this.ToStoredState(parent, start.StateJson, out _) };
    }

    private string ToStoredState(StateEnvelopeV1 envelope, string stateJson, out JsonElement payload)
    {
        payload = Bifrost.Buffers.DetachedJson.ParseElement(stateJson);
        var next = envelope with { Payload = payload, Digest = ComputeFastPrefixedSha256(payload) };
        var validated = this.ValidateAndPrepareStateEnvelope(next);
        return SerializeStoredStateEnvelope(next, validated.Payload, validated.IsCompactInline);
    }

    /// <summary>Makes the transition of a parent that starts <paramref name="children"/> and waits for them.</summary>
    private ServerTransition ToWaitForChildren(EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children, int expectedRevision)
    {
        var next = DeserializeStoredStateEnvelope(children.StateJson)!;
        var continuation = new SpeculativeContinuationV1
        {
            ExpectedRunRevision = expectedRevision,
            NextState = next,
            NextNode = children.Node,
            LoopIterations = JsonSerializer.Deserialize<Dictionary<string, int>>(children.LoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal),
        };
        return new ServerTransition(
            this,
            continuation,
            this.ValidateAndPrepareStateEnvelope(next),
            ServerWorkflowRunStatus.Waiting,
            failure: null,
            sideRecords: null,
            pool: null,
            sleepDelay: null,
            admissionDeadline: null,
            children: children,
            endsFailed: false,
            isPortableProgram: true,
            sleepUntil: null);
    }

    /// <summary>Sends one start of children or arms: the state and the wait of the parent, its links or its barrier, and the new runs.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="run">The parent.</param>
    /// <param name="revision">The revision of the parent before the start.</param>
    /// <param name="children">The start, in the stored forms of the server.</param>
    /// <param name="pool">The served pool that wakes the parent, or null for the default pool.</param>
    /// <param name="claim">The lease that the parent holds, or null.</param>
    /// <param name="transaction">The transaction of a caller that owns the commit, or null.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <param name="waitForLock">False gives <c>Busy</c> at once when another transaction holds the parent.</param>
    /// <returns>The result code. Only <c>Applied</c> wrote.</returns>
    /// <remarks>
    /// A start under a step lease goes through the kernel of its pool, so the forks that wait for the same pool row share a
    /// commit and a pool row that another session holds delays no fork of another pool.
    /// </remarks>
    private async ValueTask<WorkflowKernel.WaitInputCode> StartChildrenAsync(
        string tenant,
        WorkflowKernel.Run run,
        int revision,
        EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children,
        string? pool,
        WorkflowKernel.StepLeaseClaim? claim,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken,
        bool waitForLock = true)
    {
        var kernel = claim is null ? this.kernel : this.LaneOf(pool).Kernel;
        var result = await kernel.StartChildrenAsync(
            new WorkflowKernel.ChildrenStart
            {
                Parent = KeyOf(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope),
                Generation = WorkflowKernel.RunGeneration.From(run.Generation),
                Revision = WorkflowKernel.RunRevision.From(revision),
                Claim = claim,
                Composition = children.Composition,
                Node = children.Node,
                StateJson = children.StateJson,
                LoopsJson = children.LoopsJson,
                Pool = pool ?? this.options.DefaultPool,
                Children = children.Runs,
                Consumed = children.Consumed,
                MembersJson = children.MembersJson,
                SideRecords = children.SideRecords,
                WaitForLock = waitForLock,
                CallerTransaction = transaction,
            },
            cancellationToken);
        return result.Match(
            applied: static _ => WorkflowKernel.WaitInputCode.Applied,
            stale: static _ => WorkflowKernel.WaitInputCode.Stale,
            busy: static _ => WorkflowKernel.WaitInputCode.Busy,
            conflict: static _ => WorkflowKernel.WaitInputCode.Conflict,
            notFound: static _ => WorkflowKernel.WaitInputCode.NotFound,
            superseded: static _ => WorkflowKernel.WaitInputCode.Superseded,
            terminal: static _ => WorkflowKernel.WaitInputCode.Terminal,
            invalid: static invalid => Refuse<WorkflowKernel.WaitInputCode>("The kernel refused the start of the children: " + invalid.Reason));
    }

    /// <summary>
    /// Commits a run at a fork or a subworkflow with its new runs in one exchange. With <paramref name="claim"/> the run
    /// leaves a step, and the function releases the pool place of that step in the same commit.
    /// </summary>
    /// <returns>True when the start is committed. False when the claim or the revision is not current.</returns>
    private async ValueTask<bool> EnterCompositionAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children,
        string? pool,
        WorkflowKernel.StepLeaseClaim? claim,
        CancellationToken cancellationToken)
    {
        if (await this.StartChildrenAsync(tenant, run, expectedRevision, children, pool, claim, transaction: null, cancellationToken)
            != WorkflowKernel.WaitInputCode.Applied)
        {
            return false;
        }

        if (claim is { } released)
        {
            this.workReleasedByWaitRegistration[released.Work.Value] = 0;
        }

        this.HintStartedChildren(children);
        return true;
    }

    /// <summary>
    /// Applies a wait input whose successor starts children, in one transaction: the input takes the run out of its wait,
    /// and the children start from that revision. The children were planned before, so no function of the program runs
    /// while the transaction is open.
    /// </summary>
    private async ValueTask<(WorkflowKernel.WaitInputCode Code, DateTimeOffset Now, bool NextWaitsForSignal)> ApplyInputThenStartChildrenAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        WorkflowKernel.WaitInput input,
        ServerTransition transition,
        EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children,
        CancellationToken cancellationToken)
    {
        var applied = await this.ApplyInputThenAsync(
            expectedRevision,
            input,
            transition,
            (owner: this, tenant, run, expectedRevision, children, transition, cancellationToken),
            static async (state, transaction) => (await state.owner.StartChildrenAsync(
                state.tenant, state.run, state.expectedRevision + 1, state.children, state.transition.WaitPool, claim: null, transaction, state.cancellationToken), null),
            cancellationToken);
        if (applied.Code == WorkflowKernel.WaitInputCode.Applied)
        {
            this.HintStartedChildren(children);
        }

        return (applied.Code, applied.Now, false);
    }

    /// <summary>
    /// Applies a wait input and then a second call from the revision that the input made, in one transaction. The second
    /// call was planned before, so no function of the program runs while the transaction is open. Neither call commits when
    /// one of them is refused.
    /// </summary>
    private async ValueTask<(WorkflowKernel.WaitInputCode Code, DateTimeOffset Now, Action? Committed)> ApplyInputThenAsync<TState>(
        int expectedRevision,
        WorkflowKernel.WaitInput input,
        ServerTransition transition,
        TState state,
        Func<TState, NpgsqlTransaction, ValueTask<(WorkflowKernel.WaitInputCode Code, Action? Committed)>> follow,
        CancellationToken cancellationToken)
    {
        var proposed = input.WithProposal(
            new WorkflowKernel.WaitProposal(WorkflowKernel.RunRevision.From(expectedRevision), WorkflowKernel.WaitSuccessor.PassToComposition(), transition.StateJson)
            {
                LoopsJson = transition.LoopsJson,
            });
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var applied = (await this.kernel.ApplyWaitInputsAsync(
            [proposed],
            new WorkflowKernel.WaitInputBatchOptions
            {
                Pool = this.options.DefaultPool,
                CallerTransaction = transaction,
                InternallyOwnedTransaction = true,
                WaitForLock = true,
            },
            cancellationToken))[0];
        if (applied.Code != WorkflowKernel.WaitInputCode.Applied)
        {
            return (applied.Code, applied.Facts.Now, null);
        }

        var followed = await follow(state, transaction);
        if (followed.Code != WorkflowKernel.WaitInputCode.Applied)
        {
            return (followed.Code, applied.Facts.Now, null);
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        await this.EvictObservedSnapshotAsync(input.Run.Tenant, input.Run.WorkflowName, input.Run.WorkflowVersion, input.Run.Scope);
        return (followed.Code, applied.Facts.Now, followed.Committed);
    }

    /// <summary>Makes the resident payload of a claimed child or arm that has no dispatch at its first position.</summary>
    private static DispatchedGrantPayload RestingPayload(
        WorkflowKernel.Run run, string? node, int revision, StateEnvelopeV1 state, Dictionary<string, int> loops) =>
        new()
        {
            Kind = RestingRunKind,
            DeploymentId = run.DeploymentId,
            GraphDigest = run.GraphDigest,
            WorkflowName = run.WorkflowName,
            WorkflowVersion = run.WorkflowVersion,
            WorkflowScope = run.Scope,
            Generation = run.Generation,
            ContinuationContext = new StepContinuationContextV1
            {
                WorkflowName = run.WorkflowName,
                WorkflowVersion = run.WorkflowVersion,
                Scope = run.Scope,
                DeploymentId = run.DeploymentId,
                GraphDigest = run.GraphDigest,
                CurrentNode = node ?? string.Empty,
                ExpectedRunRevision = revision,
                CurrentState = state,
                LoopIterations = loops,
            },
        };

    /// <summary>
    /// Plans and commits the first position of a claimed child or arm that is not a dispatch: a wait, a fork, a
    /// subworkflow or an end. No worker is asked.
    /// </summary>
    /// <returns>The outcome of the grant, and the next step when the position after a folded composition is a dispatch in the same pool.</returns>
    private async ValueTask<(AllocationOutcome Outcome, ServerKernel.FusedNextStepGrant? Next)> CommitRestingRunAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        DispatchedGrantPayload payload,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken)
    {
        var run = DescribeRun(payload);
        var context = payload.ContinuationContext
            ?? throw new InvalidOperationException("Resting run payload requires ContinuationContext.");
        var currentState = context.CurrentState
            ?? throw new InvalidOperationException("Resting run payload requires CurrentState.");
        if (await this.ResolveProgramAsync(grant.Tenant, run.DeploymentId, run.GraphDigest, cancellationToken) is not { } program)
        {
            return (new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableProgramUnavailable"), null);
        }

        var recordedAt = await this.PortablePlanInstantAsync(program, cancellationToken);
        if (program.PlanPosition(
                program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion),
                context.ExpectedRunRevision,
                string.IsNullOrEmpty(context.CurrentNode) ? null : context.CurrentNode,
                UnwrapOrSerializeJsonElement(currentState.Payload),
                LoopsOf(context.LoopIterations),
                recordedAt) is not { } planned)
        {
            return (new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableProgramUnavailable"), null);
        }

        var transition = this.ToServerTransition(program, run.DeploymentId, planned, currentState, recordedAt, context.ExpectedRunRevision);
        return await this.CommitPortableTransitionAsync(
            lane, grant, grant, lease, run, transition, new AllocationOutcome(AllocationOutcomeKind.Succeeded), fromDispatcherWorker, cancellationToken);
    }

    /// <summary>
    /// Serves the run-ready row of a parent that waits for children or for a join. The parent, its settled children and
    /// its arms are one snapshot, the shared planner folds or merges them, and the result is one wait input or one refill
    /// of a child set. A plan that fails moves the parent to review with the evidence (DR-5), so the sweep does not plan it
    /// again. A locked parent gives <c>Busy</c>, and the same plan goes again.
    /// </summary>
    /// <returns>True when the row is for a parent that waits for children or for a join.</returns>
    private ValueTask<bool> TryWakeParentAsync(WorkflowKernel.DueSleepCursor due, CancellationToken cancellationToken) =>
        this.TryWakeParentAsync(due.Tenant, due.Run, null, cancellationToken);

    /// <summary>Serve the exact parent immediately. Its durable deadline covers the loss of the finish reply.</summary>
    private async ValueTask ResumeInlineJoinAsync(ServerPoolLane lane, WorkflowKernel.InlineJoin claim)
    {
        this.ArmLocalWakeTimer(claim.Until, notifyPeers: false, lane.Name);
        try
        {
            _ = await this.TryWakeParentAsync(claim.Tenant, claim.Parent, claim, this.resources.StopToken);
        }
        catch (Exception error)
        {
            WakeTimerFaulted(this.Logger, error);
        }
    }

    private async ValueTask<bool> TryWakeParentAsync(string tenant, WorkflowKernel.Run parent, WorkflowKernel.InlineJoin? claim, CancellationToken cancellationToken)
    {
        if (!ServerProgramPlanner.IsProgramDeployment(parent.DeploymentId))
        {
            return false;
        }

        var stored = await this.kernel.ReadRunSnapshotAsync(
            KeyOf(tenant, parent.WorkflowName, parent.WorkflowVersion, parent.Scope), callerTransaction: null, cancellationToken);
        if (stored is null || !IsWaitingParent(stored) || (claim is not null && !claim.Matches(stored)) ||
            await this.ResolveProgramAsync(tenant, stored.DeploymentId, stored.GraphDigest, cancellationToken) is not { } program)
        {
            return false;
        }

        var run = parent.PinnedAs(stored);
        var identity = program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
        string storedStateJson = stored.StateJson ?? throw new InvalidOperationException("Waiting parent snapshot requires StateJson.");
        var storedEnvelope = DeserializeStoredStateEnvelope(storedStateJson)
            ?? throw new InvalidOperationException("Waiting parent snapshot has invalid StateJson.");
        var (wake, transition, refill, rollback) = this.PlanParentWake(program, run, identity, stored, storedEnvelope);
        if (transition is not null)
        {
            string storedNode = stored.Node ?? throw new InvalidOperationException("Waiting parent snapshot requires Node.");
            await this.PlanRollbackAfterInputAsync(program, identity, transition, stored.Revision, storedNode, stored.Visit?.ToString("D"), cancellationToken);
        }

        var pause = TimeSpan.FromMilliseconds(2);
        for (int attempt = 0; attempt < ParentWakeLimit; attempt++)
        {
            WorkflowKernel.WaitInputCode code;
            if (transition is not null)
            {
                var wakeInput = wake ?? throw new InvalidOperationException("Parent wake transition requires a WaitInput.");
                (code, _, bool nextWaitsForSignal) = await this.ApplyDecidedInputAsync(tenant, run, stored.Revision, wakeInput, transition, cancellationToken, maxAttempts: 1);
                await OfferNextSignalsAsync(tenant, cancellationToken, run, nextWaitsForSignal);
            }
            else if (refill is not null)
            {
                code = await this.StartChildrenAsync(
                    tenant, run, stored.Revision, refill, pool: null, claim: null, transaction: null, cancellationToken, waitForLock: false);
                HintCommittedChildren(refill, code);
            }
            else if (rollback is var (step, close))
            {
                code = await this.CommitRollbackStepAsync(this.kernel, tenant, run, step, claim: null, carrier: null, close, cancellationToken);
            }
            else if (wake is not null)
            {
                code = (await this.kernel.ApplyWaitInputsAsync([wake], this.WaitInputOptions(), cancellationToken))[0].Code;
                NotifyCommittedParent(tenant, run, code);
            }
            else
            {
                return true;
            }

            if (code != WorkflowKernel.WaitInputCode.Busy || attempt + 1 == ParentWakeLimit)
            {
                return true;
            }

            await Task.Delay(pause, cancellationToken);
            pause = pause < TimeSpan.FromMilliseconds(64) ? pause * 2 : pause;
        }

        return true;

        void HintCommittedChildren(
            EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start refill,
            WorkflowKernel.WaitInputCode code)
        {
            if (code != WorkflowKernel.WaitInputCode.Applied)
            {
                return;
            }

            this.HintStartedChildren(refill);
            this.HintRunReadyRows();
        }

        void NotifyCommittedParent(string tenant, WorkflowKernel.Run run, WorkflowKernel.WaitInputCode code)
        {
            if (code == WorkflowKernel.WaitInputCode.Applied)
            {
                this.PulseAttachWaiters(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
            }
        }

        async ValueTask OfferNextSignalsAsync(
            string tenant,
            CancellationToken cancellationToken,
            WorkflowKernel.Run run,
            bool nextWaitsForSignal)
        {
            if (nextWaitsForSignal)
            {
                await this.OfferStoredSignalsAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken);
            }
        }
    }

    /// <summary>
    /// Decides the wake of a parent that can share a commit with the wakes of other parents: one wait input that carries its
    /// successor. A rollback, a refill, a review, a probe and a successor that starts children need their own path, and so
    /// does an end as failed, which can start a rollback.
    /// </summary>
    /// <returns>The input and its decision, or null for a row that <see cref="TryWakeParentAsync"/> must serve alone.</returns>
    private async ValueTask<(WorkflowKernel.WaitInput Input, DecidedSuccessor Decided)?> DecidePageableParentWakeAsync(
        WorkflowKernel.DueSleepCursor due, WorkflowKernel.RunSnapshot stored, CancellationToken cancellationToken)
    {
        if (!IsWaitingParent(stored) ||
            await this.ResolveProgramAsync(due.Tenant, stored.DeploymentId, stored.GraphDigest, cancellationToken) is not { } program)
        {
            return null;
        }

        var run = due.Run.PinnedAs(stored);
        var identity = program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
        var (wake, transition, _, _) = this.PlanParentWake(program, run, identity, stored, DeserializeStoredStateEnvelope(stored.StateJson!)!);
        if (wake is null || transition is not { EndsFailed: false, FollowsInput: false })
        {
            return null;
        }

        var decided = await this.DecideSuccessorAsync(due.Tenant, run, stored.Revision, transition, cancellationToken);
        return (wake.WithProposal(decided.Proposal), decided);
    }

    /// <summary>Tells if the snapshot is of a run that waits for its children or for a join.</summary>
    private static bool IsWaitingParent(WorkflowKernel.RunSnapshot stored) =>
        stored is { VisitKind: WorkflowKernel.WaitKindChildren or WorkflowKernel.WaitKindFork, Visit: not null, Node: not null, StateJson: not null };

    /// <summary>Plans the wake of a parent from its stored snapshot, whose states are in the envelopes of the server.</summary>
    /// <returns>The input with its transition, or a refill, or the first rollback step with the visit that it closes, or an input that carries its own proposal or none. All are null when this host can plan nothing.</returns>
    private (
        WorkflowKernel.WaitInput? Wake,
        ServerTransition? Transition,
        EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start? Refill,
        (EmbeddedWorkflowKernelStore.KernelRollbackStep Step, WorkflowKernel.ParentVisitClose Close)? Rollback) PlanParentWake(
        ServerProgram program, WorkflowKernel.Run run, WorkflowRunIdentity identity, WorkflowKernel.RunSnapshot stored, StateEnvelopeV1 envelope)
    {
        try
        {
            var host = new EmbeddedWorkflowKernelStore.KernelWaitHost
            {
                Kernel = this.kernel,
                Pool = this.options.DefaultPool,
                ServiceSchema = string.Empty,
                DataSource = this.dataSource,
                Activations = program.Catalog,
            };
            var view = stored with
            {
                StateJson = PayloadOf(stored.StateJson),
                Children = [.. stored.Children.Select(static child => child with { StateJson = PayloadOf(child.StateJson) })],
                Arms = [.. stored.Arms.Select(static arm => arm with { StateJson = PayloadOf(arm.StateJson) })],
            };
            return EmbeddedWorkflowKernelStore.PlanKernelParentWake(host, identity, view) switch
            {
                EmbeddedWorkflowKernelStore.KernelParentWake.Input input => (
                    input.Wake,
                    this.ToServerTransition(program, run.DeploymentId, input.Transition, envelope, stored.Now, stored.Revision, composesFromRevision: stored.Revision + 1),
                    null,
                    null),
                EmbeddedWorkflowKernelStore.KernelParentWake.Refill refill => (null, null, this.ToServerStart(program, run.DeploymentId, envelope, refill.Start), null),
                EmbeddedWorkflowKernelStore.KernelParentWake.Probe probe => (probe.Wake, null, null, null),
                EmbeddedWorkflowKernelStore.KernelParentWake.Rollback rollback when EmbeddedWorkflowKernelStore.PlanKernelRollbackAtWake(
                    program.Catalog, routes: null, this.options.DefaultPool, identity, view, rollback, recorded: null) is { } step => (
                    null,
                    null,
                    null,
                    (this.ToStoredRollbackStep(program, envelope, step),
                        rollback.Fork
                            ? WorkflowKernel.ParentVisitClose.Barrier(rollback.Visit)
                            : WorkflowKernel.ParentVisitClose.ChildLink(rollback.Visit))),
                _ => (null, null, null, null),
            };
        }
        catch (Exception failure) when (failure is not OperationCanceledException)
        {
            return (EmbeddedWorkflowKernelStore.ReviewKernelParentWake(identity, stored, failure).Wake, null, null, null);
        }

        static string? PayloadOf(string? stateJson) =>
            stateJson is not null && DeserializeStoredStateEnvelope(stateJson) is { } state ? UnwrapOrSerializeJsonElement(state.Payload).GetRawText() : stateJson;
    }

    /// <summary>
    /// Wakes the pools that hold the queue rows of new children or arms. The hint of a pool counts each row, because a claim
    /// subtracts each row that it takes, and a count of zero leaves the other rows to the idle poll.
    /// </summary>
    private void HintStartedChildren(EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children)
    {
        foreach (var queued in children.Runs.GroupBy(static child => child.Pool!, StringComparer.Ordinal))
        {
            var kernel = this.LaneOf(queued.Key).Kernel;
            foreach (var _ in queued)
            {
                kernel.RecordQueuedWaiterAdded();
            }

            this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true, queued.Key);
        }
    }

    /// <summary>
    /// Wakes the timed sweep after the end of a child or of an arm, because that commit can have written the run-ready row
    /// of the parent. The end does not know the pool of the parent, so each served pool gets the hint.
    /// </summary>
    private void HintParentOf(string scope)
    {
        if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(scope))
        {
            this.HintRunReadyRows();
        }
    }

    private void HintRunReadyRows()
    {
        foreach (var lane in this.lanes)
        {
            lane.Kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true, lane.Name);
        }
    }

    /// <summary>Tells whether a node of a published program is a fork, a join or a subworkflow.</summary>
    private async ValueTask<bool> CompositionNodeAsync(
        string tenant, string workflowName, int workflowVersion, string deploymentId, string graphDigest, string node, CancellationToken cancellationToken) =>
        await this.ResolveProgramAsync(tenant, deploymentId, graphDigest, cancellationToken) is { } program &&
        program.Table(workflowName, workflowVersion) is { } table &&
        table.Nodes.TryGetValue(node, out var definition) &&
        definition.Kind is NodeKind.Fork or NodeKind.Join or NodeKind.Subworkflow;

    /// <summary>
    /// Refuses an operator verb that gives the run a new generation while the run rests at a fork or a subworkflow, or
    /// while it is a child or an arm that has not taken its first position. Its children belong to the generation that
    /// started them, so the new generation would wait for results that never come. An operator acts on the child instead.
    /// </summary>
    /// <exception cref="WorkflowOperatorConflictException">The run waits for child runs or did not begin.</exception>
    private async ValueTask RefuseWhileChildrenRunAsync(
        string tenant, string workflowName, int workflowVersion, string scope, LockedRunHead locked, CancellationToken cancellationToken)
    {
        bool rests = locked.CurrentNode is { } node
            ? await this.CompositionNodeAsync(tenant, workflowName, workflowVersion, locked.DeploymentId, locked.GraphDigest, node, cancellationToken)
            : locked.Status == ServerWorkflowRunStatus.Running && ServerProgramPlanner.IsProgramDeployment(locked.DeploymentId);
        if (rests)
        {
            throw new WorkflowOperatorConflictException(
                $"Workflow run '{scope}' waits for its child runs or did not begin, and a new generation would lose their results. Act on the child run, or wait for it.");
        }
    }
}
