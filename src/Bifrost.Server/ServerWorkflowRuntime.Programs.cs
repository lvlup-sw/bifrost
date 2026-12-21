// =============================================================================
// <copyright file="ServerWorkflowRuntime.Programs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Server;

/// <summary>
/// The runs of published format 4 programs on the server (DR-12, task 5.1). The server plans each transition of such a
/// run in process with the planner that the embedded host uses, so a portable run makes no <c>bindings:evaluate</c>
/// call. The plan becomes the same <see cref="ServerTransition"/> that a worker continuation becomes, and everything
/// after that is one path: the lanes, the wait functions and the recovery of the server.
/// </summary>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>Gets the planner of published programs, or null when the host serves none.</summary>
    internal ServerProgramPlanner? Programs { get; init; }

    /// <summary>Gets the number of <c>bindings:evaluate</c> batches that this host sent to workers.</summary>
    internal long RemoteBindingBatchCount => this.remoteBindings.SentBatchCount;

    /// <summary>Finds the program of a run of a published program, or null for a run of a worker graph.</summary>
    private ValueTask<ServerProgram?> ResolveProgramAsync(string tenant, string? deploymentId, string graphDigest, CancellationToken cancellationToken)
    {
        if (this.Programs is not { } programs || !ServerProgramPlanner.IsProgramDeployment(deploymentId))
        {
            return ValueTask.FromResult<ServerProgram?>(null);
        }

        return programs.TryGetPinned(tenant, deploymentId, graphDigest, out var held)
            ? ValueTask.FromResult<ServerProgram?>(held)
            : programs.ResolvePinnedAsync(tenant, deploymentId, graphDigest, cancellationToken);
    }

    /// <summary>
    /// Starts a run of a published program when a published service owns the workflow name. The first transition is
    /// planned from the entry node with no worker call, and it commits as any start does (DR-12).
    /// </summary>
    /// <remarks>
    /// The server alone plans a run of a published program (DR-12, task 5.2). So a start of such a workflow that carries a
    /// <c>precomputedStart</c>, or that names a worker deployment, is refused before anything is stored. A caller cannot
    /// choose the first state, node or dispatch of the run.
    /// </remarks>
    /// <returns>The snapshot of the run, or null when no published program serves the workflow.</returns>
    /// <exception cref="ArgumentException">The start carries a <c>precomputedStart</c> or names a deployment.</exception>
    /// <exception cref="InvalidOperationException">The program is retired, has no such workflow, or the first state or the plan of the entry fails.</exception>
    private async ValueTask<ServerWorkflowSnapshot?> TryStartPublishedAsync(
        string tenant,
        ServerWorkflowStartRequest request,
        ValidatedStateEnvelope validatedInitial,
        CancellationToken cancellationToken,
        ServerWorkflowSignalRequest? initialSignal = null)
    {
        if (this.Programs is not { } programs)
        {
            return null;
        }

        var resolution = await programs.ResolveStartAsync(tenant, request.WorkflowName, cancellationToken);
        var (published, activationId) = resolution.Match<(ResolvedProgram.Published?, string?)>(
            static (program, activation) => (program.Match<ResolvedProgram.Published?>(static _ => null, static found => found), activation),
            static () => (null, null),
            () => throw new InvalidOperationException($"The program of the workflow '{request.WorkflowName}' is retired and starts no new run."));
        if (published is null || activationId is null)
        {
            return null;
        }

        if (request.PrecomputedStart is not null)
        {
            throw new ArgumentException(
                $"The workflow '{request.WorkflowName}' is a published program, and the server plans its start. Send the start without precomputedStart.",
                nameof(request));
        }

        if (request.DeploymentId is not null)
        {
            throw new ArgumentException(
                $"The workflow '{request.WorkflowName}' is a published program, and the deployment '{request.DeploymentId}' does not serve it.",
                nameof(request));
        }

        var program = programs.Program(published);
        var table = program.Table(request.WorkflowName, request.WorkflowVersion)
            ?? throw new InvalidOperationException($"The active program of the workflow '{request.WorkflowName}' has no version {request.WorkflowVersion}.");
        if (program.CheckStartState(request.WorkflowName, request.WorkflowVersion, validatedInitial.Payload) is { } fault)
        {
            throw new InvalidOperationException(fault);
        }

        var run = program.Run(request.Scope, 1, request.WorkflowName, request.WorkflowVersion);
        var planned = this.ToServerTransition(program, program.PlanStart(run, validatedInitial.Payload, this.clock.GetUtcNow()), request.InitialState, expectedRevision: 0);
        var binding = new RegisteredWorkflowBinding(ServerProgramPlanner.DeploymentOf(activationId), program.Digest, table);
        return await this.CommitNewWorkflowRunAsync(
            tenant,
            request.WorkflowName,
            request.WorkflowVersion,
            request.Scope,
            request.OperationKey,
            binding,
            planned.Continuation,
            planned.ValidatedState,
            initialSignal,
            request.AdmissionDeadline,
            cancellationToken,
            planned);
    }

    /// <summary>
    /// Makes the start part of a signal-with-start, so that it takes the same published path as a start (DR-12). The
    /// operation key is the signal identity, as on the worker path.
    /// </summary>
    private static ServerWorkflowStartRequest ToPublishedStart(ServerWorkflowSignalWithStartRequest request) => new()
    {
        WorkflowName = request.WorkflowName,
        WorkflowVersion = request.WorkflowVersion,
        Scope = request.Scope,
        InitialState = request.InitialState,
        OperationKey = request.SignalDeduplicationId,
        DeploymentId = request.DeploymentId,
    };

    /// <summary>
    /// Refuses an operator verb that would move a run of a published program to another deployment, or a run of a worker
    /// graph to a program (DR-12). Only the server plans a run of a program, so neither a worker <c>upcast_and_prepare</c>
    /// nor a caller can choose its state, node or deployment. The refusal comes before anything is stored.
    /// </summary>
    /// <exception cref="DeploymentPreflightException">The verb would move a program run, or bind a run to a program.</exception>
    private static void RefuseOperatorMoveOfProgram(string currentDeploymentId, string targetDeploymentId, string scope)
    {
        bool crossDeployment = !string.Equals(currentDeploymentId, targetDeploymentId, StringComparison.Ordinal);
        if (crossDeployment && (ServerProgramPlanner.IsProgramDeployment(currentDeploymentId) || ServerProgramPlanner.IsProgramDeployment(targetDeploymentId)))
        {
            throw new DeploymentPreflightException(
                $"The run '{scope}' cannot move from '{currentDeploymentId}' to '{targetDeploymentId}': only the server plans a run of a published program. Use workflows:migrate for a run in review.");
        }
    }

    /// <summary>
    /// Plans the transition of a step of a run of a published program from the resident state of its grant (DR-12). The
    /// continuation of the worker is not read.
    /// </summary>
    /// <returns>The transition, or null when the resident payload has no state or the node is not a dispatch of the program.</returns>
    private DurableCoordinator.EmbeddedKernelTransition? PlanPortableStep(ServerProgram program, AllocatedWorkGrant grant, DispatchedGrantPayload payload, StepExecutionOutcome outcome)
    {
        if (payload.ContinuationContext is not { CurrentState: { } envelope } context
            || string.IsNullOrEmpty(context.CurrentNode))
        {
            return null;
        }

        var run = program.Run(payload.WorkflowScope!, payload.EffectiveGeneration, payload.WorkflowName!, payload.EffectiveWorkflowVersion);
        var planned = program.PlanStepOutcome(
            run,
            context.ExpectedRunRevision,
            context.CurrentNode,
            UnwrapOrSerializeJsonElement(envelope.Payload),
            LoopsOf(context.LoopIterations),
            grant.InvocationId,
            grant.WorkId,
            outcome.Outcome,
            outcome.Result,
            this.clock.GetUtcNow(),
            payload.ParsedEffectId != Guid.Empty ? payload.ParsedEffectId :
                Guid.TryParse(payload.EffectScope, out var effect) ? effect : grant.InvocationId);
        return planned;
    }

    /// <summary>
    /// Commits the outcome of a step of a run of a published program from its resident state with one lane call
    /// (DR-12). A dispatch in the same pool hands the lease to the next step, a dispatch in another served pool hands
    /// the run to that pool, an end or a failed decision finishes the step with its status and evidence, and a wait
    /// registers with its visit in the pool of the step. A success with an open effect permit, and a review outcome of
    /// the worker, keep the quarantine of the legacy path. The continuation of the worker is not read.
    /// </summary>
    /// <returns>The outcome of the step, and the next step when the lease went to it in the same pool.</returns>
    private async ValueTask<(AllocationOutcome Outcome, ServerKernel.FusedNextStepGrant? Next)> CommitPortableStepAsync(
        ServerPoolLane lane,
        ServerProgram program,
        AllocatedWorkGrant grant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        DispatchedGrantPayload currentPayload,
        StepExecutionOutcome stepOutcome,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken)
    {
        if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded &&
            await this.stepExecutor.StepStore.HasUnconfirmedExternalEffectsAsync(currentGrant.Tenant, currentGrant.InvocationId, currentGrant.WorkId, cancellationToken))
        {
            stepOutcome = new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
            };
        }

        if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.ReviewRequired)
        {
            var quarantined = await this.ApplyWorkflowStepOutcomeAsync(currentGrant, currentLease, currentPayload, stepOutcome, null, cancellationToken);
            await this.LeaveLanesAsync(lane, grant, currentGrant, currentLease, fromDispatcherWorker);
            return (new AllocationOutcome(quarantined.Outcome.Kind, Reason: quarantined.Outcome.Reason), null);
        }

        var run = DescribeRun(currentPayload);
        var context = currentPayload.ContinuationContext;
        var decision = currentPayload.Compensation is null
            ? this.PlanPortableStep(program, currentGrant, currentPayload, stepOutcome) : null;
        if (context?.CurrentState is not { } envelope || (decision is null && currentPayload.Compensation is null))
        {
            return (new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableStepUnplanned"), null);
        }

        string? resultText = stepOutcome.Result?.Value.GetRawText();
        var outcome = new AllocationOutcome(stepOutcome.Outcome.Kind, ResultReference: resultText, Reason: stepOutcome.Outcome.Reason);
        if (currentPayload.Compensation is not null || (decision is { IsSettled: true, Status: "Failed", TerminalEndNode: null } &&
            program.Table(run.WorkflowName, run.WorkflowVersion)?.Nodes.Values.Any(static n => n.Compensation is not null) == true &&
            !EmbeddedWorkflowKernelStore.TryParseForkArmScope(run.Scope, out _, out _, out _)))
        {
            var rollback = await this.RollBackProgramAsync(lane, program, run, currentGrant, currentLease,
                currentPayload, stepOutcome, decision, envelope, cancellationToken);
            if (rollback is not null)
            {
                if (rollback.Applied)
                {
                    this.workReleasedByWaitRegistration[currentGrant.WorkId] = 0;
                    await this.LeaveLanesAsync(lane, grant, currentGrant, currentLease, fromDispatcherWorker);
                    this.NotifyProgramRollback(currentGrant.Tenant, run, rollback);
                }

                return (rollback.Applied ? outcome : new AllocationOutcome(AllocationOutcomeKind.None), null);
            }
        }

        var planned = this.ToServerTransition(program, decision!, envelope, context.ExpectedRunRevision);
        planned.WaitPool = ReferenceEquals(lane, this.defaultLane) ? null : lane.Name;
        if (planned.Composition is { } children)
        {
            var claim = new WorkflowKernel.StepLeaseClaim(
                WorkflowKernel.WorkId.From(currentGrant.WorkId), WorkflowKernel.LeaseId.From(currentLease.LeaseId));
            var applied = await this.StartProgramChildrenAsync(currentGrant.Tenant, run, planned.ExpectedRunRevision,
                claim, children, null, cancellationToken);
            await this.LeaveLanesAsync(lane, grant, currentGrant, currentLease, fromDispatcherWorker);
            if (applied)
            {
                this.NotifyProgramChildren(children);
            }

            return (applied ? outcome : new AllocationOutcome(AllocationOutcomeKind.None), null);
        }

        if (planned.Continuation is { NextNode: { Length: > 0 }, NextDispatch: { } nextDispatch } &&
            string.IsNullOrEmpty(nextDispatch.FairnessKey) &&
            !IsStagedDeadlinePassed(nextDispatch, this.clock.GetUtcNow()))
        {
            var target = this.LaneOf(planned.Pool);
            if (ReferenceEquals(target, lane))
            {
                if (await lane.Kernel.EnqueueFusedStepHandoffAsync(currentGrant, currentLease, run, planned, cancellationToken) is { } next)
                {
                    this.NotifyProgramEmissions(planned.SideRecords);
                    return (outcome, next);
                }
            }
            else if (await this.HandOffToPoolAsync(lane, target, grant, currentGrant, currentLease, run, planned, fromDispatcherWorker, cancellationToken))
            {
                this.NotifyProgramEmissions(planned.SideRecords);
                return (outcome, null);
            }
        }

        if (planned.IsSettled &&
            (!fromDispatcherWorker || grant.DirectSingleSlotRunToken is not null || lane.Dispatcher.AvailableDirectSlots >= 0) &&
            await lane.Kernel.EnqueueFusedTerminalStepAsync(grant, currentGrant, currentLease, run, resultText ?? string.Empty, planned, fromDispatcherWorker, cancellationToken))
        {
            grant.CompletedInline = true;
            this.NotifyProgramEmissions(planned.SideRecords);
            this.NotifyProgramParent(run.Scope);
            return (outcome, null);
        }

        bool committed = await this.TryCommitContinuationCasAsync(
            currentGrant.Tenant,
            run.WorkflowName,
            run.WorkflowVersion,
            run.Scope,
            run.DeploymentId,
            run.GraphDigest,
            run.Generation,
            planned.ExpectedRunRevision,
            planned.Continuation,
            cancellationToken,
            requiredWorkId: currentGrant.WorkId,
            requiredLeaseId: currentLease.LeaseId,
            planned: planned);
        if (committed)
        {
            this.NotifyProgramEmissions(planned.SideRecords);
        }

        await this.LeaveLanesAsync(lane, grant, currentGrant, currentLease, fromDispatcherWorker);
        return (outcome, null);
    }

    /// <summary>
    /// Hands a run of a published program from the pool of its step to the pool of its next step, through
    /// <c>hand_off_cross_pool_v1</c> of the source lane: one exchange (DR-15). The commit frees the place of the source
    /// pool. With a place that the target dispatcher reserved and room in the target pool, the store grants the lease
    /// of the next step in the same commit, and the target dispatcher runs it. Without, the next step has a queue row
    /// in the target pool, and the queued claim of that pool takes it.
    /// </summary>
    /// <returns>True when the store applied the hand-off. False when the claim of the step is not current, and nothing is written.</returns>
    private async ValueTask<bool> HandOffToPoolAsync(
        ServerPoolLane lane,
        ServerPoolLane target,
        AllocatedWorkGrant grant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        WorkflowKernel.Run run,
        ServerTransition planned,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken)
    {
        bool reserved = target.Dispatcher.TryReserveDirectSlots(1, out object? token) == 1;
        bool placeUsed = false;
        try
        {
            var handoff = await lane.Kernel.EnqueueCrossPoolHandoffAsync(
                currentGrant,
                currentLease,
                run,
                planned,
                new CrossPoolTarget(target.Name, target.PendingLimits, target.AllocationLimits, reserved),
                reserved ? token : null,
                cancellationToken);
            var (applied, admitted) = handoff.Match<(bool Applied, ServerKernel.FusedNextStepGrant? Admitted)>(
                admitted: static next => (true, next),
                queued: static () => (true, null),
                carried: static _ => (true, null),
                refused: static _ => (false, null),
                notApplied: static () => (false, null));
            if (!applied)
            {
                return false;
            }

            grant.CompletedInline = true;
            lane.Dispatcher.RecordInlineDispatcherCompletion(grant.DirectSingleSlotRunToken, fromDispatcherWorker);
            if (admitted is { } next && reserved)
            {
                placeUsed = true;
                if (!target.Dispatcher.TryDispatchReservedDirectGrant(token!, next.NextGrant))
                {
                    this.StartRecoveredGrantTask(next.NextLease.LeaseId, next.NextGrant, next.NextLease.LeaseId, this.RuntimeStopToken(), target);
                }
            }
            else
            {
                target.Kernel.RecordQueuedWaiterAdded();
                this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true, target.Name);
            }

            return true;
        }
        finally
        {
            if (reserved && !placeUsed)
            {
                target.Dispatcher.ReleaseReservedDirectSlot(token!);
            }
        }
    }

    /// <summary>
    /// Makes the proposal for a wait input of a run of a published program, in process (DR-5, DR-12). A signal payload
    /// is admitted against the schema that the program pins first: at delivery a payload that does not fit is refused,
    /// and a buffered one is discarded with its row kept as the receipt.
    /// </summary>
    private async ValueTask<(ServerTransition? Transition, bool Refused)> EvaluatePortableWaitInputAsync(
        string tenant,
        WorkflowKernel.Run run,
        int revision,
        string? nodeKey,
        StateEnvelopeV1 envelope,
        string? loopsJson,
        BindingEvaluateKindV1 kind,
        object[] arguments,
        string? inputIdentity,
        CancellationToken cancellationToken)
    {
        if (nodeKey is null || await this.ResolveProgramAsync(tenant, run.DeploymentId, run.GraphDigest, cancellationToken) is not { } program)
        {
            return (null, false);
        }

        var identity = program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
        var state = UnwrapOrSerializeJsonElement(envelope.Payload);
        var loops = LoopsOf(string.IsNullOrEmpty(loopsJson) || loopsJson == "{}"
            ? null
            : JsonSerializer.Deserialize<Dictionary<string, int>>(loopsJson, WireOptions));
        var now = this.clock.GetUtcNow();
        Durable.Workflow.DurableCoordinator.EmbeddedKernelTransition? planned;
        switch (kind)
        {
            case BindingEvaluateKindV1.SignalDelivered:
            {
                var argument = (JsonElement)arguments[0];
                string payloadJson = argument.GetProperty("payload").GetRawText();
                if (program.AdmitSignal(run.WorkflowName, run.WorkflowVersion, nodeKey, payloadJson) is not { } admitted)
                {
                    return (null, true);
                }

                using var payloadDocument = JsonDocument.Parse(admitted);
                planned = program.PlanSignal(identity, revision, nodeKey, state, loops, payloadDocument.RootElement.Clone(), inputIdentity ?? nodeKey, now);
                break;
            }

            case BindingEvaluateKindV1.ApprovalDecided:
            {
                var argument = (JsonElement)arguments[0];
                var outcome = argument.GetProperty("outcome").GetString() switch
                {
                    "Approved" => DurableApprovalOutcome.Approved,
                    "Rejected" => DurableApprovalOutcome.Rejected,
                    _ => DurableApprovalOutcome.TimedOut,
                };
                planned = program.PlanApproval(identity, revision, nodeKey, state, loops, outcome, now);
                break;
            }

            case BindingEvaluateKindV1.SleepWake or BindingEvaluateKindV1.SignalTimedOut:
            {
                var due = new WorkflowKernel.DueSleepCursor(
                    tenant,
                    run,
                    Guid.TryParse(inputIdentity, out var cursor) ? cursor : Guid.CreateVersion7(),
                    revision,
                    nodeKey,
                    EffectScope: null,
                    state.GetRawText(),
                    string.IsNullOrEmpty(loopsJson) ? "{}" : loopsJson,
                    StagedJson: null,
                    RunOriginJson: null,
                    kind == BindingEvaluateKindV1.SignalTimedOut ? WorkflowKernel.QueueKindSignalTimeout : WorkflowKernel.QueueKindSleepWake);
                planned = program.PlanTimer(due, now);
                break;
            }

            default:
                return (null, false);
        }

        return planned is null ? (null, false) : (this.ToServerTransition(program, planned, envelope, revision), false);
    }

    /// <summary>
    /// Turns a plan of the shared planner into the proposal of the server: the continuation with the new state in the
    /// envelope of the run, the next dispatch or wait, the status of the run and the evidence of a failed decision.
    /// </summary>
    private ServerTransition ToServerTransition(
        ServerProgram program, Durable.Workflow.DurableCoordinator.EmbeddedKernelTransition planned, StateEnvelopeV1 envelope, int expectedRevision)
    {
        var state = planned.StateElement;
        var next = envelope with { Payload = state, Digest = ComputeFastPrefixedSha256(state) };
        var status = planned.Status switch
        {
            "Running" => ServerWorkflowRunStatus.Running,
            "Waiting" => ServerWorkflowRunStatus.Waiting,
            "Succeeded" => ServerWorkflowRunStatus.Succeeded,
            "Failed" when planned.TerminalEndNode is not null => ServerWorkflowRunStatus.Succeeded,
            "Failed" => ServerWorkflowRunStatus.Failed,
            "ReviewRequired" => ServerWorkflowRunStatus.ReviewRequired,
            _ => ServerWorkflowRunStatus.Cancelled,
        };
        StagedDispatchIntentV1? dispatch = null;
        if (planned.NextIntent is { } intent)
        {
            using var request = JsonDocument.Parse(intent.InputBytes.AsMemory());
            dispatch = new StagedDispatchIntentV1
            {
                JobName = intent.Job.Name,
                JobVersion = intent.Job.Version,
                Request = request.RootElement.Clone(),
                RequestSchemaId = intent.InputSchema,
                OperationKey = intent.OperationKey,
                DeadlineUtc = intent.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
            };
        }

        int? sleepMs = planned.WaitKind == KernelWaitKind.Sleep && planned.WaitDelay is { } delay
            ? (int)Math.Clamp(Math.Ceiling(delay.TotalMilliseconds), 0, int.MaxValue)
            : null;
        var continuation = new SpeculativeContinuationV1
        {
            ExpectedRunRevision = expectedRevision,
            NextState = next,
            NextNode = status is ServerWorkflowRunStatus.Running or ServerWorkflowRunStatus.Waiting ? planned.NextNode : null,
            LoopIterations = new Dictionary<string, int>(planned.LoopIterations, StringComparer.Ordinal),
            NextDispatch = dispatch,
            SleepDurationMs = sleepMs,
        };
        this.ProjectProgramEnd(program, planned, checked(expectedRevision + 1));
        return new ServerTransition(this, continuation, this.ValidateAndPrepareStateEnvelope(next), status, planned.Failure, planned.SideRecords)
        {
            Pool = planned.NextIntent is { } nextIntent ? this.ServedPoolOf(program, nextIntent.Job) : null,
            Composition = planned.Composition is { } children ? this.EncodeComposition(program, children, next) : null,
        };
    }

    /// <summary>
    /// Gives the pool that the program states for a job when this host serves it, or null for the default pool (DR-12).
    /// </summary>
    private string? ServedPoolOf(ServerProgram program, VersionedKey job)
    {
        foreach (var definition in program.Service.Graph.Jobs)
        {
            if (definition.Key == job)
            {
                if (definition.Pool is not { } pool || string.Equals(pool, this.defaultLane.Name, StringComparison.Ordinal))
                {
                    return null;
                }

                return this.lanesByPool.ContainsKey(pool)
                    ? pool
                    : throw new InvalidOperationException($"The server does not serve pool '{pool}' for job '{job.Name}'.");
            }
        }

        throw new InvalidOperationException($"The pinned program has no job '{job.Name}' at version {job.Version}.");
    }

    private static ImmutableDictionary<string, int> LoopsOf(IReadOnlyDictionary<string, int>? loops) =>
        loops is not { Count: > 0 } ? ImmutableDictionary<string, int>.Empty : loops.ToImmutableDictionary(StringComparer.Ordinal);

    private void ProjectProgramEnd(ServerProgram program, DurableCoordinator.EmbeddedKernelTransition transition, int revision)
    {
        if (EmbeddedWorkflowKernelStore.ProjectKernelTerminalMessage(
                this.Programs?.TerminalMessages, program.Catalog, transition, null, revision) is { } message)
        {
            transition.Carry([message.Record]);
        }
    }

    private void NotifyProgramEmissions(IReadOnlyList<WorkflowKernel.KernelSideRecord>? records)
    {
        if (records?.Any(static record => record.Kind == 4) == true)
        {
            this.Programs?.TerminalMessages?.Relay.Wake();
        }
    }

    private EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start EncodeComposition(
        ServerProgram program, EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start plan, StateEnvelopeV1 envelope)
    {
        if (plan.EntryEnds is { } ends)
        {
            foreach (var end in ends.Values)
            {
                this.ProjectProgramEnd(program, end, 2);
            }
        }

        var children = new List<WorkflowKernel.ChildRunStart>(plan.Runs.Count);
        foreach (var child in plan.Runs)
        {
            string pool = this.options.DefaultPool;
            string? staged = null;
            if (child.FirstDispatch is { } dispatch)
            {
                pool = this.ServedPoolOf(program, dispatch.Job) ?? pool;
                using var request = JsonDocument.Parse(dispatch.InputBytes.AsMemory());
                staged = SerializeStoredStagedDispatch(new StagedDispatchIntentV1
                {
                    JobName = dispatch.Job.Name,
                    JobVersion = dispatch.Job.Version,
                    Request = request.RootElement.Clone(),
                    RequestSchemaId = dispatch.InputSchema,
                    OperationKey = dispatch.OperationKey,
                    DeadlineUtc = dispatch.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                });
            }
            else if (child.FirstWait is null && (child.Call is not { } call || plan.EntryEnds?.ContainsKey(call.Value) != true))
            {
                throw new InvalidOperationException("The entry of a program child has no executable position.");
            }

            using var state = JsonDocument.Parse(child.StateJson);
            var next = envelope with
            {
                SchemaId = string.IsNullOrEmpty(child.StateSchema) ? envelope.SchemaId : child.StateSchema,
                Payload = state.RootElement.Clone(),
                Digest = ComputeFastPrefixedSha256(state.RootElement),
            };
            children.Add(child with { StateJson = SerializeStoredStateEnvelope(next), StagedJson = staged, Pool = pool });
        }

        using var parent = JsonDocument.Parse(plan.StateJson);
        var updated = envelope with { Payload = parent.RootElement.Clone(), Digest = ComputeFastPrefixedSha256(parent.RootElement) };
        return plan with { Runs = children, StateJson = SerializeStoredStateEnvelope(updated) };
    }

    private async ValueTask<bool> StartProgramChildrenAsync(
        string tenant, WorkflowKernel.Run run, int revision, WorkflowKernel.StepLeaseClaim? claim,
        EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start plan, Npgsql.NpgsqlTransaction? caller, CancellationToken token)
    {
        bool requiresTransaction = plan.EntryEnds is not null || plan.Runs.Any(static child => child.FirstWait is not null);
        await using var connection = requiresTransaction && caller is null ? await this.dataSource.OpenConnectionAsync(token) : null;
        await using var owned = connection is null ? null : await connection.BeginTransactionAsync(token);
        var tx = caller ?? owned;
        var encoded = plan with
        {
            Runs = [.. plan.Runs.Select(child => child with { DeploymentId = run.DeploymentId })],
        };
        var result = await EmbeddedWorkflowKernelStore.StartKernelChildrenAsync(this.kernel, null, string.Empty,
            this.options.DefaultPool, tenant, run, revision, claim, encoded, tx, token);
        if (!result.Applied)
        {
            return false;
        }

        if (encoded.EntryEnds is { } ends)
        {
            foreach (var child in encoded.Runs)
            {
                if (child.Call is not { } call || !ends.TryGetValue(call.Value, out var end))
                {
                    continue;
                }

                var envelope = DeserializeStoredStateEnvelope(child.StateJson)
                    ?? throw new InvalidOperationException("The program child has no state envelope.");
                var settled = await this.kernel.CommitTransitionAsync(new WorkflowKernel.TransitionCommit
                {
                    Run = child.Run,
                    Generation = WorkflowKernel.RunGeneration.From(1),
                    Revision = WorkflowKernel.RunRevision.From(1),
                    Status = end.Status,
                    StateJson = SerializeStoredStateEnvelope(envelope with
                    {
                        Payload = end.StateElement,
                        Digest = ComputeFastPrefixedSha256(end.StateElement),
                    }),
                    LoopsJson = end.LoopsJson,
                    SideRecords = end.SideRecords ?? [],
                    CallerTransaction = tx,
                }, token);
                if (settled.Code != WorkflowKernel.WaitInputCode.Applied)
                {
                    throw new InvalidOperationException("The entry end of a program child could not settle.");
                }
            }
        }

        if (owned is not null)
        {
            await owned.CommitAsync(token);
        }

        return true;
    }

    private EmbeddedWorkflowKernelStore.TransitionEncoding EncodeProgramRollback(
        ServerProgram program, StateEnvelopeV1 envelope, DurableCoordinator.EmbeddedKernelTransition step)
    {
        var transition = this.ToServerTransition(program, step, envelope, step.ExpectedRunRevision);
        if (transition.Continuation.NextDispatch is not { } dispatch)
        {
            return new(transition.StateJson, step.StagedJson, null);
        }

        using var cursor = JsonDocument.Parse(step.StagedJson);
        return new(transition.StateJson, SerializeStoredStagedDispatch(dispatch, cursor.RootElement),
            transition.Pool ?? this.options.DefaultPool);
    }

    private async Task<EmbeddedWorkflowKernelStore.KernelAppliedTransitionOutcome?> RollBackProgramAsync(
        ServerPoolLane lane, ServerProgram program, WorkflowKernel.Run run, AllocatedWorkGrant grant, AllocationLease lease,
        DispatchedGrantPayload payload, StepExecutionOutcome outcome, DurableCoordinator.EmbeddedKernelTransition? decision,
        StateEnvelopeV1 envelope, CancellationToken token)
    {
        var context = payload.ContinuationContext!;
        var identity = program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
        var now = this.clock.GetUtcNow();
        if (payload.Compensation is { } cursor)
        {
            var job = new VersionedKey(payload.JobName, payload.JobVersion);
            var intent = new DispatchIntent(identity, context.CurrentNode!, cursor.CursorId, grant.InvocationId, job,
                payload.RequestSchemaId!, outcome.Result?.Schema ?? "bifrost.json", payload.OperationKey, DateTimeOffset.MaxValue, []);
            var step = new EmbeddedKernelStepPayload(identity, new WorkflowActivationInputs(now, "{}"), null, null,
                context.ExpectedRunRevision, UnwrapOrSerializeJsonElement(envelope.Payload), LoopsOf(context.LoopIterations),
                intent, grant.InvocationId, grant.InvocationId.ToString("N"), cursor.CompensationAttempt ?? 1, cursor);
            return await EmbeddedWorkflowKernelStore.CompleteKernelCompensationStepAsync(
                null, lane.Kernel, this.dataSource, this.options.DefaultPool, grant.Tenant, run, context.ExpectedRunRevision,
                grant.WorkId, lease.LeaseId, step, cursor, outcome.Outcome, outcome.Result, program.Catalog, null, now, token,
                encode: next => this.EncodeProgramRollback(program, envelope, next));
        }

        var pending = await EmbeddedWorkflowKernelStore.ReadPendingKernelLedgerAsync(
            this.dataSource, grant.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, token);
        if (pending.Count == 0)
        {
            return null;
        }

        var execution = DurableCoordinator.CreateKernelExecutionStatic(program.Catalog, identity, null, now)
            ?? throw new InvalidOperationException("The pinned program must be available during rollback.");
        var rollback = new EmbeddedWorkflowKernelStore.KernelRollbackIdentity(
            Guid.CreateVersion7(), null, outcome.Outcome.Reason ?? "unhandled-step-failure", "Failed");
        var first = EmbeddedWorkflowKernelStore.PlanKernelRollbackStep(execution, null, this.options.DefaultPool,
            identity, context.ExpectedRunRevision, decision!.StateElement, decision.LoopIterations, pending, rollback, now);
        var claim = new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId));
        return await EmbeddedWorkflowKernelStore.CommitKernelTransitionAsync(lane.Kernel, this.options.DefaultPool, grant.Tenant,
            run, context.ExpectedRunRevision, claim, first.Transition, first.Marks, null, token, rollback: first.Row,
            retryDelay: first.RetryDelay, encode: next => this.EncodeProgramRollback(program, envelope, next));
    }

    private void NotifyProgramRollback(string tenant, WorkflowKernel.Run run, EmbeddedWorkflowKernelStore.KernelAppliedTransitionOutcome result)
    {
        if (result.FirstIntent is null)
        {
            this.PulseAttachWaiters(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
            this.NotifyProgramParent(run.Scope);
            return;
        }

        var lane = this.LaneOf(result.TargetPool);
        if (result.ScheduledWakeAtUtc is { } due)
        {
            lane.Kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(due, notifyPeers: true, lane.Name);
        }
        else
        {
            lane.Kernel.RecordQueuedWaiterAdded();
            this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true, lane.Name);
        }
    }

    private void NotifyProgramChildren(EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children)
    {
        this.NotifyProgramEmissions(children.SideRecords);
        if (children.EntryEnds is { } ends)
        {
            foreach (var end in ends.Values)
            {
                this.NotifyProgramEmissions(end.SideRecords);
            }
        }

        foreach (var pool in children.Runs.Where(static child => child.FirstDispatch is not null)
                     .Select(static child => child.Pool).Distinct(StringComparer.Ordinal))
        {
            var lane = this.LaneOf(pool);
            lane.Kernel.RecordQueuedWaiterAdded();
            this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true, lane.Name);
        }

        if (children.EntryEnds is not null || children.Consumed is not null || children.Runs.Any(static child => child.FirstWait is not null))
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true);
        }
    }

    private void NotifyProgramParent(string scope)
    {
        if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(scope))
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true);
        }
    }

    private async ValueTask<bool> ResumeProgramParentAsync(WorkflowKernel.DueSleepCursor due, CancellationToken token)
    {
        var run = due.Run;
        var snapshot = await this.kernel.ReadRunSnapshotAsync(KeyOf(due.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope), null, token);
        if (snapshot is not { Status: "Waiting", VisitKind: WorkflowKernel.WaitKindChildren or WorkflowKernel.WaitKindFork, StateJson: { } state })
        {
            return false;
        }

        if (snapshot.DeploymentId != run.DeploymentId || snapshot.Generation.Value != run.Generation ||
            snapshot.GraphDigest != run.GraphDigest || snapshot.Revision != due.Revision ||
            await this.ResolveProgramAsync(due.Tenant, run.DeploymentId, run.GraphDigest, token) is not { } program)
        {
            return true;
        }

        var envelope = DeserializeStoredStateEnvelope(state)
            ?? throw new InvalidOperationException("A waiting program must have a state envelope.");
        var view = snapshot with
        {
            StateJson = UnwrapOrSerializeJsonElement(envelope.Payload).GetRawText(),
            Arms = [.. snapshot.Arms.Select(arm => arm with { StateJson = UnwrapState(arm.StateJson) })],
            Children = [.. snapshot.Children.Select(child => child with { StateJson = UnwrapState(child.StateJson) })],
        };
        var host = new EmbeddedWorkflowKernelStore.KernelWaitHost
        {
            Kernel = this.kernel,
            DataSource = this.dataSource,
            Pool = this.options.DefaultPool,
            ServiceSchema = string.Empty,
            Activations = program.Catalog,
        };
        var identity = program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
        var parentWake = EmbeddedWorkflowKernelStore.PlanKernelParentWakeOrReview(host, identity, view);
        switch (parentWake)
        {
            case EmbeddedWorkflowKernelStore.KernelParentWake.Rollback rollback:
                var applied = await EmbeddedWorkflowKernelStore.ApplyParentRollbackAsync(host, due.Tenant, run,
                    identity, view, rollback, token, step => this.EncodeProgramRollback(program, envelope, step));
                if (applied is { Applied: true })
                {
                    this.NotifyProgramRollback(due.Tenant, run, applied);
                }

                break;
            case EmbeddedWorkflowKernelStore.KernelParentWake.Input input:
                var planned = program.FoldComposition(input.Transition, view.Revision, view.Now);
                var transition = this.ToServerTransition(program, planned, envelope, view.Revision);
                var (result, offer) = await this.ApplyDecidedInputAsync(due.Tenant, run, view.Revision, input.Wake, transition, token);
                if (offer)
                {
                    await this.OfferStoredSignalsAsync(due.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, token);
                }

                if (transition.IsSettled && result.Code == WorkflowKernel.WaitInputCode.Applied)
                {
                    this.NotifyProgramEmissions(transition.SideRecords);
                    this.NotifyProgramParent(run.Scope);
                }

                break;
            case EmbeddedWorkflowKernelStore.KernelParentWake.Review review:
                var proposal = review.Wake.Proposal! with { StateJson = state };
                var reviewed = await this.kernel.ApplyWaitInputsAsync([review.Wake.WithProposal(proposal)], this.WaitInputOptions(), token);
                if (reviewed[0].Code == WorkflowKernel.WaitInputCode.Applied)
                {
                    this.PulseAttachWaiters(due.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
                }

                break;
            case EmbeddedWorkflowKernelStore.KernelParentWake.Probe probe:
                await this.kernel.ApplyWaitInputsAsync([probe.Wake], this.WaitInputOptions(), token);
                break;
            case EmbeddedWorkflowKernelStore.KernelParentWake.Refill refill:
                var next = this.EncodeComposition(program, refill.Start, envelope);
                if (await this.StartProgramChildrenAsync(due.Tenant, run, view.Revision, null, next, null, token))
                {
                    this.NotifyProgramChildren(next);
                }

                break;
        }

        return true;

        static string? UnwrapState(string? json) => json is null ? null :
            UnwrapOrSerializeJsonElement((DeserializeStoredStateEnvelope(json)
                ?? throw new InvalidOperationException("A settled program member has no envelope.")).Payload).GetRawText();
    }
}
