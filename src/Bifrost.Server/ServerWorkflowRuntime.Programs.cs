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
    /// <exception cref="ArgumentException">The start carries a <c>precomputedStart</c>, names a deployment, requests an unknown version, or carries an invalid start state.</exception>
    /// <exception cref="DeploymentConflictException">The program is retired and accepts no new starts.</exception>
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
            () => throw new DeploymentConflictException($"The program of the workflow '{request.WorkflowName}' is retired and starts no new run."));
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
            ?? throw new ArgumentException($"The active program of the workflow '{request.WorkflowName}' has no version {request.WorkflowVersion}.", nameof(request));
        if (program.CheckStartState(request.WorkflowName, request.WorkflowVersion, validatedInitial.Payload) is { } fault)
        {
            throw new ArgumentException(fault, nameof(request));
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
    private ServerTransition? PlanPortableStep(
        ServerProgram program,
        AllocatedWorkGrant grant,
        DispatchedGrantPayload payload,
        StepExecutionOutcome outcome,
        out AllocationOutcome effectiveOutcome)
    {
        effectiveOutcome = outcome.Outcome;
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
            out effectiveOutcome);
        return planned is null ? null : this.ToServerTransition(program, planned, envelope, context.ExpectedRunRevision);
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

        if (this.PlanPortableStep(program, currentGrant, currentPayload, stepOutcome, out var effectiveOutcome) is not { } planned)
        {
            return (new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableStepUnplanned"), null);
        }

        string? resultText = effectiveOutcome.Kind == AllocationOutcomeKind.Succeeded
            ? stepOutcome.Result?.Value.GetRawText()
            : null;
        var outcome = new AllocationOutcome(effectiveOutcome.Kind, ResultReference: resultText, Reason: effectiveOutcome.Reason);
        var run = DescribeRun(currentPayload);
        planned.WaitPool = ReferenceEquals(lane, this.defaultLane) ? null : lane.Name;
        if (planned.Continuation is { NextNode: { Length: > 0 }, NextDispatch: { } nextDispatch } &&
            string.IsNullOrEmpty(nextDispatch.FairnessKey) &&
            !IsStagedDeadlinePassed(nextDispatch, this.clock.GetUtcNow()))
        {
            var target = this.LaneOf(planned.Pool);
            if (ReferenceEquals(target, lane))
            {
                if (await lane.Kernel.EnqueueFusedStepHandoffAsync(currentGrant, currentLease, run, planned, cancellationToken) is { } next)
                {
                    return (outcome, next);
                }
            }
            else if (await this.HandOffToPoolAsync(lane, target, grant, currentGrant, currentLease, run, planned, fromDispatcherWorker, cancellationToken))
            {
                return (outcome, null);
            }
        }

        if (planned.IsSettled &&
            (!fromDispatcherWorker || grant.DirectSingleSlotRunToken is not null || lane.Dispatcher.AvailableDirectSlots >= 0) &&
            await lane.Kernel.EnqueueFusedTerminalStepAsync(grant, currentGrant, currentLease, run, resultText ?? string.Empty, planned, fromDispatcherWorker, cancellationToken))
        {
            grant.CompletedInline = true;
            return (outcome, null);
        }

        _ = await this.TryCommitContinuationCasAsync(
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
            "Failed" or "TimedOut" => ServerWorkflowRunStatus.Failed,
            "ReviewRequired" => ServerWorkflowRunStatus.ReviewRequired,
            "Cancelled" => ServerWorkflowRunStatus.Cancelled,
            _ => throw new InvalidOperationException($"Unrecognized planned workflow status '{planned.Status}'."),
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

        TimeSpan? sleepDelay = planned.WaitKind == KernelWaitKind.Sleep ? planned.WaitDelay : null;
        int? sleepMs = sleepDelay is { } delay && delay >= TimeSpan.Zero && delay <= TimeSpan.FromMilliseconds(int.MaxValue)
            ? checked((int)((delay.Ticks + TimeSpan.TicksPerMillisecond - 1) / TimeSpan.TicksPerMillisecond))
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
        return new ServerTransition(
            this,
            continuation,
            this.ValidateAndPrepareStateEnvelope(next),
            status,
            planned.Failure,
            planned.SideRecords,
            planned.NextIntent is { } nextIntent ? this.ServedPoolOf(program, nextIntent.Job) : null,
            sleepDelay,
            admissionDeadline: null);
    }

    /// <summary>
    /// Gives the pool that the program states for a job when this host serves it, or null for the default pool (DR-12).
    /// A host that serves only its default pool reads nothing.
    /// </summary>
    private string? ServedPoolOf(ServerProgram program, VersionedKey job)
    {
        if (this.lanes.Length == 1)
        {
            return null;
        }

        foreach (var definition in program.Service.Graph.Jobs)
        {
            if (definition.Key == job)
            {
                return definition.Pool is { } pool && this.lanesByPool.ContainsKey(pool) && !string.Equals(pool, this.defaultLane.Name, StringComparison.Ordinal)
                    ? pool
                    : null;
            }
        }

        return null;
    }

    private static ImmutableDictionary<string, int> LoopsOf(IReadOnlyDictionary<string, int>? loops) =>
        loops is not { Count: > 0 } ? ImmutableDictionary<string, int>.Empty : loops.ToImmutableDictionary(StringComparer.Ordinal);
}
