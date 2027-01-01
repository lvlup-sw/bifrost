// =============================================================================
// <copyright file="ServerWorkflowRuntime.Programs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Server;

/// <summary>
/// The runs of published format 4 programs on the server (DR-12, task 5.1). The server plans each transition of such a
/// run in process with the planner that the embedded host uses, so a portable run makes no <c>bindings:evaluate</c>
/// call. The plan becomes the same <see cref="ServerTransition"/> that a worker continuation becomes, and everything
/// after that is one path: the lanes, the wait functions and the recovery of the server.
/// </summary>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>The number of times that a refused commit of a step goes again while its claim is current.</summary>
    private const int StepCommitLimit = 4;

    /// <summary>Gets the planner of published programs, or null when the host serves none.</summary>
    internal ServerProgramPlanner? Programs { get; init; }

    /// <summary>Gets the number of <c>bindings:evaluate</c> batches that this host sent to workers.</summary>
    internal long RemoteBindingBatchCount => this.remoteBindings.SentBatchCount;

    /// <summary>Gets or sets the log of the faults of this host.</summary>
    internal ILogger Logger { get; set; } = NullLogger.Instance;

    /// <summary>
    /// Gets or sets a probe that runs when the result of an attempt is lost, after the host read that no effect permit is
    /// open and before it ends the attempt. A test opens a permit there.
    /// </summary>
    internal Func<CancellationToken, ValueTask>? AfterAttemptLostProbe { get; set; }

    /// <summary>
    /// Gets or sets a probe that runs before the commit of a step of a published program, after the host read that no effect
    /// permit is open. A test opens a permit there.
    /// </summary>
    internal Func<CancellationToken, ValueTask>? BeforeStepCommitProbe { get; set; }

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
        var (published, activationId, retired) = resolution.Match<(ResolvedProgram.Published?, string?, bool)>(
            static (program, activation) => (program.Match<ResolvedProgram.Published?>(static _ => null, static found => found), activation, false),
            static () => (null, null, false),
            static () => (null, null, true));
        if (retired)
        {
            throw new DeploymentConflictException($"The program of the workflow '{request.WorkflowName}' is retired and starts no new run.");
        }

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

        if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(request.Scope))
        {
            throw new ArgumentException("The scope is reserved for a child run or a fork arm. The end of such a run settles the wait of its parent.", nameof(request));
        }

        var program = programs.Program(published);
        var table = program.Table(request.WorkflowName, request.WorkflowVersion)
            ?? throw new ArgumentException($"The active program of the workflow '{request.WorkflowName}' has no version {request.WorkflowVersion}.", nameof(request));
        if (program.CheckStartState(request.WorkflowName, request.WorkflowVersion, validatedInitial.Payload) is { } fault)
        {
            throw new ArgumentException(fault, nameof(request));
        }

        var run = program.Run(request.Scope, 1, request.WorkflowName, request.WorkflowVersion);
        string deploymentId = ServerProgramPlanner.DeploymentOf(activationId);
        var planned = this.ToServerTransition(
            program, deploymentId, program.PlanStart(run, validatedInitial.Payload, this.clock.GetUtcNow()), request.InitialState, expectedRevision: 0, composesFromRevision: 1);
        var binding = new RegisteredWorkflowBinding(deploymentId, program.Digest, table);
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
        if (planned is null)
        {
            return null;
        }

        if (LedgerEntryOf(program, run, context.CurrentNode, grant, EffectIdOf(payload, grant.InvocationId), effectiveOutcome) is { } entry)
        {
            planned.Carry([entry]);
        }

        return this.ToServerTransition(program, payload.DeploymentId!, planned, envelope, context.ExpectedRunRevision);
    }

    /// <summary>
    /// Gets the retry policy that the program states for the current step, or null when it states none. The authored
    /// attempts of a compensation job are steps of its rollback, so its lane makes one attempt.
    /// </summary>
    private static RetryPolicy? AuthoredRetryOf(ServerProgram program, DispatchedGrantPayload payload) =>
        payload.ContinuationContext?.CurrentNode is { } node &&
        program.Table(payload.WorkflowName!, payload.EffectiveWorkflowVersion) is { } table &&
        table.Nodes.TryGetValue(node, out var definition)
            ? payload.Rollback is null
                ? definition.Retry
                : definition.Compensation?.Dispatch?.Retry is null ? null : CountedByRollback
            : null;

    /// <summary>
    /// Gets the longest time that the program gives one attempt of the current step, or null when it states none. A
    /// compensation job has no timeout in a program.
    /// </summary>
    private static TimeSpan? AuthoredTimeoutOf(ServerProgram program, DispatchedGrantPayload payload) =>
        payload is { Rollback: null, ContinuationContext.CurrentNode: { } node } &&
        program.Table(payload.WorkflowName!, payload.EffectiveWorkflowVersion) is { } table &&
        table.Nodes.TryGetValue(node, out var definition)
            ? definition.Timeout
            : null;

    /// <summary>Tells if the program states a deadline for the compensation job of the current step.</summary>
    private static bool StatesCompensationDeadline(ServerProgram program, DispatchedGrantPayload payload) =>
        payload.ContinuationContext?.CurrentNode is { } node &&
        program.Table(payload.WorkflowName!, payload.EffectiveWorkflowVersion) is { } table &&
        table.Nodes.TryGetValue(node, out var definition) &&
        definition.Compensation?.Dispatch?.Deadline is not null;

    /// <summary>
    /// Tells if the first attempt of a step of a published program was admitted at or after the deadline of its dispatch. The
    /// deadline limits the wait for a place and not the work, so a later attempt does not look at it. A compensation whose
    /// program states no deadline stores an instant that the host chose, and that instant does not stop it.
    /// </summary>
    private static bool IsAdmittedPastDeadline(ServerProgram program, DispatchedGrantPayload payload, AllocatedWorkGrant grant, int attemptNumber) =>
        attemptNumber == 1 &&
        grant.RecoveredAttempt is null &&
        (payload.Rollback is null || StatesCompensationDeadline(program, payload)) &&
        DateTimeOffset.TryParse(payload.AdmissionDeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var deadline) &&
        deadline <= grant.AdmittedAt;

    /// <summary>
    /// Gives the place and the lease of a failed step back until its authored delay ends, so that a long delay holds
    /// neither (U-10, U-14). The store adds the delay to its own clock sample. The retry waits in the queue of its pool,
    /// which each host of the pool reads (U-12), for a kernel lease and for the carrier lease of a step with an effect
    /// permit. A pool that admits work only through the allocator has no such queue: there the intent gives back its lease
    /// and keeps its place, and the recovery sweep takes it back after the delay.
    /// </summary>
    /// <returns>False when the grant holds no live lease, and then nothing changed.</returns>
    private async ValueTask<bool> TryParkRetryAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        DispatchedGrantPayload payload,
        int attempts,
        TimeSpan delay,
        CancellationToken cancellationToken)
    {
        var run = DescribeRun(payload);
        int revision = payload.ContinuationContext!.ExpectedRunRevision;
        if (grant.KernelLease &&
            await lane.Kernel.TryParkRetryBackoffAsync(grant, lease, run, revision, lane.Name, delay, cancellationToken))
        {
            this.workReleasedByWaitRegistration[grant.WorkId] = 0;
            return true;
        }

        if (!lane.Kernel.QueueDeniedStarts || this.AdmitThroughAllocatorOnly)
        {
            return await ServerWorkflowStore.TryParkIntentRetryAsync(
                this.dataSource, grant.Tenant, grant.WorkId, lease.LeaseId, delay, cancellationToken);
        }

        if (await ServerWorkflowStore.TryParkCarrierRetryAsync(
                this.dataSource, grant.Tenant, run, revision, lane.Name, grant.InvocationId, grant.WorkId, lease.LeaseId, attempts, delay,
                cancellationToken) is not { } due)
        {
            return false;
        }

        lane.Kernel.RecordTimedWaitParked();
        this.ArmLocalWakeTimer(due, notifyPeers: true, lane.Name);
        this.workReleasedByWaitRegistration[grant.WorkId] = 0;
        return true;
    }

    /// <summary>
    /// Commits the outcome of a step of a run of a published program from its resident state with one lane call
    /// (DR-12). A dispatch in the same pool hands the lease to the next step, a dispatch in another served pool hands
    /// the run to that pool, an end or a failed decision finishes the step with its status and evidence, and a wait
    /// registers with its visit in the pool of the step. A success with an open effect permit, and a review outcome of
    /// the worker, keep the quarantine of the legacy path. The continuation of the worker is not read. A failure with open
    /// ledger entries begins the rollback of the run, and the outcome of a compensation job goes on with it.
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
            await this.LeaveSettledStepAsync(lane, grant, currentGrant, currentLease, quarantined.Outcome, fromDispatcherWorker);
            return (new AllocationOutcome(quarantined.Outcome.Kind, Reason: quarantined.Outcome.Reason), null);
        }

        if (currentPayload.Rollback is { } rollback)
        {
            var undone = await this.CompleteCompensationAsync(lane, program, currentGrant, currentLease, currentPayload, rollback, stepOutcome, cancellationToken);
            await this.LeaveSettledStepAsync(lane, grant, currentGrant, currentLease, undone, fromDispatcherWorker);
            return (undone, null);
        }

        if (this.BeforeStepCommitProbe is { } probe)
        {
            await probe(cancellationToken);
        }

        if (this.PlanPortableStep(program, currentGrant, currentPayload, stepOutcome, out var effectiveOutcome) is not { } planned)
        {
            return (new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableStepUnplanned"), null);
        }

        string? resultText = effectiveOutcome.Kind == AllocationOutcomeKind.Succeeded
            ? stepOutcome.Result?.Value.GetRawText()
            : null;
        var outcome = new AllocationOutcome(effectiveOutcome.Kind, ResultReference: resultText, Reason: effectiveOutcome.Reason);
        if (await this.TryBeginRollbackAsync(lane, program, currentGrant, currentLease, currentPayload, planned, outcome, effectiveOutcome.Reason, cancellationToken) is { } begun)
        {
            await this.LeaveSettledStepAsync(lane, grant, currentGrant, currentLease, begun, fromDispatcherWorker);
            return (begun, null);
        }

        var run = DescribeRun(currentPayload);
        planned = await this.TryFoldPortableBufferedSignalAsync(
            lane, program, currentGrant.Tenant, run, currentPayload, planned, cancellationToken);
        return await this.CommitPortableTransitionAsync(
            lane, grant, currentGrant, currentLease, run, planned, outcome, fromDispatcherWorker, cancellationToken);
    }

    private async ValueTask<ServerTransition> TryFoldPortableBufferedSignalAsync(
        ServerPoolLane lane,
        ServerProgram program,
        string tenant,
        WorkflowKernel.Run run,
        DispatchedGrantPayload currentPayload,
        ServerTransition planned,
        CancellationToken cancellationToken)
    {
        if (planned.RunStatus != ServerWorkflowRunStatus.Waiting
            || planned.Continuation.NextNode is not { } waitNode
            || program.Table(run.WorkflowName, run.WorkflowVersion) is not { } table
            || !table.Nodes.TryGetValue(waitNode, out var nodeDef)
            || nodeDef.Kind != NodeKind.Signal
            || nodeDef.Signal is not { } signalDef
            || string.IsNullOrEmpty(signalDef.SignalName))
        {
            return planned;
        }

        var key = WorkflowKernel.RunKey.From(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
        WorkflowKernel.BufferedSignal? buffered = await lane.Kernel.TryReadNextBufferedSignalAsync(
            key,
            run.Generation,
            signalDef.SignalName,
            signalDef.PayloadSchema,
            cancellationToken);
        if (buffered is null)
        {
            return planned;
        }

        JsonElement rawPayload = DetachedJson.ParseElement(buffered.PayloadJson);
        if (!program.TryAdmitSignal(run.WorkflowName, run.WorkflowVersion, waitNode, rawPayload, out var admitted))
        {
            return planned;
        }

        var identity = program.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
        var waitState = UnwrapOrSerializeJsonElement(planned.Continuation.NextState.Payload);
        var waitLoops = LoopsOf(planned.Continuation.LoopIterations);
        var folded = program.PlanSignal(
            identity,
            planned.ExpectedRunRevision,
            waitNode,
            waitState,
            waitLoops,
            admitted,
            buffered.Delivery.Value,
            this.clock.GetUtcNow());
        if (folded is null
            || folded.Failure is not null
            || (!folded.HasDispatch && !folded.IsSettled)
            || EmbeddedWorkflowKernelStore.EntersComposition(folded))
        {
            return planned;
        }

        if (planned.SideRecords is { Count: > 0 } priorRecords)
        {
            folded.Carry(priorRecords);
        }

        string waitStateJson = SerializeStoredStateEnvelope(planned.Continuation.NextState);
        string waitLoopsJson = planned.Continuation.LoopIterations.Count == 0
            ? "{}"
            : JsonSerializer.Serialize(planned.Continuation.LoopIterations, WireOptions);
        folded.Carry([WorkflowKernel.KernelSideRecord.ConsumedBufferedSignal(
            signalDef.SignalName,
            buffered.Delivery.Value,
            waitNode,
            waitStateJson,
            waitLoopsJson)]);
        return this.ToServerTransition(
            program,
            currentPayload.DeploymentId!,
            folded,
            planned.Continuation.NextState,
            planned.ExpectedRunRevision);
    }

    /// <summary>
    /// Commits a planned transition of a run of a published program under the lease that the run holds: the outcome of a
    /// step, or the first position of a child or an arm that rested at a position with no dispatch.
    /// </summary>
    /// <remarks>
    /// A lane refuses a claim that is not current and a step with an open effect permit, and
    /// <see cref="ResolveRefusedCommitAsync"/> decides what follows. The continuation lane carries no side records, so an end
    /// that has them always takes the terminal lane, also while the dispatcher stops: the settlement of a child or an arm,
    /// or the evidence of a failed decision, would be lost. For the same reason a dispatch that has them, which is the ledger entry of the step, goes to the hand-off also when its deadline passed.
    /// </remarks>
    /// <returns>The outcome of the grant, and the next step when the lease went to it in the same pool.</returns>
    private async ValueTask<(AllocationOutcome Outcome, ServerKernel.FusedNextStepGrant? Next)> CommitPortableTransitionAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        WorkflowKernel.Run run,
        ServerTransition planned,
        AllocationOutcome outcome,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken)
    {
        planned.WaitPool = ReferenceEquals(lane, this.defaultLane) ? null : lane.Name;
        for (int round = 1; ; round++)
        {
            if (planned.Continuation is { NextNode: { Length: > 0 }, NextDispatch: { } nextDispatch } &&
                string.IsNullOrEmpty(nextDispatch.FairnessKey) &&
                (planned.SideRecords is { Count: > 0 } || !IsStagedDeadlinePassed(nextDispatch, this.clock.GetUtcNow())))
            {
                var target = this.LaneOf(planned.Pool);
                bool sameLane = ReferenceEquals(target, lane);
                if (sameLane && await lane.Kernel.EnqueueFusedStepHandoffAsync(currentGrant, currentLease, run, planned, cancellationToken) is { } next)
                {
                    return (outcome, next);
                }

                if (!sameLane && await this.HandOffToPoolAsync(lane, target, grant, currentGrant, currentLease, run, planned, fromDispatcherWorker, cancellationToken))
                {
                    return (outcome, null);
                }
            }

            if (planned.IsSettled &&
                currentGrant.KernelLease &&
                planned.Failure is null &&
                HasOnlyArmSettlement(planned.SideRecords) &&
                EmbeddedWorkflowKernelStore.TryParseForkArmScope(run.Scope, out _, out Guid barrierId, out int armIndex))
            {
                var (armApplied, armFoldedResult) = await this.TryFoldPortableForkArmAsync(
                    lane, grant, currentGrant, currentLease, run, planned, outcome, barrierId, armIndex, fromDispatcherWorker, cancellationToken);
                if (armApplied)
                {
                    return armFoldedResult;
                }
            }

            if (planned.IsSettled &&
                (planned.SideRecords is { Count: > 0 } || !fromDispatcherWorker || grant.DirectSingleSlotRunToken is not null || lane.Dispatcher.AvailableDirectSlots >= 0) &&
                await lane.Kernel.EnqueueFusedTerminalStepAsync(grant, currentGrant, currentLease, run, outcome.ResultReference ?? string.Empty, planned, fromDispatcherWorker, cancellationToken))
            {
                grant.CompletedInline = true;
                return (outcome, null);
            }

            bool committed = planned is not { IsSettled: true, SideRecords.Count: > 0 } &&
                await this.TryCommitContinuationCasAsync(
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
            var decided = committed
                ? outcome
                : await this.ResolveRefusedCommitAsync(currentGrant, currentLease, run, planned.ExpectedRunRevision, outcome, cancellationToken);
            if (decided is null && round == StepCommitLimit)
            {
                decided = new AllocationOutcome(AllocationOutcomeKind.None, Reason: "StepCommitRefused");
            }

            if (decided is not { } settled)
            {
                continue;
            }

            await this.LeaveSettledStepAsync(lane, grant, currentGrant, currentLease, settled, fromDispatcherWorker);
            return (settled, null);
        }
    }

    private static bool HasOnlyArmSettlement(IReadOnlyList<WorkflowKernel.KernelSideRecord>? records) =>
        records is null || records.Count == 0 || (records.Count == 1 && records[0].IsSettlement);

    private async ValueTask<(bool Applied, (AllocationOutcome Outcome, ServerKernel.FusedNextStepGrant? Next) Result)> TryFoldPortableForkArmAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        WorkflowKernel.Run run,
        ServerTransition planned,
        AllocationOutcome outcome,
        Guid barrierId,
        int armIndex,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken)
    {
        Guid parentWorkId = Guid.CreateVersion7();
        Guid parentLeaseId = Guid.CreateVersion7();
        var folded = await lane.Kernel.FinishParallelArmAndFoldJoinAsync(
            new WorkflowKernel.FinishParallelArmRequest(
                lane.Name,
                WorkflowKernel.RunKey.From(currentGrant.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope),
                run.Generation,
                planned.ExpectedRunRevision,
                currentGrant.WorkId,
                currentLease.LeaseId,
                planned.Status,
                planned.StateJson,
                planned.LoopsJson,
                barrierId,
                armIndex,
                parentWorkId,
                parentLeaseId),
            cancellationToken);
        if (!folded.ArmApplied)
        {
            return (false, default);
        }

        if (!folded.JoinFolded)
        {
            grant.CompletedInline = true;
            lane.Dispatcher.RecordInlineDispatcherCompletion(grant.DirectSingleSlotRunToken, fromDispatcherWorker);
            this.HintParentOf(run.Scope);
            return (true, (outcome, null));
        }

        var continued = await this.ContinueFoldedServerParentJoinAsync(
            lane, grant, currentGrant, run, outcome, barrierId, parentWorkId, parentLeaseId, folded, fromDispatcherWorker, cancellationToken);
        return (true, continued);
    }

    private async ValueTask<(AllocationOutcome Outcome, ServerKernel.FusedNextStepGrant? Next)> ContinueFoldedServerParentJoinAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        AllocatedWorkGrant armGrant,
        WorkflowKernel.Run armRun,
        AllocationOutcome outcome,
        Guid barrierId,
        Guid parentWorkId,
        Guid parentLeaseId,
        WorkflowKernel.FoldedParallelArmResult folded,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken)
    {
        string tenant = folded.ParentTenant ?? armGrant.Tenant;
        string wfName = folded.ParentWorkflowName ?? armRun.WorkflowName;
        int wfVer = folded.ParentWorkflowVersion ?? armRun.WorkflowVersion;
        string parentScope = folded.ParentScope!;
        long parentGen = folded.ParentGeneration ?? armRun.Generation;
        int parentRev = folded.ParentRevision ?? 1;

        var program = await this.ResolveProgramAsync(tenant, armRun.DeploymentId, armRun.GraphDigest, cancellationToken);
        var parentEnvelope = folded.ParentStateJson is { } parentStateJson ? DeserializeStoredStateEnvelope(parentStateJson) : null;
        if (program is not null && parentEnvelope is not null && folded.ParentNode is not null)
        {
            var parentRun = new WorkflowKernel.Run(wfName, wfVer, parentScope, armRun.DeploymentId, armRun.GraphDigest, parentGen);
            var parentIdentity = program.Run(parentScope, parentGen, wfName, wfVer);
            var syntheticSnapshot = BuildFoldedJoinSnapshot(parentRun, parentRev, folded.ParentNode, folded.ParentStateJson!, folded.ParentLoopsJson, barrierId, folded.ArmOutcomes, this.clock.GetUtcNow());
            var (_, postJoin, _, _) = this.PlanParentWake(program, parentRun, parentIdentity, syntheticSnapshot, parentEnvelope);
            if (postJoin is not null && postJoin.Children is null)
            {
                var closedBarrierTransition = postJoin.WithSideRecord(
                    WorkflowKernel.KernelSideRecord.FoldedJoinBarrier(WorkflowKernel.VisitId.From(barrierId)));
                var now = this.clock.GetUtcNow();
                var parentLease = new AllocationLease(
                    parentWorkId,
                    parentLeaseId,
                    folded.ParentLeaseExpiresAt ?? now.AddMinutes(5),
                    string.Empty);
                var parentGrant = new AllocatedWorkGrant(tenant, barrierId, parentWorkId, now, parentLease)
                {
                    KernelLease = true,
                    DirectSingleSlotRunToken = grant.DirectSingleSlotRunToken,
                };
                grant.ActiveLeaseOverride = (parentWorkId, parentLeaseId);
                return await this.CommitPortableTransitionAsync(
                    lane, grant, parentGrant, parentLease, parentRun, closedBarrierTransition, outcome, fromDispatcherWorker, cancellationToken);
            }
        }

        await EmbeddedWorkflowKernelStore.ReleaseUnfoldedParentJoinLeaseAsync(
            this.dataSource, lane.Name, tenant, wfName, wfVer, parentScope, barrierId, parentWorkId, parentLeaseId, cancellationToken);
        grant.CompletedInline = true;
        lane.Dispatcher.RecordInlineDispatcherCompletion(grant.DirectSingleSlotRunToken, fromDispatcherWorker);
        this.HintParentOf(armRun.Scope);
        return (outcome, null);
    }

    private static WorkflowKernel.RunSnapshot BuildFoldedJoinSnapshot(
        WorkflowKernel.Run parentRun,
        int parentRevision,
        string forkNode,
        string parentStateJson,
        string? parentLoopsJson,
        Guid barrierId,
        IReadOnlyList<WorkflowKernel.FoldedParallelArmOutcome>? armOutcomes,
        DateTimeOffset now)
    {
        int count = armOutcomes?.Count ?? 0;
        var arms = new List<WorkflowKernel.SettledArm>(count);
        var visitId = WorkflowKernel.VisitId.From(barrierId);
        for (int i = 0; i < count; i++)
        {
            var arm = armOutcomes![i];
            arms.Add(new WorkflowKernel.SettledArm(visitId, arm.ArmIndex, Guid.Empty, arm.Outcome, arm.StateJson));
        }

        return new WorkflowKernel.RunSnapshot(
            WorkflowKernel.RunGeneration.From(parentRun.Generation),
            parentRevision,
            "Waiting",
            forkNode,
            OriginJson: null,
            parentRun.DeploymentId,
            parentRun.GraphDigest,
            Format: 4,
            parentStateJson,
            parentLoopsJson ?? "{}",
            StagedJson: null,
            WorkflowKernel.WaitKindFork,
            barrierId,
            VisitStatus: "Ready",
            VisitDeadline: null,
            VisitWakeToken: null,
            VisitName: forkNode,
            NextSignal: null,
            SavedDecision: null,
            now,
            now)
        {
            Arms = arms,
        };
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
        using var reservation = target.Dispatcher.ReserveDirectSlots(1);
        bool reserved = !reservation.IsEmpty;
        var handoff = await lane.Kernel.EnqueueCrossPoolHandoffAsync(
            currentGrant,
            currentLease,
            run,
            planned,
            new CrossPoolTarget(target.Name, target.PendingLimits, target.AllocationLimits, reserved),
            reservation.Token,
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
        if (admitted is { } next && !reservation.IsEmpty)
        {
            if (!target.Dispatcher.TryDispatchReservedDirectGrant(reservation, next.NextGrant))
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
                if (!program.TryAdmitSignal(run.WorkflowName, run.WorkflowVersion, nodeKey, argument.GetProperty("payload"), out var admitted))
                {
                    return (null, true);
                }

                planned = program.PlanSignal(identity, revision, nodeKey, state, loops, admitted, inputIdentity ?? nodeKey, now);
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

        if (planned is null)
        {
            return (null, false);
        }

        var transition = this.ToServerTransition(program, run.DeploymentId, planned, envelope, revision, composesFromRevision: revision + 1);
        await this.PlanRollbackAfterInputAsync(program, identity, transition, revision, nodeKey, inputIdentity, cancellationToken);
        return (transition, false);
    }

    /// <summary>
    /// Turns a plan of the shared planner into the proposal of the server: the continuation with the new state in the
    /// envelope of the run, the next dispatch or wait, the status of the run and the evidence of a failed decision. A plan
    /// that enters a fork or a subworkflow gets its arms or children here, so each path that commits a plan starts them.
    /// </summary>
    /// <param name="program">The program of the run.</param>
    /// <param name="deploymentId">The deployment id of the run, which its children and arms take.</param>
    /// <param name="planned">The plan.</param>
    /// <param name="envelope">The state envelope of the run.</param>
    /// <param name="expectedRevision">The revision that the plan was made from. Zero is a start.</param>
    /// <param name="composesFromRevision">The revision from which a composition starts its children, when another write moves the run first, or null.</param>
    private ServerTransition ToServerTransition(
        ServerProgram program,
        string deploymentId,
        Durable.Workflow.DurableCoordinator.EmbeddedKernelTransition planned,
        StateEnvelopeV1 envelope,
        int expectedRevision,
        int? composesFromRevision = null)
    {
        (planned, var children) = this.PlanComposition(program, deploymentId, planned, envelope, expectedRevision, composesFromRevision);
        if (children is not null)
        {
            return this.ToWaitForChildren(children, expectedRevision);
        }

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
            NextDispatch = planned.NextIntent is { } staged ? ToStagedDispatch(staged) : null,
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
            admissionDeadline: null,
            children: null,
            endsFailed: planned.Status == "Failed",
            isPortableProgram: true,
            sleepUntil: planned.WaitKind == KernelWaitKind.Sleep ? planned.WaitUntil : null);
    }

    /// <summary>Turns a planned dispatch into the staged dispatch that the server stores and sends.</summary>
    private static StagedDispatchIntentV1 ToStagedDispatch(DispatchIntent intent)
    {
        return new StagedDispatchIntentV1
        {
            JobName = intent.Job.Name,
            JobVersion = intent.Job.Version,
            Request = DetachedJson.ParseElement(intent.InputBytes.AsSpan()),
            RequestSchemaId = intent.InputSchema,
            OperationKey = intent.OperationKey,
            DeadlineUtc = intent.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
        };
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

    /// <summary>
    /// Finds the pools of a program whose <c>perTenantConcurrency</c> this server does not apply: the pools where one
    /// tenant can run more steps than the program states.
    /// </summary>
    /// <remarks>
    /// The server cannot apply the value. One claim of a pool gives places to steps of all tenants with one tenant limit,
    /// but each tenant publishes its own programs, and runs of an older program continue after an activation. The smallest
    /// value would limit the other tenants, and the largest value would not hold the smaller ones. The server also cannot
    /// refuse the program: the field is required, and a catalog that does not set it gets the value 1.
    /// </remarks>
    /// <param name="program">The compiled program.</param>
    /// <returns>Each such pool, its stated value, and the served pool with its tenant limit.</returns>
    internal IEnumerable<(string Pool, int Stated, string ServedPool, int TenantLimit)> UnappliedTenantLimits(CompiledService program)
    {
        foreach (var definition in program.Graph.Pools)
        {
            var lane = this.LaneOf(definition.Key);
            int limit = Math.Min(lane.AllocationLimits.Pool, lane.AllocationLimits.PerTenant);
            if (definition.PerTenantConcurrency < limit)
            {
                yield return (definition.Key, definition.PerTenantConcurrency, lane.Name, limit);
            }
        }
    }

    private static ImmutableDictionary<string, int> LoopsOf(IReadOnlyDictionary<string, int>? loops) =>
        loops is not { Count: > 0 } ? ImmutableDictionary<string, int>.Empty : loops.ToImmutableDictionary(StringComparer.Ordinal);
}
