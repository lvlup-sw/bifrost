// =============================================================================
// <copyright file="ServerWorkflowRuntime.StepExecution.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Server;

public sealed partial class ServerWorkflowRuntime
{
    /// <summary>
    /// Owns the artifacts and the HTTP session of one dispatched grant across retries and fused handoffs.
    /// The first grant remains the dispatcher's completion handle even after the kernel rotates its lease.
    /// </summary>
    private sealed class StepChain(
        ServerWorkflowRuntime owner,
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        AllocatedWorkGrant firstGrant,
        AllocationLease firstLease,
        DispatchedGrantPayload firstPayload,
        int firstAttempt,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken) : IAsyncDisposable
    {
        private readonly HttpStepExecutor.AttemptArtifacts attempt = HttpStepExecutor.AttemptArtifacts.Rent();
        private AllocatedWorkGrant currentGrant = firstGrant;
        private AllocationLease currentLease = firstLease;
        private DispatchedGrantPayload currentPayload = firstPayload;
        private int attemptNumber = firstAttempt;
        private HttpStepExecutor.StepSession? openSession;
        private bool omitSpeculativeEchoOnContinue;
        private string? cachedWorkflow;
        private int cachedWorkflowVersion;
        private string? cachedWorkflowScope;
        private string? cachedAddressScope;
        private string? cachedJobName;
        private int cachedJobVersion;
        private string? cachedDigest;
        private ActivatedJobExecutable? cachedExecutable;

        internal async ValueTask<AllocationOutcome> RunAsync()
        {
            while (true)
            {
                if (await this.PrepareStepAsync() is not { } step)
                {
                    return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableProgramUnavailable");
                }

                var outcome = await this.ExecuteStepAsync(step);
                if (await this.FinishStepAsync(step, outcome) is { } completed)
                {
                    return completed;
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            HttpStepExecutor.AttemptArtifacts.Return(this.attempt);
            await this.ReleaseSessionAsync();
        }

        private async ValueTask ReleaseSessionAsync()
        {
            if (this.openSession is not { } session)
            {
                return;
            }

            this.openSession = null;
            this.omitSpeculativeEchoOnContinue = false;
            await session.ReleaseToPoolOrDisposeAsync();
        }

        private void Advance(ServerKernel.FusedNextStepGrant next)
        {
            grant.ActiveLeaseOverride = (next.NextGrant.WorkId, next.NextLease.LeaseId);
            this.currentGrant = next.NextGrant;
            this.currentLease = next.NextLease;
            this.currentPayload = next.NextPayload;
            this.attemptNumber = 1;
        }

        private readonly record struct StepPlan(
            StepExecutionRequest Request,
            ServerProgram? Program,
            bool WorkflowStep,
            string? DeploymentId,
            StepContinuationContextV1? Continuation,
            string? Refusal,
            string? EffectScope,
            bool CheckSuccessInLane);

        private async ValueTask<StepPlan?> PrepareStepAsync()
        {
            var payload = this.currentPayload;
            bool workflowStep = payload is { Kind: "workflow-step", WorkflowName: not null, WorkflowScope: not null };
            var program = workflowStep
                ? await owner.ResolveProgramAsync(this.currentGrant.Tenant, payload.DeploymentId, payload.EffectiveGraphDigest, cancellationToken)
                : null;
            if (workflowStep && program is null && ServerProgramPlanner.IsProgramDeployment(payload.DeploymentId))
            {
                return null;
            }

            string? reconstructionRefusal = this.TryResolveProgramStepInput(program, ref payload);

            var contract = program?.JobContract(payload.JobName, payload.JobVersion);
            var (deploymentId, runServes, refusal) = await this.ResolveRouteAsync(workflowStep, program, contract);
            if (program is null && refusal is null && !string.IsNullOrWhiteSpace(deploymentId) &&
                owner.deploymentRegistry is { FetchHandler: not null } registry)
            {
                contract = registry.FetchJobContract(this.currentGrant.Tenant, deploymentId, payload.JobName, payload.JobVersion);
            }

            if (refusal is null && payload.FetchBindingDigest is { } admitted &&
                (contract is null || admitted != owner.deploymentRegistry?.FetchHandler?.Digest))
            {
                refusal = RouteRefusalReason(JobRouteRefusal.ContractMismatch);
            }

            refusal = reconstructionRefusal ?? refusal;
            Guid effectGuid = EffectIdOf(payload, this.currentGrant.InvocationId);
            var request = new StepExecutionRequest
            {
                Address = new DispatchAddress(this.currentGrant.Tenant, this.AddressScope(), Math.Max(1L, payload.EffectiveGeneration), this.currentGrant.InvocationId),
                WorkId = this.currentGrant.WorkId,
                LeaseId = this.currentLease.LeaseId,
                AttemptId = this.currentLease.LeaseId,
                EffectId = effectGuid,
                ActivationId = deploymentId ?? "server-v1",
                GraphDigest = payload.EffectiveGraphDigest,
                Executable = this.Executable(),
                OperationKey = payload.OperationKey,
                InputSchema = payload.RequestSchemaId ?? contract?.RequestSchemaId ?? "bifrost.json",
                InputUtf8 = ReadOnlyMemory<byte>.Empty,
                ResultSchema = contract?.ResultSchemaId ?? "bifrost.json",
                ExecutionDeadline = this.currentLease.ExpiresAt,
                ExecutionBudget = owner.options.StepLeaseDuration,
                ExpectedRunRevision = payload.ContinuationContext?.ExpectedRunRevision,
            };
            var continuation = program is null && runServes ? payload.ContinuationContext : null;
            bool checkSuccess = workflowStep ? this.currentGrant.KernelLease : fromDispatcherWorker;
            return new StepPlan(request, program, workflowStep, deploymentId, continuation, refusal, this.PreformattedEffectScope(effectGuid), checkSuccess);
        }

        private string? TryResolveProgramStepInput(ServerProgram? program, ref DispatchedGrantPayload payload)
        {
            if (!payload.NeedsProgramInputReconstruction)
            {
                return null;
            }

            if (program is null)
            {
                return "ProgramInputReconstructionFailed: ProgramUnavailable";
            }

            if (TryReconstructProgramStepInput(this.currentGrant.Tenant, program, payload, out var reconstructed, out string? error))
            {
                payload = reconstructed;
                this.currentPayload = payload;
                return null;
            }

            return "ProgramInputReconstructionFailed: " + (error ?? "UnknownError");
        }

        private async ValueTask<(string? Deployment, bool RunServes, string? Refusal)> ResolveRouteAsync(
            bool workflowStep, ServerProgram? program,
            (string RequestSchemaId, string RequestSchemaDigest, string ResultSchemaId, string ResultSchemaDigest)? contract)
        {
            var registry = owner.deploymentRegistry;
            var payload = this.currentPayload;
            string tenant = this.currentGrant.Tenant;
            if (program is not null)
            {
                var portable = contract is { } pinned && registry is not null
                    ? await registry.RoutePortableStepAsync(tenant, payload.JobName, payload.JobVersion, pinned, cancellationToken)
                    : JobRoute.Refused.NoDeployment;
                return portable.Match<(string?, bool, string?)>(
                    static (deployment, _) => (deployment, false, null),
                    static () => (null, false, RouteRefusalReason(JobRouteRefusal.NoDeployment)),
                    static refusal => (null, false, RouteRefusalReason(refusal)));
            }

            if (string.IsNullOrWhiteSpace(payload.DeploymentId))
            {
                var id = registry is null ? null : await registry.TryResolveJobDeploymentForNewStartAsync(
                    tenant, payload.JobName, payload.JobVersion, null, cancellationToken);
                return (id, true, null);
            }

            if (registry is null)
            {
                return (payload.DeploymentId, true, null);
            }

            var route = await registry.RouteStepAsync(tenant, payload.DeploymentId, payload.JobName, payload.JobVersion, cancellationToken);
            var (routed, runServes, reason) = route.Match<(string?, bool, string?)>(
                static (deployment, served) => (deployment, served, null),
                static () => (null, true, null),
                static refusal => (null, false, RouteRefusalReason(refusal)));
            if (!workflowStep && reason is null && !runServes)
            {
                reason = RouteRefusalReason(JobRouteRefusal.ContractMismatch);
            }

            if (!workflowStep && reason is null && routed is null && registry.FetchHandler?.Tenant == tenant)
            {
                reason = RouteRefusalReason(JobRouteRefusal.NoDeployment);
            }

            return (routed ?? payload.DeploymentId, runServes, reason);
        }

        private string? PreformattedEffectScope(Guid effectId)
        {
            var payload = this.currentPayload;
            return payload.ParsedEffectId != Guid.Empty || payload.HasParsedEffectId ||
                   (effectId != this.currentGrant.InvocationId && payload.EffectScope is { Length: 32 })
                ? payload.EffectScope
                : null;
        }

        private string AddressScope()
        {
            var payload = this.currentPayload;
            if (string.IsNullOrWhiteSpace(payload.WorkflowName) || string.IsNullOrWhiteSpace(payload.WorkflowScope))
            {
                return payload.WorkflowScope ?? owner.SharedStandaloneJobScope;
            }

            int version = payload.EffectiveWorkflowVersion;
            if (this.cachedAddressScope is null || this.cachedWorkflowVersion != version ||
                this.cachedWorkflow != payload.WorkflowName || this.cachedWorkflowScope != payload.WorkflowScope)
            {
                this.cachedWorkflow = payload.WorkflowName;
                this.cachedWorkflowVersion = version;
                this.cachedWorkflowScope = payload.WorkflowScope;
                this.cachedAddressScope = FormatWorkflowAllocatorScope(payload.WorkflowName, version, payload.WorkflowScope);
            }

            return this.cachedAddressScope;
        }

        private ActivatedJobExecutable Executable()
        {
            var payload = this.currentPayload;
            if (this.cachedExecutable is null || this.cachedJobVersion != payload.JobVersion ||
                this.cachedJobName != payload.JobName || this.cachedDigest != payload.EffectiveGraphDigest)
            {
                this.cachedJobName = payload.JobName;
                this.cachedJobVersion = payload.JobVersion;
                this.cachedDigest = payload.EffectiveGraphDigest;
                this.cachedExecutable = owner.GetOrCreateActivatedExecutable(payload.JobName, payload.JobVersion, payload.EffectiveGraphDigest);
            }

            return this.cachedExecutable;
        }

        private async ValueTask<StepExecutionOutcome> ExecuteStepAsync(StepPlan step)
        {
            this.attempt.Reset();
            if (this.openSession is { } held &&
                (!step.WorkflowStep || (step.Continuation is null && step.Program is null) || step.Refusal is not null ||
                 held.IsPastMaxAge || held.DeploymentId != step.DeploymentId))
            {
                await this.ReleaseSessionAsync();
            }

            if (step.Refusal is not null)
            {
                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: step.Refusal),
                };
            }

            if (step.Program is not null && IsAdmittedPastDeadline(step.Program, this.currentPayload, this.currentGrant, this.attemptNumber))
            {
                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"),
                };
            }

            if (this.openSession is { } session && step.Program is null)
            {
                return await this.ContinueSessionAsync(step, session);
            }

            bool reusable = owner.stepExecutor.CanUseReusableStepSession(this.currentGrant.Tenant, step.DeploymentId);
            var timeout = step.Program is not null && AuthoredTimeoutOf(step.Program, this.currentPayload) is { } authored
                ? (authored < LongestTimer ? authored : LongestTimer)
                : Timeout.InfiniteTimeSpan;
            using var limit = DeadlineScope.Start(cancellationToken, timeout, owner.clock);
            try
            {
                return await this.InvokeWorkerAsync(step, reusable, limit.Token);
            }
            catch (OperationCanceledException error) when (limit.Translate(error) is TimeoutException)
            {
                this.attempt.Reset();
                return await owner.stepExecutor.QuarantineOrFailAsync(step.Request, "ExecutionDeadlineElapsed", cancellationToken, this.attempt);
            }
        }

        private async ValueTask<StepExecutionOutcome> ContinueSessionAsync(StepPlan step, HttpStepExecutor.StepSession session)
        {
            bool omitEcho = this.omitSpeculativeEchoOnContinue && this.attemptNumber == 1 && !this.currentPayload.HydratePriorMemos;
            this.omitSpeculativeEchoOnContinue = false;
            var (outcome, keepOpen) = await session.ContinueAsync(
                step.Request,
                this.attemptNumber,
                step.Continuation!,
                this.currentPayload.Input,
                step.CheckSuccessInLane,
                this.attempt,
                cancellationToken,
                hydratePriorMemos: this.currentPayload.HydratePriorMemos,
                preFormattedEffectScope: step.EffectScope,
                omitSpeculativeEcho: omitEcho);
            if (!keepOpen)
            {
                await this.ReleaseSessionAsync();
            }

            return outcome;
        }

        private async ValueTask<StepExecutionOutcome> InvokeWorkerAsync(StepPlan step, bool reusable, CancellationToken token)
        {
            int workerAttempt = Math.Max(this.attemptNumber, this.currentPayload.Rollback?.CompensationAttempt ?? 0);
            if (reusable || (step.WorkflowStep && owner.stepExecutor.CanUseFusedStepSession(this.currentGrant.Tenant, step.DeploymentId, step.Continuation)))
            {
                var held = this.openSession;
                this.openSession = null;
                (var outcome, this.openSession) = await owner.stepExecutor.ExecuteOrOpenSessionAsync(
                    step.Request,
                    workerAttempt,
                    step.DeploymentId,
                    step.WorkflowStep ? step.Continuation : null,
                    this.currentPayload.Input,
                    step.CheckSuccessInLane,
                    this.attempt,
                    token,
                    hydratePriorMemos: this.currentPayload.HydratePriorMemos,
                    preFormattedEffectScope: step.EffectScope,
                    reusableSession: reusable,
                    heldSession: held,
                    holdForRun: step.Program is not null && reusable);
                return outcome;
            }

            await this.ReleaseSessionAsync();
            return await owner.stepExecutor.ExecuteCoreInternalAsync(
                step.Request,
                workerAttempt,
                step.DeploymentId,
                step.Continuation,
                this.currentPayload.Input,
                step.CheckSuccessInLane,
                this.attempt,
                token,
                hydratePriorMemos: this.currentPayload.HydratePriorMemos,
                preFormattedEffectScope: step.EffectScope);
        }

        /// <summary>A null result asks the same owner to execute a rotated lease or a fused handoff.</summary>
        private async ValueTask<AllocationOutcome?> FinishStepAsync(StepPlan step, StepExecutionOutcome outcome)
        {
            if (owner.HostStopped)
            {
                return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "HostStopped");
            }

            if (outcome.Outcome.Kind == AllocationOutcomeKind.Superseded)
            {
                await owner.LeaveLanesAsync(lane, grant, this.currentGrant, this.currentLease, fromDispatcherWorker);
                return outcome.Outcome;
            }

            (outcome, bool ended) = await this.EndLostAttemptAsync(step.WorkflowStep, outcome);
            var retry = this.attempt.Retryable && step.Program is not null ? AuthoredRetryOf(step.Program, this.currentPayload) : null;
            if (this.attempt.Retryable && ended && outcome.Outcome.Kind == AllocationOutcomeKind.Failed && this.attemptNumber < (retry?.MaxAttempts ?? 4))
            {
                await this.ReleaseSessionAsync();
                TimeSpan? backoff = retry is { Delay.Ticks: > 0 } ? retry.Delay : retry is null ? TimeSpan.FromMilliseconds(25) : null;
                if (backoff is { } delay && await this.TryParkForRetryDelayAsync(step.WorkflowStep, delay))
                {
                    await owner.LeaveLanesAsync(lane, grant, this.currentGrant, this.currentLease, fromDispatcherWorker);
                    return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "RetryDelayed");
                }

                if (await this.TryRotateLeaseAsync(step.WorkflowStep))
                {
                    return null;
                }
            }

            if (outcome.YieldRecheckAt is { } recheckAt)
            {
                return await this.YieldStepAsync(outcome, recheckAt);
            }

            if (step.Program is { } program)
            {
                return await this.CommitPortableAsync(program, outcome);
            }

            return step.WorkflowStep ? await this.CommitWorkflowAsync(outcome) : await this.CommitJobAsync(outcome);
        }

        private ValueTask<bool> TryParkForRetryDelayAsync(bool workflowStep, TimeSpan delay)
        {
            owner.StoreAttemptCount(this.currentGrant.Tenant, this.currentGrant.InvocationId, this.attemptNumber);
            return workflowStep && this.currentPayload.ContinuationContext is not null
                ? owner.TryParkRetryAsync(lane, this.currentGrant, this.currentLease, this.currentPayload, this.attemptNumber, delay, cancellationToken)
                : ServerWorkflowStore.TryParkIntentRetryAsync(owner.dataSource, this.currentGrant.Tenant, this.currentGrant.WorkId, this.currentLease.LeaseId, delay, cancellationToken);
        }

        private async ValueTask<(StepExecutionOutcome Outcome, bool Ended)> EndLostAttemptAsync(bool workflowStep, StepExecutionOutcome outcome)
        {
            if (!workflowStep || !this.attempt.ResultLost || outcome.Outcome.Kind != AllocationOutcomeKind.Failed)
            {
                return (outcome, true);
            }

            var (endedLease, effectOpen) = await owner.EndLostAttemptAsync(
                lane, this.currentGrant, this.currentLease, DescribeRun(this.currentPayload), cancellationToken);
            if (endedLease is null)
            {
                return (effectOpen ? UnconfirmedEffect() : outcome, false);
            }

            grant.ActiveLeaseOverride = (this.currentGrant.WorkId, endedLease.LeaseId);
            this.currentLease = endedLease;
            return (outcome, true);
        }

        private static StepExecutionOutcome UnconfirmedEffect() =>
            new() { Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit") };

        [Bifrost.Conventions.HotExecutionPath]
        private async ValueTask<bool> TryRotateLeaseAsync(bool workflowStep)
        {
            AllocationLease? rotated = this.currentGrant.KernelLease
                ? await lane.Kernel.TryRotateKernelLeaseForRetryAsync(this.currentGrant, this.currentLease, DescribeRun(this.currentPayload), cancellationToken)
                : null;
            rotated ??= await owner.TryRotateStepLeaseForRetryAsync(
                this.currentGrant.Tenant, this.currentGrant.WorkId, this.currentLease.LeaseId, this.currentLease.Payload,
                workflowStep ? this.currentPayload : null, cancellationToken);
            if (rotated is null)
            {
                return false;
            }

            grant.ActiveLeaseOverride = (this.currentGrant.WorkId, rotated.LeaseId);
            this.currentLease = rotated;
            this.currentPayload = this.currentPayload with { HydratePriorMemos = true };
            this.attemptNumber++;
            return true;
        }

        private async ValueTask<AllocationOutcome> YieldStepAsync(StepExecutionOutcome outcome, DateTimeOffset recheckAt)
        {
            await this.ReleaseSessionAsync();
            owner.StoreAttemptCount(this.currentGrant.Tenant, this.currentGrant.InvocationId, this.attemptNumber);
            if (!this.currentGrant.KernelLease ||
                !await lane.Kernel.TryYieldKernelLeaseAsync(this.currentGrant, this.currentLease, DescribeRun(this.currentPayload), recheckAt, cancellationToken))
            {
                await ServerWorkflowStore.YieldIntentLeaseAsync(
                    owner.dataSource, this.currentGrant.Tenant, this.currentGrant.WorkId, this.currentLease.LeaseId, recheckAt, cancellationToken);
            }

            return new AllocationOutcome(AllocationOutcomeKind.None, Reason: outcome.YieldReason);
        }

        private async ValueTask<AllocationOutcome?> CommitPortableAsync(ServerProgram program, StepExecutionOutcome outcome)
        {
            var (result, next) = await owner.CommitPortableStepAsync(
                lane, program, grant, this.currentGrant, this.currentLease, this.currentPayload, outcome, fromDispatcherWorker, cancellationToken);
            if (next is null)
            {
                await this.ReleaseSessionAsync();
                return result;
            }

            this.Advance(next);
            return null;
        }

        private async ValueTask<AllocationOutcome?> CommitWorkflowAsync(StepExecutionOutcome outcome)
        {
            var speculative = this.attempt.Continuation;
            ValidatedStateEnvelope validated = default;
            bool canFuse = outcome.Outcome.Kind == AllocationOutcomeKind.Succeeded && speculative is not null &&
                owner.TryPrepareStateEnvelope(speculative.NextState, out validated, out _);
            if (canFuse && speculative is { NextNode: { Length: > 0 }, NextDispatch: { } dispatch } &&
                string.IsNullOrEmpty(dispatch.FairnessKey) && !IsStagedDeadlinePassed(dispatch, DateTimeOffset.UtcNow))
            {
                var next = await lane.Kernel.EnqueueFusedStepHandoffAsync(
                    this.currentGrant, this.currentLease, DescribeRun(this.currentPayload),
                    ServerTransition.FromContinuation(owner, speculative, validated), cancellationToken);
                if (next is not null)
                {
                    this.Advance(next);
                    this.omitSpeculativeEchoOnContinue = this.openSession is not null;
                    return null;
                }
            }

            await this.ReleaseSessionAsync();
            string? result = outcome.Result?.Value.GetRawText();
            if (canFuse && speculative is { NextDispatch: null } && string.IsNullOrEmpty(speculative.NextNode) &&
                IsTerminal(DetermineStatusFromContinuation(speculative)) &&
                (!fromDispatcherWorker || grant.DirectSingleSlotRunToken is not null || lane.Dispatcher.AvailableDirectSlots >= 0) &&
                await lane.Kernel.EnqueueFusedTerminalStepAsync(
                    grant, this.currentGrant, this.currentLease, DescribeRun(this.currentPayload), result ?? string.Empty,
                    ServerTransition.FromContinuation(owner, speculative, validated), fromDispatcherWorker, cancellationToken))
            {
                grant.CompletedInline = true;
                return new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: result);
            }

            if (outcome.Outcome.Kind == AllocationOutcomeKind.Succeeded &&
                await owner.stepExecutor.StepStore.HasUnconfirmedExternalEffectsAsync(
                    this.currentGrant.Tenant, this.currentGrant.InvocationId, this.currentGrant.WorkId, cancellationToken))
            {
                outcome = UnconfirmedEffect();
                speculative = null;
                result = null;
            }

            outcome = await owner.ApplyWorkflowStepOutcomeAsync(
                this.currentGrant, this.currentLease, this.currentPayload, outcome, speculative, cancellationToken);
            return await this.LeaveAsync(outcome, outcome.Outcome.Kind == AllocationOutcomeKind.ReviewRequired ? null : result);
        }

        private async ValueTask<AllocationOutcome> CommitJobAsync(StepExecutionOutcome outcome)
        {
            string? result = outcome.Outcome.Kind == AllocationOutcomeKind.Succeeded ? FormatStandaloneSucceededResult(outcome.Result) : null;
            if (!fromDispatcherWorker && grant.DirectSingleSlotRunToken is { } token &&
                outcome.Outcome.Kind == AllocationOutcomeKind.Succeeded && owner.directClaimSession is { } direct &&
                await direct.TryCompleteSingleSucceededAsync(
                    this.currentGrant.Tenant, this.currentGrant.WorkId, this.currentLease.LeaseId, string.IsNullOrEmpty(result) ? "{}" : result, cancellationToken))
            {
                lane.Dispatcher.RecordDirectSingleCompletion(token);
                grant.CompletedInline = true;
            }

            return await this.LeaveAsync(outcome, result);
        }

        private async ValueTask<AllocationOutcome> LeaveAsync(StepExecutionOutcome outcome, string? result)
        {
            await owner.LeaveSettledStepAsync(lane, grant, this.currentGrant, this.currentLease, outcome.Outcome, fromDispatcherWorker);
            return new AllocationOutcome(outcome.Outcome.Kind, ResultReference: result, Reason: outcome.Outcome.Reason);
        }
    }
}
