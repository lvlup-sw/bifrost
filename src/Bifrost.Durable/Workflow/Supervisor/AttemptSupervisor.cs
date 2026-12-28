using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Conventions;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Owns provider calls, launch reconciliation, heartbeat and fenced outcome publication.</summary>
public sealed class AttemptSupervisor
{
    private readonly Hosting.DurableWorkerDrain? drain;
    private readonly SupervisorStore store;
    private readonly WorkflowTransactions transactions;

    internal SupervisorStore Operations => this.store;
    private readonly IWorkerHandlerReentryPlan? reentry;
    private readonly DurableOutcomeWriter outcomes;
    private const int MaxExternalReferenceBytes = 512;
    private readonly IIsolatedWorkerLauncher launcher;
    private readonly IsolatedWorkerLaunchers? launchers;
    private readonly IWorkerArtifactVerifier artifacts;
    private readonly IDurableResultReader readers;
    private readonly IWorkerEffectReconciler effects;
    private readonly RecoveryRuntimeSession? recovery;
    private readonly RecoveryWorkerArtifactRegistrar? recoveryArtifacts;
    private readonly WorkflowActivationCatalog? activations;
    private readonly DurableInferenceCompletion? inference;
    private readonly IsolatedInferenceArtifactReader? inferenceArtifact;
    private readonly TimeSpan launcherTimeout;
    private readonly TimeSpan verificationTimeout;

    /// <summary>Composes a trusted supervisor with verified launch and result adapters.</summary>
    public AttemptSupervisor(WorkflowTransactions transactions, PostgresAllocator allocator, VisitAndResultStore documents,
        DurableOutcomeWriter outcomes, IIsolatedWorkerLauncher launcher, IWorkerArtifactVerifier artifacts, IDurableResultReader readers,
        IWorkerEffectReconciler effects, SupervisorLimits limits, IWorkerEffectPlan? effectPlan = null, RecoveryRuntimeSession? recovery = null)
        : this(null, transactions, allocator, documents, outcomes, launcher, artifacts, readers, effects, limits, effectPlan, recovery)
    {
    }

    /// <summary>Composes the supervisor with optional activation-pinned isolated inference completion.</summary>
    public AttemptSupervisor(WorkflowActivationCatalog? activations, WorkflowTransactions transactions, PostgresAllocator allocator,
        VisitAndResultStore documents, DurableOutcomeWriter outcomes, IIsolatedWorkerLauncher launcher, IWorkerArtifactVerifier artifacts,
        IDurableResultReader readers, IWorkerEffectReconciler effects, SupervisorLimits limits, IWorkerEffectPlan? effectPlan = null,
        RecoveryRuntimeSession? recovery = null, DurableInferenceCompletion? inference = null, IIsolatedInferenceArtifactStore? inferenceStore = null,
        RecoveryWorkerArtifactRegistrar? recoveryArtifacts = null, IsolatedWorkerLaunchers? launchers = null)
    {
        ArgumentNullException.ThrowIfNull(transactions);
        ArgumentNullException.ThrowIfNull(allocator);
        ArgumentNullException.ThrowIfNull(limits);
        limits.Validated();
        this.drain = transactions.Drain;
        this.transactions = transactions;
        this.launcherTimeout = limits.EffectiveLauncherCallTimeout;
        this.verificationTimeout = limits.EffectiveVerificationTimeout;
        if (limits.TenantProviderPermits is { } tenantPermits)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(tenantPermits, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(tenantPermits, limits.ProviderPermits);
        }

        ArgumentNullException.ThrowIfNull(documents);
        this.outcomes = outcomes ?? throw new ArgumentNullException(nameof(outcomes));
        this.launcher = launcher ?? throw new ArgumentNullException(nameof(launcher));
        this.launchers = launchers;
        this.artifacts = artifacts ?? throw new ArgumentNullException(nameof(artifacts));
        this.readers = readers ?? throw new ArgumentNullException(nameof(readers));
        this.effects = effects ?? throw new ArgumentNullException(nameof(effects));
        this.recovery = recovery;
        this.recoveryArtifacts = recovery is null ? null : recoveryArtifacts;
        this.activations = activations;
        this.inference = inference;
        this.inferenceArtifact = inferenceStore is null ? null : new(inferenceStore);
        this.reentry = effectPlan as IWorkerHandlerReentryPlan;
        this.store = new SupervisorStore(transactions, allocator, documents, limits, effectPlan, recovery, this.recoveryArtifacts);
        IIsolatedWorkerLauncher[] runners = [launcher, .. launchers?.All ?? []];
        if (recovery is not null && runners.Any(runner => !runner.EnforcesRecoveryEpoch))
        {
            throw new RecoveryGateException("The isolated runner must enforce the independent recovery epoch before accepting a launch or stop.");
        }

        if (recovery is { Gate: not ManagedRecoveryRuntimeGate } && recoveryArtifacts is null)
        {
            throw new RecoveryGateException("The recovery-protected supervisor requires an independent worker artifact registrar.");
        }

        if (runners.Any(runner => !runner.EnforcesLaunchAuthority))
        {
            throw new InvalidOperationException("The runner must enforce the current launch authority and pinned worker identity.");
        }

        ValidateVerificationTimeout(this.artifacts, limits.HeartbeatLease);
        foreach (var runner in runners)
        {
            ValidateCallTimeout(runner, limits.HeartbeatLease);
            if (runner is IWorkerArtifactVerifier runnerVerifier)
            {
                ValidateVerificationTimeout(runnerVerifier, limits.HeartbeatLease);
            }
        }
    }

    internal Task VerifyRecoveryConfigurationAsync(RecoveryRuntimeSession? expected, CancellationToken cancellationToken)
    {
        if (this.recovery != expected)
        {
            throw new RecoveryGateException("The active supervisor is not bound to the host's issued recovery epoch.");
        }

        return this.recoveryArtifacts is null ? Task.CompletedTask : this.recoveryArtifacts.VerifyAsync(cancellationToken);
    }

    /// <summary>Reads trusted dispatcher occupancy, including external waits awaiting confirmed termination.</summary>
    public Task<SupervisorProviderOccupancy> ReadProviderOccupancyAsync(string tenant, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        return this.store.ReadOccupancyAsync(tenant, cancellationToken);
    }

    /// <summary>Claims one admitted visit through the existing allocator, or returns null while another supervisor owns it.</summary>
    public Task<SupervisedClaim?> ClaimAsync(DispatchAddress address, Guid workId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);
        return DurableTracing.TraceClaimAsync(address, workId, () => this.store.ClaimAsync(address, workId, cancellationToken));
    }

    internal Task<SupervisedClaim?> ClaimCompatibleAsync(SupervisionCandidate candidate,
        IReadOnlyCollection<HostActivationCheck> roles, CancellationToken cancellationToken) =>
        DurableTracing.TraceClaimAsync(candidate.Address, candidate.WorkId,
            () => this.store.ClaimAsync(candidate.Address, candidate.WorkId, cancellationToken, roles));

    /// <summary>Verifies the runner's exact work, launch and lease against the durable reservation.</summary>
    public Task<bool> VerifyLaunchAuthorityAsync(SupervisedClaim claim, Guid launchId, CancellationToken cancellationToken = default)
    {
        ValidateClaim(claim);
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        if (this.drain is { IsAccepting: false }) return Task.FromResult(false);
        return this.store.HasAuthorityAsync(claim, launchId, starting: true, cancellationToken);
    }

    /// <summary>Verifies the current trusted lease before the runner accepts a stop request.</summary>
    public Task<bool> VerifyStopAuthorityAsync(SupervisedClaim claim, Guid launchId, CancellationToken cancellationToken = default)
    {
        ValidateClaim(claim);
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        return this.store.HasAuthorityAsync(claim, launchId, starting: false, cancellationToken);
    }

    /// <summary>Checks whether the launch's generation or work has been permanently retired.</summary>
    public Task<bool> VerifyRetirementAuthorityAsync(Guid launchId, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        return this.store.IsRetiredAsync(launchId, cancellationToken);
    }

    // Unknown or quarantined scopes retain the durable reservation. Under recovery, a quarantined scope keeps its launch
    // running: only a permitted recheck may stop it.
    /// <summary>Reconciles open launches after their work has permanently lost eligibility.</summary>
    /// <remarks>Expired leases remain available for takeover. Ambiguous stop results retain their capacity and spend.</remarks>
    public async Task<int> SweepRetiredAsync(int limit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        int settled = 0;
        foreach (var launch in await this.store.ReadRetiredAsync(cancellationToken))
        {
            if (await this.TrySweepRetiredLaunchAsync(launch, cancellationToken) && ++settled == limit)
            {
                break;
            }
        }

        return settled;
    }

    private async ValueTask<bool> TrySweepRetiredLaunchAsync(WorkflowSupervisorLaunch launch, CancellationToken cancellationToken)
    {
        try
        {
            if (this.recovery is not null && !await this.store.IsRetiredAsync(launch, cancellationToken))
            {
                return false;
            }

            var stop = this.StopFor(launch, null);
            var stopped = await this.CallLauncherAsync(launch, LauncherCall.Stop, DurableTracing.Stop,
                (guarded, ct) => guarded.StopAsync(Handed(launch), stop, ct),
                static observed => observed.State == IsolatedWorkerState.Stopped, cancellationToken, retired: true);
            return stopped is { State: IsolatedWorkerState.Stopped, ActualSpend: { } spend } &&
                await this.store.SettleRetiredAsync(launch, spend, cancellationToken);
        }
        catch (Exception error) when (error is WorkerLaunchUncertainException or RecoveryGateException)
        {
            return false;
        }
    }

    /// <summary>Renews the supplied dispatcher claim and advances its single existing launch.</summary>
    public Task<SupervisorResult> AdvanceAsync(SupervisedClaim claim, CancellationToken cancellationToken = default)
    {
        ValidateClaim(claim);
        return DurableTracing.TraceSupervisionAsync(DurableTracing.Advance, claim, null, () => this.AdvanceCoreAsync(claim, cancellationToken));
    }

    private async Task<SupervisorResult> AdvanceCoreAsync(SupervisedClaim claim, CancellationToken cancellationToken)
    {
        var begun = await this.store.BeginAsync(claim, cancellationToken);
        var (disposition, launch, beforeLaunchOutcome) = begun;
        if (beforeLaunchOutcome is not null)
        {
            if (begun.KernelRun)
            {
                return await this.SettleKernelAsync(claim, beforeLaunchOutcome, null, null, cancellationToken);
            }

            var result = await this.outcomes.CompleteAsync(claim.Address, claim.WorkId, claim.LeaseId,
                beforeLaunchOutcome, cancellationToken: cancellationToken);
            return new(result.Status is OutcomeStatus.Applied or OutcomeStatus.Duplicate
                ? SupervisorDisposition.Committed : SupervisorDisposition.LeaseLost);
        }

        if (disposition != SupervisorDisposition.Waiting || launch is null)
        {
            return new(disposition, launch?.Id);
        }

        if (launch.Phase == SupervisorLaunchPhase.Closed)
        {
            return await this.FinishAsync(claim, launch, cancellationToken);
        }

        try
        {
            return await this.AdvanceLaunchAsync(claim, launch, begun.Now, begun.Fresh, cancellationToken);
        }
        catch (WorkerLaunchUncertainException)
        {
            return new(SupervisorDisposition.Waiting, launch.Id);
        }
    }

    // The runner verifies the claim and independent epoch at acceptance and keeps the caller-supplied ID.
    // An external waiter may settle without a worker. Reacquiring CPU needs a separately reserved slot.
    // Require a provider tombstone before a new attempt can reuse the stable effect identity.
    // A deferral needs a time to start again. It is accepted as the answer to starting a reserved launch, or from a lookup of a
    // reserved launch that has no provider identity, which is how a launcher that starts in the background reports a refusal.
    // An unknown start keeps the claim: the next advance looks the launch up, and only an unknown lookup backs off.
    // The begin transaction already renewed the lease and read the clock, so its time stands in for a separate clock read.
    // A launch it reserved was checked for authority in that same transaction, and every runner checks it again on start.
    private async Task<SupervisorResult> AdvanceLaunchAsync(SupervisedClaim claim, WorkflowSupervisorLaunch launch,
        DateTimeOffset? begunAt, bool fresh, CancellationToken cancellationToken)
    {
        var now = begunAt ?? await this.store.ClockAsync(claim, cancellationToken);
        if (now is null)
        {
            return new(SupervisorDisposition.LeaseLost, launch.Id);
        }

        if (now >= launch.ExternalDeadline)
        {
            return await this.EndExternalWaitAsync(claim, launch, cancellationToken);
        }

        if (launch.Request.RecoveryEpoch != this.recovery?.Epoch || now >= launch.Request.ExecutionDeadline)
        {
            return await this.StopLaunchAsync(claim, launch, cancellationToken);
        }

        var seen = await this.CallLauncherAsync(launch, LauncherCall.Lookup, DurableTracing.Recheck,
            (guarded, ct) => guarded.LookupAsync(Handed(launch, fresh), ct), null, cancellationToken);
        if (this.recovery is { } current && seen.State is not (IsolatedWorkerState.Missing or IsolatedWorkerState.Unknown) &&
            seen.RecoveryEpoch != current.Epoch)
        {
            return new(SupervisorDisposition.Waiting, launch.Id);
        }

        bool started = false;
        if (seen.State == IsolatedWorkerState.Missing && launch.Phase == SupervisorLaunchPhase.Reserved)
        {
            started = true;
            if (!fresh && !await this.VerifyLaunchAuthorityAsync(claim, launch.Id, cancellationToken))
            {
                return new(SupervisorDisposition.Waiting, launch.Id);
            }

            if (this.drain is { IsAccepting: false }) return new(SupervisorDisposition.Waiting, launch.Id);
            seen = await this.CallLauncherAsync(launch, LauncherCall.Start, DurableTracing.Launch,
                (guarded, ct) => guarded.StartAsync(Handed(launch, fresh), claim, ct),
                observed => observed.State is not (IsolatedWorkerState.Missing or IsolatedWorkerState.Unknown or IsolatedWorkerState.Deferred),
                cancellationToken);
        }

        if (seen.State == IsolatedWorkerState.Deferred)
        {
            if (seen.RecheckAt is { } retryAt && (started || NothingStarted(launch, seen)))
            {
                return await this.DeferLaunchAsync(claim, launch, retryAt, seen.WaitReason, cancellationToken);
            }

            seen = new(IsolatedWorkerState.Unknown);
        }

        if (await this.KeepExternalReferenceAsync(claim, launch, seen, cancellationToken) is not { } kept)
        {
            return new(SupervisorDisposition.LeaseLost, launch.Id);
        }

        launch = kept;
        if (launch.UnknownCount > 0 && seen.State is not (IsolatedWorkerState.Unknown or IsolatedWorkerState.Succeeded))
        {
            await this.store.ClearUnknownAsync(claim, launch.Id, cancellationToken);
            launch = launch with { UnknownCount = 0 };
        }

        switch (seen.State)
        {
            case IsolatedWorkerState.Running when launch.Phase == SupervisorLaunchPhase.ExternalWait:
                return await this.StopLaunchAsync(claim, launch, cancellationToken);
            case IsolatedWorkerState.ExternalWait:
                if (!await this.store.WaitAsync(claim, launch.Id, seen, cancellationToken))
                {
                    return await this.StopLaunchAsync(claim, launch, cancellationToken);
                }

                if (seen.RecheckAt.HasValue)
                {
                    DurableExecutionTelemetry.RecordExternalRecheck();
                }

                return new(seen.RecheckAt.HasValue ? SupervisorDisposition.ScheduledRecheck : SupervisorDisposition.Waiting, launch.Id);
            case IsolatedWorkerState.Succeeded:
                return await this.CompleteAsync(claim, launch, seen, cancellationToken);
            case IsolatedWorkerState.Failed:
                if ((seen.IsFinalFailure && launch.FinalFailureReason is null) ||
                    (seen.Failure is not null && launch.Failure is null))
                {
                    if (await this.store.MarkFailureAsync(claim, launch.Id, seen, cancellationToken) is not { } marked)
                    {
                        return new(SupervisorDisposition.LeaseLost, launch.Id);
                    }

                    launch = marked;
                }

                return await this.StopLaunchAsync(claim, launch, cancellationToken);
            case IsolatedWorkerState.Stopped:
                return await this.RecordStoppedAsync(claim, launch, seen, cancellationToken);
            case IsolatedWorkerState.Unknown when started:
                return new(SupervisorDisposition.Waiting, launch.Id);
            case IsolatedWorkerState.Unknown:
                var knownFallback = launch.ExternalReference is not null
                    ? this.LauncherFor(launch).KnownJobUnknownRecheckInterval
                    : null;
                return await this.store.RecheckUnknownAsync(claim, launch.Id, seen.RecheckAt, cancellationToken, knownFallback)
                    ? new(SupervisorDisposition.ScheduledRecheck, launch.Id)
                    : new(SupervisorDisposition.Waiting, launch.Id);
        }

        return new(SupervisorDisposition.Waiting, launch.Id);
    }

    private async Task<SupervisorResult> CompleteAsync(SupervisedClaim claim, WorkflowSupervisorLaunch launch,
        IsolatedWorkerObservation seen, CancellationToken cancellationToken)
    {
        if (seen.ActualSpend is not { } spend)
        {
            return new(SupervisorDisposition.Waiting, launch.Id);
        }

        var request = launch.Request;
        var artifact = seen.Artifact;
        bool preconditionsValid = seen.RecoveryEpoch == request.RecoveryEpoch && request.RecoveryEpoch == this.recovery?.Epoch &&
            seen.ActivationId == request.ActivationId && seen.ExecutableDigest == request.Executable.ArtifactDigest &&
            artifact is not null && IsValidArtifact(artifact) && this.IsValidResult(request, seen.Result);
        bool verified = false;
        if (preconditionsValid)
        {
            var artifactVerified = await this.VerifyArtifactBoundedAsync(launch, artifact!, seen.Result, cancellationToken);
            if (artifactVerified is null)
            {
                return await this.store.RecheckUnknownAsync(claim, launch.Id, null, cancellationToken)
                    ? new(SupervisorDisposition.ScheduledRecheck, launch.Id)
                    : new(SupervisorDisposition.Waiting, launch.Id);
            }

            verified = artifactVerified.Value;
        }

        if (launch.UnknownCount > 0)
        {
            await this.store.ClearUnknownAsync(claim, launch.Id, cancellationToken);
            launch = launch with { UnknownCount = 0 };
        }

        WorkerInferenceCandidate? candidate = null;
        if (verified && this.RequiresInference(launch))
        {
            candidate = this.inference is not null && this.inferenceArtifact is not null
                ? await this.inferenceArtifact.ReadAsync(request, artifact!, seen.Result, cancellationToken)
                : null;
            verified = candidate is not null;
        }

        await using var callback = verified && this.recovery is { } session
            ? await session.EnterCallbackAsync(seen.RecoveryEpoch!, SupervisorStore.Scope(claim.Address), launch.Id, cancellationToken)
            : null;
        string? reason = verified ? null : "Isolated worker result evidence failed verification.";
        RecoveryArtifactRegistration? registration = null;
        if (callback is not null && this.recoveryArtifacts is not null)
        {
            var receipt = await this.recoveryArtifacts.RegisterAsync(request, artifact!, cancellationToken);
            registration = receipt.Registration;
            if (registration is null)
            {
                verified = false;
                reason = "Isolated worker result has no verified independent artifact registration.";
            }
        }

        var (reentered, reentryVerified, reentryReason) = await this.EvaluateReentryAsync(
            verified, claim, launch, seen, spend, artifact, registration, reason, cancellationToken);
        if (reentered)
        {
            if (callback is not null)
            {
                await callback.RecordCommittedAsync(CancellationToken.None);
            }

            return new(SupervisorDisposition.ScheduledRecheck, launch.Id);
        }

        verified = reentryVerified;
        reason = reentryReason;

        var closed = await this.store.CloseAsync(claim, launch.Id, spend,
            verified ? AllocationOutcomeKind.Succeeded : AllocationOutcomeKind.ReviewRequired, reason,
            verified ? artifact : null, verified ? seen.Result.GetRawText() : null, null, cancellationToken, candidate, registration);
        var result = await this.FinishAsync(claim, closed, cancellationToken, registration);
        if (callback is not null)
        {
            if (closed is not null)
            {
                await callback.RecordCommittedAsync(CancellationToken.None);
            }
            else
            {
                await callback.RecordNoMutationAsync(CancellationToken.None);
            }
        }

        return result;
    }

    private async Task<(bool Reentered, bool Verified, string? Reason)> EvaluateReentryAsync(
        bool verified,
        SupervisedClaim claim,
        WorkflowSupervisorLaunch launch,
        IsolatedWorkerObservation seen,
        long spend,
        WorkerResultArtifact? artifact,
        RecoveryArtifactRegistration? registration,
        string? reason,
        CancellationToken cancellationToken)
    {
        var request = launch.Request;
        if (!verified || request.HandlerReentryPolicy is null)
        {
            return (false, verified, reason);
        }

        if (this.reentry is null || !this.reentry.Supports(request))
        {
            return (false, false, "The declared handler continuation policy is unavailable.");
        }

        if (this.reentry.ReadYield(request, seen.Result) is not { } yield)
        {
            return (false, verified, reason);
        }

        if (yield.Reason is { Length: > 0 and <= 256 } &&
            request.DurableProgress?.ExternalDeadline is not null &&
            artifact is not null &&
            await this.store.WaitAsync(
                claim,
                launch.Id,
                seen with { RecheckAt = yield.RecheckAt, WaitReason = yield.Reason },
                cancellationToken,
                new(spend, artifact, registration)))
        {
            return (true, true, null);
        }

        return (false, false, "The completed handler could not commit its requested external recheck.");
    }

    // A launch in an external wait, or one the provider has already identified, may hold provider work, so its deferral is not
    // proof that nothing ran.
    private static bool NothingStarted(WorkflowSupervisorLaunch launch, IsolatedWorkerObservation seen) =>
        launch.Phase == SupervisorLaunchPhase.Reserved && launch.ExternalReference is null && seen.ExternalReference is null;

    private async Task<SupervisorResult> DeferLaunchAsync(SupervisedClaim claim, WorkflowSupervisorLaunch launch, DateTimeOffset retryAt,
        string? reason, CancellationToken cancellationToken)
    {
        var closed = await this.store.DeferAsync(claim, launch.Id, retryAt, reason, cancellationToken);
        return closed switch
        {
            null => new(SupervisorDisposition.LeaseLost, launch.Id),
            { Outcome: not null } => await this.FinishAsync(claim, closed, cancellationToken),
            _ => new(SupervisorDisposition.ScheduledRecheck, launch.Id),
        };
    }

    /// <summary>
    /// Stops a launch at its external deadline. A confirmed stop on a route pinned to fail ends the work Failed; any other
    /// confirmed stop goes through the effect reconciler. An uncertain stop records review while retirement holds the provider
    /// reservation, because the worker may still be running.
    /// </summary>
    private async Task<SupervisorResult> EndExternalWaitAsync(
        SupervisedClaim claim, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken)
    {
        try
        {
            var result = await this.StopLaunchAsync(claim, launch, cancellationToken,
                deadlineFailure: launch.DeadlineOutcome == ExternalDeadlineOutcome.Fail);
            if (result.Disposition != SupervisorDisposition.Waiting)
            {
                return result;
            }
        }
        catch (WorkerLaunchUncertainException)
        {
        }

        var review = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "External wait deadline elapsed without confirmed settlement.");
        if (launch.KernelRun)
        {
            return await this.SettleKernelAsync(claim, review, null, launch.Id, cancellationToken);
        }

        var recorded = await this.outcomes.CompleteAsync(claim.Address, claim.WorkId, claim.LeaseId, review,
            cancellationToken: cancellationToken);
        return new(recorded.Status is OutcomeStatus.Applied or OutcomeStatus.Duplicate
            ? SupervisorDisposition.Committed : SupervisorDisposition.LeaseLost, launch.Id);
    }

    private Task<SupervisorResult> StopLaunchAsync(
        SupervisedClaim claim, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken, bool deadlineFailure = false) =>
        DurableTracing.TraceSupervisionAsync(DurableTracing.Stop, claim, launch,
            () => this.StopCoreAsync(claim, launch, deadlineFailure, cancellationToken));

    // The enclosing supervision span already traces this stop, so the launcher call adds no runner span.
    private async Task<SupervisorResult> StopCoreAsync(
        SupervisedClaim claim, WorkflowSupervisorLaunch launch, bool deadlineFailure, CancellationToken cancellationToken)
    {
        if (!await this.VerifyStopAuthorityAsync(claim, launch.Id, cancellationToken))
        {
            return new(SupervisorDisposition.LeaseLost, launch.Id);
        }

        var stop = this.StopFor(launch, claim);
        var seen = await this.CallLauncherAsync(launch, LauncherCall.Stop, null, (guarded, ct) => guarded.StopAsync(Handed(launch), stop, ct),
            observed => observed.State == IsolatedWorkerState.Stopped, cancellationToken);
        return seen.State == IsolatedWorkerState.Stopped
            ? await this.RecordStoppedAsync(claim, launch, seen, cancellationToken, deadlineFailure)
            : new(SupervisorDisposition.Waiting, launch.Id);
    }

    private async Task<SupervisorResult> RecordStoppedAsync(
        SupervisedClaim claim, WorkflowSupervisorLaunch launch, IsolatedWorkerObservation seen, CancellationToken cancellationToken,
        bool deadlineFailure = false)
    {
        if (seen.ActualSpend is not { } spend)
        {
            return new(SupervisorDisposition.Waiting, launch.Id);
        }

        var closed = deadlineFailure
            ? await this.store.CloseAsync(claim, launch.Id, spend, AllocationOutcomeKind.Failed, ExternalDeadlineElapsed,
                null, null, null, cancellationToken)
            : await this.store.CloseAsync(claim, launch.Id, spend,
                AllocationOutcomeKind.ReviewRequired, "Isolated worker effect requires reconciliation.",
                null, null, this.EffectsFor(launch), cancellationToken);
        return await this.FinishAsync(claim, closed, cancellationToken);
    }

    private Task<SupervisorResult> FinishAsync(SupervisedClaim claim, WorkflowSupervisorLaunch? launch,
        CancellationToken cancellationToken, RecoveryArtifactRegistration? recentlyVerified = null) =>
        DurableTracing.TraceSupervisionAsync(DurableTracing.Finish, claim, launch,
            () => this.FinishCoreAsync(claim, launch, cancellationToken, recentlyVerified));

    private async Task<SupervisorResult> FinishCoreAsync(SupervisedClaim claim, WorkflowSupervisorLaunch? launch,
        CancellationToken cancellationToken, RecoveryArtifactRegistration? recentlyVerified)
    {
        if (launch is null)
        {
            return new(SupervisorDisposition.LeaseLost);
        }

        if (launch.RetryAt is not null)
        {
            return new(SupervisorDisposition.Waiting, launch.Id);
        }

        var outcome = new AllocationOutcome(launch.Outcome!.Value, Reason: launch.Reason);
        if (outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            if (launch.Request.RecoveryEpoch != this.recovery?.Epoch)
            {
                outcome = new(AllocationOutcomeKind.ReviewRequired, Reason: "The isolated result was accepted under a different recovery epoch.");
            }
            else if (this.recoveryArtifacts is not null && (launch.Artifact is not { } saved || launch.ArtifactRegistration is not { } receipt ||
                !RecoveryWorkerArtifactRegistrar.Matches(launch.Request.Address, saved, receipt.Reference) ||
                !await this.recoveryArtifacts.IsRegistrationCurrentAsync(receipt, receipt == recentlyVerified, cancellationToken)))
            {
                outcome = new(AllocationOutcomeKind.ReviewRequired, Reason: "The saved isolated result could not be verified against its independent artifact registration.");
            }
        }

        var result = outcome.Kind == AllocationOutcomeKind.Succeeded && launch.ResultJson is { } json
            ? new DurableTypedResult(
                launch.Request.ResultSchema,
                JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.JsonElement))
            : null;
        if (launch.KernelRun)
        {
            return await this.FinishKernelAsync(claim, launch, outcome, result, cancellationToken);
        }

        var fence = this.recovery is null ? null : launch.Request.RecoveryEpoch;
        OutcomeResult recorded;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded && this.RequiresInference(launch))
        {
            recorded = this.inference is not null && launch.InferenceCandidate is { } candidate && launch.Artifact is { } artifact
                ? await this.inference.CommitIsolatedAsync(claim, launch.Request, candidate, artifact, launch.CompensableEffect, cancellationToken, fence)
                : await this.outcomes.CompleteAsync(claim.Address, claim.WorkId, claim.LeaseId,
                    new(AllocationOutcomeKind.ReviewRequired, Reason: "The isolated launch has no verified inference evidence."),
                    cancellationToken: cancellationToken);
        }
        else
        {
            recorded = outcome.Kind == AllocationOutcomeKind.Succeeded && launch.CompensableEffect is { } effect
                ? await this.outcomes.CompleteWithEffectAsync(claim.Address, claim.WorkId, claim.LeaseId, result!, effect, cancellationToken, fence)
                : await this.outcomes.CompleteFencedAsync(claim.Address, claim.WorkId, claim.LeaseId, outcome, result, fence, cancellationToken);
        }

        return new(recorded.Status is OutcomeStatus.Applied or OutcomeStatus.Duplicate
            ? SupervisorDisposition.Committed : SupervisorDisposition.LeaseLost, launch.Id);
    }

    internal const string ExternalDeadlineElapsed = "ExternalDeadlineElapsed";

    /// <summary>Commit the verified evidence with the kernel transition, or refer an unverified result to review.</summary>
    private async Task<SupervisorResult> FinishKernelAsync(SupervisedClaim claim, WorkflowSupervisorLaunch launch,
        AllocationOutcome outcome, DurableTypedResult? result, CancellationToken cancellationToken)
    {
        if (outcome.Kind == AllocationOutcomeKind.Succeeded && (result is not null || this.RequiresInference(launch) || launch.CompensableEffect is not null))
        {
            var inference = this.RequiresInference(launch) && launch.InferenceCandidate is { } candidate && launch.Artifact is { } artifact
                ? this.inference?.PrepareIsolated(claim, launch.Request, candidate, artifact)
                : null;
            if (result is not null && (!this.RequiresInference(launch) || inference is not null))
            {
                var fence = this.recovery is null ? null : launch.Request.RecoveryEpoch;
                var status = await this.outcomes.CompleteSupervisedEvidenceAsync(
                    claim, result, inference, launch.CompensableEffect, fence, cancellationToken);
                if (status != OutcomeStatus.Conflict)
                {
                    return new(status == OutcomeStatus.Applied ? SupervisorDisposition.Committed : SupervisorDisposition.LeaseLost, launch.Id);
                }
            }

            outcome = new(AllocationOutcomeKind.ReviewRequired, Reason: "The isolated result has no matching proof for this launch.");
            result = null;
        }

        return await this.SettleKernelAsync(claim, outcome, result, launch.Id, cancellationToken);
    }

    private async Task<SupervisorResult> SettleKernelAsync(SupervisedClaim claim, AllocationOutcome outcome, DurableTypedResult? result,
        Guid? launchId, CancellationToken cancellationToken)
    {
        if (this.transactions.EmbeddedKernel is not { } kernel)
        {
            return new(SupervisorDisposition.LeaseLost, launchId);
        }

        var settlement = await kernel.SettleSupervisedOutcomeAsync(claim, outcome, result, cancellationToken);
        var disposition = settlement.Match(
            ended: static () => SupervisorDisposition.Committed,
            continued: static (_, _) => SupervisorDisposition.Committed,
            handedOff: static (_, _) => SupervisorDisposition.Committed,
            notApplied: static () => SupervisorDisposition.LeaseLost,
            unsettled: static _ => SupervisorDisposition.Waiting);
        return new(disposition, launchId);
    }

    private IIsolatedWorkerLauncher LauncherFor(WorkflowSupervisorLaunch launch) =>
        this.launchers?.Find(launch.Request.Executable.Job.Name) ?? this.launcher;

    // A launcher that verifies its own results checks the launches it ran. Every other launch uses the host verifier.
    private IWorkerArtifactVerifier VerifierFor(WorkflowSupervisorLaunch launch) =>
        this.LauncherFor(launch) as IWorkerArtifactVerifier ?? this.artifacts;

    // A routed launcher that reconciles its own effects is the only reconciler asked about its jobs. The default launcher's
    // launches use the host reconciler, which the host composes (a journal reconciler may wrap the launcher).
    private IWorkerEffectReconciler EffectsFor(WorkflowSupervisorLaunch launch) =>
        this.launchers?.Find(launch.Request.Executable.Job.Name) as IWorkerEffectReconciler ?? this.effects;

    private static IsolatedWorkerLaunch Handed(WorkflowSupervisorLaunch launch, bool fresh = false) =>
        new(launch.Request, launch.ExternalReference) { ReservedHere = fresh };

    // A stop carries the recovery epoch only to a launcher that checks it, which construction already requires of every launcher
    // when recovery is on; the check here keeps an epoch stop from ever reaching any other launcher.
    private IsolatedWorkerStop StopFor(WorkflowSupervisorLaunch launch, SupervisedClaim? claim)
    {
        var epoch = this.recovery?.Epoch;
        if (epoch is not null && !this.LauncherFor(launch).EnforcesRecoveryEpoch)
        {
            throw new RecoveryGateException("The isolated runner cannot verify the issued recovery epoch at termination.");
        }

        return new() { Authority = claim, Scope = SupervisorStore.Scope(launch.Request.Address), Epoch = epoch };
    }

    // A reference that is empty or longer than the bound is not stored, so lookups and stops receive the launch ID alone. An oversized reference is recorded as a trace event.
    private async Task<WorkflowSupervisorLaunch?> KeepExternalReferenceAsync(SupervisedClaim claim, WorkflowSupervisorLaunch launch,
        IsolatedWorkerObservation seen, CancellationToken cancellationToken)
    {
        if (launch.ExternalReference is not null || seen.ExternalReference is not { Length: > 0 } reference)
        {
            return launch;
        }

        var bytes = System.Text.Encoding.UTF8.GetByteCount(reference);
        if (bytes > MaxExternalReferenceBytes)
        {
            DurableTracing.RecordRejectedExternalReference(launch.Id, bytes, MaxExternalReferenceBytes);
            return launch;
        }

        return await this.store.RecordExternalReferenceAsync(claim, launch.Id, reference, cancellationToken);
    }

    private bool RequiresInference(WorkflowSupervisorLaunch launch) =>
        launch.RequiresInferenceEvidence || launch.InferenceCandidate is not null ||
        (this.activations?.Find(launch.Request.ActivationId) is { } activation &&
         InferenceCompletion.RequiresEvidence(activation.Manifest.EffectiveSettings, launch.Request.Executable.Job));

    private enum LauncherCall
    {
        Lookup,
        Start,
        Stop,
    }

    // Every launcher call goes through this method; an architecture test refuses any other call site. The call is traced, bounded
    // by the launcher timeout and, when it changes provider state, fenced by the recovery permit. A launcher fault or timeout never
    // escapes: a lookup reads as Unknown, and a start or stop as uncertain, which keeps the claim and its reservations. A launcher's
    // own uncertain answer to a lookup is also Unknown, so the claim takes the unknown-recheck backoff. A recovery gate always escapes.
    private async ValueTask<IsolatedWorkerObservation> CallLauncherAsync(WorkflowSupervisorLaunch launch, LauncherCall call, string? trace,
        Func<IIsolatedWorkerLauncher, CancellationToken, ValueTask<IsolatedWorkerObservation>> invoke,
        Func<IsolatedWorkerObservation, bool>? acknowledged, CancellationToken cancellationToken, bool retired = false)
    {
        var target = this.LauncherFor(launch);
        return call == LauncherCall.Lookup
            ? await this.BoundAsync(launch, call, trace, target, invoke, cancellationToken, retired)
            : await this.CallRunnerAsync(launch, ct => this.BoundAsync(launch, call, trace, target, invoke, ct, retired),
                acknowledged ?? throw new ArgumentNullException(nameof(acknowledged)), cancellationToken);
    }

    // The wait, not the launcher, enforces the bound: a launcher that ignores its token is abandoned at the timeout, and its
    // token source lives until the abandoned call ends so a late registration cannot observe a disposed source.
    private async ValueTask<IsolatedWorkerObservation> BoundAsync(WorkflowSupervisorLaunch launch, LauncherCall call, string? trace,
        IIsolatedWorkerLauncher target, Func<IIsolatedWorkerLauncher, CancellationToken, ValueTask<IsolatedWorkerObservation>> invoke,
        CancellationToken cancellationToken, bool retired)
    {
        var timeout = target.CallTimeout ?? this.launcherTimeout;
        using var deadline = AbandonedCallDeadlineScope.Start(cancellationToken, timeout);
        var token = deadline.Token;
        try
        {
            var running = trace is null
                ? invoke(target, token).AsTask()
                : DurableTracing.TraceRunnerAsync(trace, launch, () => invoke(target, token), retired).AsTask();
            deadline.Track(running);
            return await running.WaitAsync(token);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception error) when (error is not RecoveryGateException &&
            (call == LauncherCall.Lookup || error is not WorkerLaunchUncertainException))
        {
            if (call == LauncherCall.Lookup)
            {
                return new(IsolatedWorkerState.Unknown);
            }

            throw new WorkerLaunchUncertainException(deadline.IsCancellationRequested
                ? $"The launcher {call} call did not finish within {timeout}."
                : $"The launcher {call} call failed with {error.GetType().Name}.", error);
        }
    }

    // A launcher's own bound has the same ceiling as the host bound: a longer call would hold the poll tick past the point where
    // the other claims' leases need renewal.
    private static readonly TimeSpan MaxTimerTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private static void ValidateCallTimeout(IIsolatedWorkerLauncher launcher, TimeSpan heartbeatLease)
    {
        if (launcher.CallTimeout is { } timeout && (timeout < TimeSpan.FromMicroseconds(1) || timeout >= heartbeatLease / 2 || timeout > MaxTimerTimeout))
        {
            throw new ArgumentOutOfRangeException(nameof(launcher), timeout,
                $"The CallTimeout of launcher {launcher.GetType().Name} ({timeout}) must be at least one microsecond, less than half of HeartbeatLease ({heartbeatLease}), and at most {MaxTimerTimeout}.");
        }

        if (launcher.KnownJobUnknownRecheckInterval is { } interval && interval < TimeSpan.FromMicroseconds(1))
        {
            throw new ArgumentOutOfRangeException(nameof(launcher), interval,
                $"The KnownJobUnknownRecheckInterval of launcher {launcher.GetType().Name} ({interval}) must be at least one microsecond.");
        }
    }

    private static void ValidateVerificationTimeout(IWorkerArtifactVerifier verifier, TimeSpan heartbeatLease)
    {
        if (verifier.VerificationTimeout is { } timeout && (timeout < TimeSpan.FromMicroseconds(1) || timeout >= heartbeatLease / 2 || timeout > MaxTimerTimeout))
        {
            throw new ArgumentOutOfRangeException(nameof(verifier), timeout,
                $"The VerificationTimeout of verifier {verifier.GetType().Name} ({timeout}) must be at least one microsecond, less than half of HeartbeatLease ({heartbeatLease}), and at most {MaxTimerTimeout}.");
        }
    }

    private async ValueTask<bool?> VerifyArtifactBoundedAsync(
        WorkflowSupervisorLaunch launch,
        WorkerResultArtifact artifact,
        JsonElement result,
        CancellationToken cancellationToken)
    {
        var verifier = this.VerifierFor(launch);
        var timeout = verifier.VerificationTimeout ?? this.verificationTimeout;
        using var deadline = AbandonedCallDeadlineScope.Start(cancellationToken, timeout);
        var token = deadline.Token;
        try
        {
            var running = verifier.VerifyAsync(launch.Request, artifact, result, token).AsTask();
            deadline.Track(running);
            return await running.WaitAsync(token);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception error) when (error is not RecoveryGateException)
        {
            return null;
        }
    }

    private async ValueTask<IsolatedWorkerObservation> CallRunnerAsync(WorkflowSupervisorLaunch launch,
        Func<CancellationToken, ValueTask<IsolatedWorkerObservation>> mutate, Func<IsolatedWorkerObservation, bool> acknowledged,
        CancellationToken cancellationToken)
    {
        await using var permit = this.recovery is { } session
            ? await session.EnterAsync(SupervisorStore.Scope(launch.Request.Address), RecoveryMutation.WorkerLaunch, launch.Id, cancellationToken)
            : null;
        var seen = await mutate(cancellationToken);
        if (permit is not null)
        {
            if (seen.RecoveryEpoch != this.recovery!.Epoch)
            {
                return new(IsolatedWorkerState.Unknown);
            }

            if (acknowledged(seen))
            {
                await permit.RecordCommittedAsync(CancellationToken.None);
            }
        }

        return seen;
    }

    private bool IsValidResult(IsolatedWorkerRequest request, JsonElement result)
    {
        if (result.ValueKind == JsonValueKind.Undefined)
        {
            return false;
        }

        try
        {
            using var json = JsonDocument.Parse(result.GetRawText(), new JsonDocumentOptions { AllowDuplicateProperties = false });
            return request.IsBatch
                ? WorkflowBatchGroup.Accepts(json.RootElement, this.readers, request.ResultSchema, request.Executable.ResultReaderDigest)
                : this.readers.Accepts(request.ResultSchema, request.Executable.ResultReaderDigest, json.RootElement);
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool IsValidArtifact(WorkerResultArtifact artifact)
    {
        if (string.IsNullOrWhiteSpace(artifact.ObjectVersion))
        {
            return false;
        }

        try
        {
            _ = WireJson.Serialize(artifact.Reference);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static void ValidateClaim(SupervisedClaim claim)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(claim.Address);
        ArgumentOutOfRangeException.ThrowIfEqual(claim.WorkId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(claim.LeaseId, Guid.Empty);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class AbandonedCallDeadlineScope : IDisposable
    {
        private CancellationTokenSource? bounded;
        private Task? running;

        private AbandonedCallDeadlineScope(CancellationTokenSource bounded)
        {
            this.bounded = bounded;
            this.running = null;
        }

        public CancellationToken Token => this.bounded?.Token ?? CancellationToken.None;

        public bool IsCancellationRequested => this.bounded is { IsCancellationRequested: true };

        public static AbandonedCallDeadlineScope Start(CancellationToken callerToken, TimeSpan timeout)
        {
            var source = CancellationTokenSource.CreateLinkedTokenSource(callerToken);
            source.CancelAfter(timeout);
            return new AbandonedCallDeadlineScope(source);
        }

        public void Track(Task task) => this.running = task;

        public void Dispose()
        {
            var source = this.bounded;
            var activeTask = this.running;
            this.bounded = null;
            this.running = null;
            if (source is null)
            {
                return;
            }

            if (activeTask is null || activeTask.IsCompleted)
            {
                source.Dispose();
                return;
            }

            _ = activeTask.ContinueWith(
                DisposeAbandonedSource,
                source,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        private static void DisposeAbandonedSource(Task abandoned, object? state)
        {
            _ = abandoned.Exception;
            if (state is CancellationTokenSource source)
            {
                source.Dispose();
            }
        }
    }
}
