using System.Text.Json;

using Marten;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow.Supervisor;

internal sealed partial class SupervisorStore(WorkflowTransactions transactions, PostgresAllocator allocator, IDocumentStore documents,
    SupervisorLimits limits, IWorkerEffectPlan? effectPlan, RecoveryRuntimeSession? recovery, RecoveryWorkerArtifactRegistrar? recoveryArtifacts)
{
    // A managed session renews its epoch in process, so every launch reads the current value.
    private RecoveryEpoch? RecoveryEpoch => recovery?.Epoch;

    internal async Task<SupervisedClaim?> ClaimAsync(DispatchAddress address, Guid workId, CancellationToken cancellationToken,
        IReadOnlyCollection<HostActivationCheck>? roles = null)
    {
        if (transactions.Drain is { IsAccepting: false }) return null;
        var (claim, delay) = await transactions.ExecuteScopedAsync<(SupervisedClaim?, TimeSpan?)>(
            ExecutionTransaction.Admit, address.InvocationId, null, Scope(address), async (context, cancellationToken) =>
            {
                var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
                var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
                if (observed is null || observed.ActiveGeneration != address.Generation || observed.WorkId != workId ||
                    visit?.Visit.Intent.Address != address || visit.Visit.WorkId != workId ||
                    visit.Visit.Phase != DispatchPhase.AwaitingOutcome)
                {
                    return default;
                }

                var run = visit.Visit.Intent.Run;
                if (roles is not null && !roles.Any(role => role.GraphDigest == run.GraphDigest &&
                        (role.ActivationId is null || role.ActivationId == run.ActivationId)))
                {
                    return default;
                }

                var (lease, firstClaimDelay) = await allocator.ClaimWithTimingAsync(
                    context.Transaction, address.Tenant, workId, limits.HeartbeatLease, cancellationToken, supervised: true);
                return lease is null ? default : (new SupervisedClaim(address, workId, lease.LeaseId), firstClaimDelay);
            }, cancellationToken);
        if (delay is { } first)
        {
            DurableExecutionTelemetry.RecordFirstClaimDelay(first);
        }

        return claim;
    }

    internal sealed record BeginResult(SupervisorDisposition Disposition, WorkflowSupervisorLaunch? Launch, AllocationOutcome? BeforeLaunchOutcome = null)
    {
        internal string? BusyDependency { get; init; }

        /// <summary>The database time read by the transaction that renewed the lease, or null when it was not renewed.</summary>
        internal DateTimeOffset? Now { get; init; }

        /// <summary>True when this transaction reserved the launch, so no runner can have seen it yet.</summary>
        internal bool Fresh { get; init; }
    }

    // Release the workload transaction, recovery permit and scope locks before waiting for this resource.
    internal async Task<BeginResult> BeginAsync(SupervisedClaim claim, CancellationToken cancellationToken)
    {
        while (true)
        {
            var result = await this.BeginOnceAsync(claim, cancellationToken);
            if (result.BusyDependency is not { } resource) return result;
            await DurableDependencyAdministration.WaitForRenewalAsync(transactions.DataSource, resource, claim, cancellationToken);
        }
    }

    // A zero-duration fence checks current ownership without extending the lease behind a busy quota.
    // An existing external launch keeps its reservations until the retirement supervisor confirms termination.
    // This provider invocation finished and its actual spend was verified. Transfer its slot and any
    // retained resource reservation atomically to the next authorized invocation.
    // Releases before the child carried the decision key recorded the same mapping on its parent.
    private async Task<BeginResult> BeginOnceAsync(SupervisedClaim claim, CancellationToken cancellationToken)
    {
        try
        {
            return await this.ReserveOnceAsync(claim, cancellationToken);
        }
        catch (BudgetExhaustedException exhausted)
        {
            return new(SupervisorDisposition.Throttled, exhausted.Last);
        }
    }

    // A retiring host reconciles existing sends without reserving new launches or retries.
    private Task<BeginResult> ReserveOnceAsync(SupervisedClaim claim, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync<BeginResult>(
            ExecutionTransaction.Admit, claim.Address.InvocationId, null, Scope(claim.Address), async (context, cancellationToken) =>
            {
                var address = claim.Address;
                var generation = await PostgresAllocator.LockGenerationAsync(context.Transaction, address.Tenant, address.Scope, cancellationToken);
                if (generation != address.Generation) return new(SupervisorDisposition.LeaseLost, null);
                var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(claim.Address.InvocationId, cancellationToken);
                if (visit?.Visit.Intent.Address != claim.Address || visit.Visit.WorkId != claim.WorkId ||
                    visit.Visit.Phase != DispatchPhase.AwaitingOutcome)
                {
                    return new(SupervisorDisposition.LeaseLost, null);
                }

                if (visit.Route.SerializeRenewalWithDependency && visit.Route.Dependency is { } resource &&
                    !await DurableDependencyAdministration.TryLockAsync(context.Transaction, resource, cancellationToken))
                {
                    var current = await PostgresAllocator.RenewLockedSupervisedLeaseAsync(context.Transaction, address,
                        claim.WorkId, claim.LeaseId, null, cancellationToken);
                    return current is null ? new(SupervisorDisposition.LeaseLost, null) :
                        new(SupervisorDisposition.Waiting, null) { BusyDependency = resource };
                }

                var now = await PostgresAllocator.RenewLockedSupervisedLeaseAsync(context.Transaction, address,
                    claim.WorkId, claim.LeaseId, limits.HeartbeatLease, cancellationToken);
                if (now is null) return new(SupervisorDisposition.LeaseLost, null);

                if (visit.Route.DependencyQuota is null && visit.Route.Dependency is { } dependency && dependency != limits.Budget)
                {
                    throw new InvalidOperationException("This supervisor does not own the provider permits for this visit.");
                }

                var intent = visit.Visit.Intent;
                if (intent.Run.ActivationId is not { } activation || intent.Executable is not { } executable ||
                    intent.Job != executable.Job)
                {
                    throw new InvalidOperationException("Isolated execution requires the pinned job activation and readers.");
                }

                var last = await context.Documents.Query<WorkflowSupervisorLaunch>()
                    .Where(entry => entry.WorkId == claim.WorkId).OrderByDescending(entry => entry.Number).FirstOrDefaultAsync(cancellationToken);
                if (last is not null && (last.Request.Address != claim.Address || last.Budget != limits.Budget ||
                    (last.DependencyKey is not null && last.DependencyKey != visit.Route.Dependency)))
                {
                    throw new InvalidOperationException("The launch belongs to another workflow visit or budget.");
                }

                if (visit.Submission is { ReplayExpiredClaims: false } &&
                    await HasExpiredGrantAsync(context.Transaction, claim, cancellationToken))
                {
                    return new(SupervisorDisposition.Waiting, null, new(AllocationOutcomeKind.ReviewRequired, Reason: "uncertain-effect"));
                }

                if (last is null && now >= visit.ExternalDeadline)
                {
                    return new(SupervisorDisposition.Waiting, null, BeforeLaunchOutcome: new(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"));
                }

                if (last is { Number: > 1, InheritedWaitUntil: null })
                {
                    var earlier = await context.Documents.Query<WorkflowSupervisorLaunch>()
                        .Where(entry => entry.WorkId == claim.WorkId && entry.Number < last.Number && entry.WaitUntil != null)
                        .OrderBy(entry => entry.WaitUntil).FirstOrDefaultAsync(cancellationToken);
                    if (earlier?.WaitUntil is { } original && earlier.Request.Address == claim.Address)
                    {
                        last = last with { InheritedWaitUntil = original };
                        context.Documents.Store(last);
                    }
                }

                if (last?.RetryAt is not null && now >= last.ExternalDeadline)
                {
                    last = last.Deferred
                        ? last with { RetryAt = null, Outcome = AllocationOutcomeKind.Failed, Reason = DeferredPastDeadline }
                        : last with { RetryAt = null };
                    context.Documents.Store(last);
                }

                if (last is { Metered: true, Deferred: true, WaitReason: "operation-capacity" } && last.RetryAt > now &&
                    await CapacityWakeDueAsync(context, claim, cancellationToken))
                {
                    last = last with { RetryAt = now };
                    context.Documents.Store(last);
                }

                if (last is not null)
                {
                    await RecordSupervisorStateAsync(context.Transaction, last, cancellationToken);
                }

                bool resume = last is { Phase: SupervisorLaunchPhase.ExternalWait, YieldedLease: not null };
                if (!resume && last is not null && (last.RetryAt is null || last.RetryAt > now))
                {
                    if (last.Phase == SupervisorLaunchPhase.ExternalWait && last.DependencyKey is not null && last.ReleaseDependencyWhileParked &&
                        now < last.ExternalDeadline && now < last.Request.ExecutionDeadline && last.Request.RecoveryEpoch == this.RecoveryEpoch)
                    {
                        if ((!last.DependencyHeld || last.DependencyWakeLease != claim.LeaseId) &&
                            !await ReserveDependencyAsync(context, visit.Route, now!.Value, cancellationToken, last.Id))
                        {
                            return new(SupervisorDisposition.Throttled, last);
                        }

                        last = last with { DependencyHeld = true, DependencyWakeLease = claim.LeaseId, DependencyWakeUntil = now + limits.HeartbeatLease };
                        context.Documents.Store(last);
                    }

                    return new(SupervisorDisposition.Waiting, last) { Now = now };
                }

                await using var gate = new NpgsqlCommand("SELECT bifrost_allocation.allow_grant($1)",
                    context.Transaction.Connection, context.Transaction);
                gate.Parameters.AddWithValue(visit.Route.Pool);
                if (transactions.Drain is { IsAccepting: false } || await gate.ExecuteScalarAsync(cancellationToken) is false)
                {
                    if (last is null && await PostgresAllocator.ReleaseForExternalRecheckAsync(context.Transaction,
                        address.Tenant, claim.WorkId, claim.LeaseId, now.Value, cancellationToken))
                        return new(SupervisorDisposition.ScheduledRecheck, null);
                    return new(SupervisorDisposition.Waiting, null);
                }

                if (!resume && last is { RetryAt: not null } &&
                    !await PostgresAllocator.DueRetryHasPlaceAsync(context.Transaction, visit.Route.Pool, address.Tenant, claim.WorkId,
                        visit.FairnessKey, visit.Route.Limits, cancellationToken))
                {
                    return new(SupervisorDisposition.Throttled, last);
                }

                if (resume)
                {
                    var prior = last!;
                    if (prior.YieldedLease == claim.LeaseId || prior.RecheckAt > now)
                        return new(SupervisorDisposition.LeaseLost, prior);
                    bool allowed = await CanResumeAsync(context, claim, prior, visit.Route.HandlerReentryPolicy, now!.Value, cancellationToken);
                    now = await RenewAsync(context, claim, null, cancellationToken);
                    if (now is null) return new(SupervisorDisposition.LeaseLost, null);
                    if (!allowed || now >= prior.ExternalDeadline)
                    {
                        var refused = prior with { Phase = SupervisorLaunchPhase.Closed, ClosedAt = now, Outcome = AllocationOutcomeKind.ReviewRequired,
                            Reason = "The yielded handler lacks current authority for another effect observation." };
                        refused = await RecordDependencyTransitionAsync(context, refused, now.Value, cancellationToken);
                        await RecordSupervisorStateAsync(context.Transaction, refused, cancellationToken);
                        await this.StoreClosureAsync(context, prior, refused, prior.ActualSpend!.Value, cancellationToken);
                        return new(SupervisorDisposition.Waiting, refused);
                    }
                }

                long launchSpend = visit.Route.LaunchSpend ?? limits.LaunchSpend;
                if (launchSpend <= 0 || launchSpend > limits.SpendLimit)
                {
                    throw new InvalidOperationException(
                        $"Route LaunchSpend ({launchSpend}) must be positive and cannot exceed SupervisorLimits.SpendLimit ({limits.SpendLimit}).");
                }

                var budget = await this.ReadBudgetAsync(context, cancellationToken);
                var throttled = last;
                if (resume)
                {
                    var prior = last!;
                    budget = budget with { Providers = budget.Providers - 1, Waits = budget.Waits - 1,
                        Spend = budget.Spend - prior.Request.SpendLimit + prior.ActualSpend!.Value };
                }

                if (budget.Cpu >= limits.CpuSlots || budget.Providers >= limits.ProviderPermits ||
                    budget.Spend > limits.SpendLimit - launchSpend)
                {
                    return new(SupervisorDisposition.Throttled, last);
                }

                if (limits.TenantProviderPermits is { } tenantLimit)
                {
                    await this.LockTenantPermitsAsync(context, cancellationToken);
                    var tenant = claim.Address.Tenant;
                    var held = await context.Documents.Query<WorkflowSupervisorLaunch>()
                        .CountAsync(entry => entry.Budget == limits.Budget && entry.Request.Address.Tenant == tenant &&
                            entry.Phase != SupervisorLaunchPhase.Closed, cancellationToken);
                    if (held - (resume ? 1 : 0) >= tenantLimit)
                    {
                        return new(SupervisorDisposition.Throttled, last);
                    }
                }

                if (visit.Route.DependencyQuota is not null && !(resume && last!.DependencyHeld) && !await ReserveDependencyAsync(context, visit.Route, now!.Value, cancellationToken))
                {
                    return new(SupervisorDisposition.Throttled, last);
                }

                Guid id = Guid.NewGuid();
                var effect = last?.Request.EffectId ?? visit.InheritedEffectId ?? Guid.NewGuid();
                var input = JsonSerializer.Deserialize(
                    intent.InputBytes.AsSpan(), DurableDefaultJsonContext.Default.JsonElement);
                var run = await context.Documents.LoadAsync<WorkflowRunDocument>(
                    WorkflowRunDocument.Key(intent.Run), cancellationToken);
                if (visit.Origin is null && run?.Run != intent.Run)
                {
                    throw new InvalidOperationException("Isolated execution requires the original workflow generation.");
                }

                var timeout = intent.ExecutionTimeout ?? limits.ExecutionTimeout;
                if (visit.Origin?.Schedule is not null && timeout > limits.ExecutionTimeout)
                    timeout = limits.ExecutionTimeout;
                var executionDeadline = now!.Value.Add(timeout);
                var inherited = last?.ExternalDeadline ?? visit.ExternalDeadline;
                if (inherited is { } originalDeadline && executionDeadline > originalDeadline)
                {
                    executionDeadline = originalDeadline;
                }

                var progress = limits.IncludeHandlerProgress || visit.Route.HandlerReentryPolicy is not null
                    ? await ReadProgressAsync(context, claim, last, visit.ExternalDeadline, visit.Route.HandlerReentryPolicy is not null, cancellationToken) : null;
                var rerunDecision = visit.RerunDecisionId;
                if (rerunDecision is null && visit.Origin is not null && visit.RerunLineage is { } lineage)
                {
                    var parentId = await PostgresAllocator.FindRetainedInvocationAsync(context.Transaction, claim.Address.Tenant, lineage.ParentWorkId, cancellationToken);
                    var parent = parentId is { } retained ? await context.Documents.LoadAsync<WorkflowVisitDocument>(retained, cancellationToken) : null;
                    var issued = parent?.IssuedRerun;
                    if (issued?.Receipt.Child != claim.Address || issued.Receipt.Allocation.WorkId != claim.WorkId ||
                        issued.Receipt.Lineage != lineage || issued.Request.ParentWorkId != lineage.ParentWorkId)
                        throw new InvalidOperationException("The retained parent cannot establish this producer replacement's admission identity.");
                    rerunDecision = issued.Request.DecisionId;
                    context.Documents.Store(visit with { RerunDecisionId = rerunDecision });
                }

                var request = new IsolatedWorkerRequest(id, claim.Address, effect, activation, executable,
                    intent.InputSchema, intent.ResultSchema, input, executionDeadline,
                    launchSpend)
                {
                    IsBatch = intent.Node == "batch" && visit.Origin is not null,
                    SubmittedWork = visit.Origin is { } origin
                        ? new(claim.Address.Tenant, visit.FairnessKey, rerunDecision?.ToString("N") ?? origin.Key.DeliveryKey, executable.Handler, executable.Job.Version,
                            visit.Route.AllocationClass, visit.Submission?.Deadline ?? (origin.Schedule is not null ? intent.AdmissionDeadline : null),
                            visit.Submission?.NotBefore, visit.Route.Dependency,
                            intent.AuthoredRetry?.MaxAttempts ?? 1, visit.Submission?.ReplayExpiredClaims ?? true,
                            visit.ExternalWork?.Lifetime, visit.ExternalWork?.RetainDependencyPermit ?? false)
                            {
                                RerunDecisionId = rerunDecision,
                                ScheduleKey = rerunDecision is null ? origin.Schedule?.Key : null,
                                FinalizeOnFull = rerunDecision is null && origin.Schedule?.RejectOnFull == true,
                            }
                        : null,
                    HandlerReentryPolicy = visit.Route.HandlerReentryPolicy,
                    PreviousFailure = last is not null && last.WorkId == claim.WorkId && last.Request.Address == claim.Address
                        ? last.Failure ?? last.Request.PreviousFailure : null,
                    PreviousYield = resume ? last!.Id : last?.Request.PreviousYield,
                    DurableProgress = progress,
                    RecoveryEpoch = this.RecoveryEpoch,
                    IngressActor = visit.Origin?.Actor ?? run?.IngressActor,
                    WorkId = claim.WorkId,
                    OperationKey = intent.OperationKey,
                };
                if (request.HandlerReentryPolicy is not null &&
                    (effectPlan is not IWorkerHandlerReentryPlan bound || !bound.Supports(request) || progress is null))
                    throw new InvalidOperationException("The resumable handler requires its pinned continuation policy and tracked claim.");
                var declared = effectPlan?.Describe(request);
                var single = declared is { Count: 1 } ? declared.Single() : null;
                if (request.HandlerReentryPolicy is not null &&
                    (declared is null || declared.Count > 1 || (single is not null && single.Key.OccurrenceId != effect) ||
                    (last is not null && (last.EffectFreePlan != (declared.Count == 0) || last.PinnedExternalEffect != single))))
                    throw new InvalidOperationException("The resumable handler must retain its exact original effect or effect-free declaration.");
                if (visit.Route.Operations is not null && (declared is not { Count: 0 } || request.HandlerReentryPolicy is null))
                    throw new InvalidOperationException("Operation handlers must declare no unprotected effects.");
                if (resume)
                {
                    last = await RecordDependencyTransitionAsync(context, last! with { Phase = SupervisorLaunchPhase.Closed,
                        ClosedAt = now, Outcome = AllocationOutcomeKind.Succeeded, DependencyHeld = false }, now.Value, cancellationToken);
                    context.Documents.Store(last);
                }

                if (visit.EffectTransfer is { } transfer && single != transfer.Intent)
                {
                    throw new InvalidOperationException("The replacement worker has lost the original pinned effect plan.");
                }

                string manifestForInference = visit.Origin?.ActivationManifest
                    ?? await WorkflowActivationStore.ReadManifestJsonAsync(context.Documents, run!, null, cancellationToken)
                    ?? throw new InvalidOperationException("The workflow activation manifest is missing.");
                var launch = new WorkflowSupervisorLaunch(id, claim.WorkId, budget.Id, (last?.Number ?? 0) + 1, request,
                    SupervisorLaunchPhase.Reserved, intent.AuthoredRetry?.MaxAttempts ?? 1, intent.AuthoredRetry?.Delay ?? TimeSpan.Zero,
                    CompensableEffect: last is null ? this.SelectCompensableEffect(request) : last.CompensableEffect,
                    RequiresInferenceEvidence: InferenceCompletion.RequiresEvidence(manifestForInference, intent.Job), ReservedAt: now,
                    EffectFreePlan: (last is null || last.EffectFreePlan) && declared is { Count: 0 },
                    PinnedExternalEffect: last is null || last.PinnedExternalEffect == single ? single : null,
                    InheritedWaitUntil: inherited)
                {
                    ReviewFailedActivities = last?.ReviewFailedActivities ?? (limits.ReviewFailedActivities && visit.Origin is null),
                    Metered = visit.Route.Operations is not null,
                    DeferredLaunches = (last?.DeferredLaunches ?? 0) + (last?.Deferred == true ? 1 : 0),
                    DeadlineOutcome = visit.Route.ExternalDeadlineOutcome,
                    DependencyHistoryFromFirstLaunch = last is null || last.DependencyHistoryFromFirstLaunch,
                    DependencyRevision = last?.DependencyRevision ?? 0,
                    DependencyKey = visit.Route.DependencyQuota is null ? null : visit.Route.Dependency,
                    DependencyHeld = visit.Route.DependencyQuota is not null,
                    ReleaseDependencyWhileParked = visit.ExternalWork is { } external ? !external.RetainDependencyPermit : visit.Route.ReleaseDependencyWhileParked,
                };
                launch = await RecordDependencyTransitionAsync(context, launch, now.Value, cancellationToken);
                await RecordSupervisorStateAsync(context.Transaction, launch, cancellationToken);
                context.Documents.Insert(launch);
                var reserved = resume
                    ? new BudgetDelta(1, 0, -1, launchSpend - throttled!.Request.SpendLimit + throttled.ActualSpend!.Value)
                    : new BudgetDelta(1, 1, 0, launchSpend);
                if (!await this.ChangeBudgetAsync(context, reserved, cancellationToken))
                {
                    throw new BudgetExhaustedException(throttled);
                }

                await context.ObserveWriteAsync("supervisor-launch-reserved", cancellationToken);
                return new(SupervisorDisposition.Waiting, launch) { Now = now, Fresh = true };
            }, cancellationToken);

    // Lease grants count independently of provider launches. An externally parked operation may acquire another lease.
    // A pre-journal lease has no certified grant ordinal.
    // A resumable handler counts handler executions, so a provider-deferred launch, which ran nothing, passes its counters on unchanged.
    private static async Task<DurableAttemptProgress?> ReadProgressAsync(WorkflowTransactionContext context, SupervisedClaim claim,
        WorkflowSupervisorLaunch? previous, DateTimeOffset? horizon, bool handlerReentry, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT attempt FROM bifrost_allocation.read_attempt_journal($1, $2)
            WHERE kind=1 AND lease_fingerprint=sha256(uuid_send($3))
            ORDER BY sequence DESC LIMIT 1
            """, context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(claim.Address.Tenant);
        command.Parameters.AddWithValue(claim.WorkId);
        command.Parameters.AddWithValue(claim.LeaseId);
        var grant = await command.ExecuteScalarAsync(cancellationToken);
        if (grant is null) return null;
        long attempt = Convert.ToInt64(grant, System.Globalization.CultureInfo.InvariantCulture);
        if (previous is null) return new(handlerReentry ? 1 : attempt, 0, 0, horizon);
        if (previous.Request.DurableProgress is { } prior)
        {
            if (handlerReentry && previous.Deferred) return prior with { ExternalDeadline = horizon };
            long waits = handlerReentry ? (previous.YieldedLease.HasValue ? 1 : 0) : previous.WaitCount;
            return new(handlerReentry ? checked(prior.Attempt + 1) : attempt, checked(prior.FailureCount + (previous.Outcome == AllocationOutcomeKind.Failed ? 1 : 0)),
                checked(prior.WaitCount + waits), horizon);
        }

        var earlier = await context.Documents.Query<WorkflowSupervisorLaunch>().Where(entry => entry.WorkId == claim.WorkId)
            .Select(entry => new { entry.Outcome, entry.WaitCount }).ToListAsync(cancellationToken);
        return new(attempt, earlier.Count(entry => entry.Outcome == AllocationOutcomeKind.Failed), earlier.Sum(entry => entry.WaitCount), horizon);
    }

    private WorkflowEffectIntent? SelectCompensableEffect(IsolatedWorkerRequest request)
    {
        if (effectPlan?.SelectCompensableEffect(request) is not { } selected)
        {
            return null;
        }

        var plans = effectPlan.Describe(request);
        if (selected.OccurrenceId != request.EffectId || plans is null ||
            plans.Count is < 1 or > 500 || plans.Any(effect => effect.Key.OccurrenceId != request.EffectId) ||
            plans.Select(effect => effect.Key).Distinct().Count() != plans.Count)
        {
            throw new InvalidOperationException("The compensable effect must come from the complete pinned launch effect plan.");
        }

        return plans.SingleOrDefault(effect => effect.Key == selected)
            ?? throw new InvalidOperationException("The selected compensation occurrence was not authored by this activation.");
    }

    internal Task<bool> HasAuthorityAsync(SupervisedClaim claim, Guid launchId, bool starting, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, claim.Address.InvocationId, null, Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = await context.Documents.LoadAsync<WorkflowSupervisorLaunch>(launchId, cancellationToken);
            if (now is null || launch?.Request.Address != claim.Address || launch.WorkId != claim.WorkId ||
                launch.Phase == SupervisorLaunchPhase.Closed) return false;
            if (!starting) return true;
            if (launch.Phase != SupervisorLaunchPhase.Reserved || now >= launch.Request.ExecutionDeadline || now >= launch.ExternalDeadline ||
                launch.Request.RecoveryEpoch != this.RecoveryEpoch) return false;
            if (launch.Request.SubmittedWork is { ReplayExpiredClaims: false } &&
                await HasExpiredGrantAsync(context.Transaction, claim, cancellationToken)) return false;
            if (launch.Request.PreviousYield is not { } id) return true;
            var previous = await context.Documents.LoadAsync<WorkflowSupervisorLaunch>(id, cancellationToken);
            if (previous is not { Phase: SupervisorLaunchPhase.Closed, Outcome: AllocationOutcomeKind.Succeeded } ||
                previous.Request.EffectId != launch.Request.EffectId || previous.Request.Executable != launch.Request.Executable ||
                previous.Request.ActivationId != launch.Request.ActivationId ||
                !await CanResumeAsync(context, claim, previous, launch.Request.HandlerReentryPolicy, now.Value, cancellationToken)) return false;
            now = await RenewAsync(context, claim, null, cancellationToken);
            return now is not null && now < launch.Request.ExecutionDeadline && !(now >= launch.ExternalDeadline);
        }, cancellationToken);

    internal static async Task<bool> HasExpiredGrantAsync(NpgsqlTransaction tx, SupervisedClaim claim, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT EXISTS(SELECT FROM bifrost_allocation.attempt_event WHERE tenant=$1 AND work_id=$2 AND kind=2)
            """, tx.Connection, tx);
        command.Parameters.AddWithValue(claim.Address.Tenant);
        command.Parameters.AddWithValue(claim.WorkId);
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private async ValueTask<bool> CanResumeAsync(WorkflowTransactionContext context, SupervisedClaim claim, WorkflowSupervisorLaunch prior,
        string? binding, DateTimeOffset now, CancellationToken cancellationToken) =>
        prior.WorkId == claim.WorkId && prior.Request.Address == claim.Address && prior.YieldedLease.HasValue &&
        prior.YieldedLease != claim.LeaseId && prior.Request.HandlerReentryPolicy == binding && binding is not null &&
        now < prior.ExternalDeadline && prior.Request.RecoveryEpoch == this.RecoveryEpoch && prior.Artifact is { } artifact &&
        effectPlan is IWorkerHandlerReentryPlan policy && policy.Supports(prior.Request) &&
        (recoveryArtifacts is null || (prior.ArtifactRegistration is { } registration && registration.RetainUntil > now &&
            RecoveryWorkerArtifactRegistrar.Matches(claim.Address, artifact, registration.Reference) &&
            await recoveryArtifacts!.IsRegistrationCurrentAsync(registration, false, cancellationToken))) &&
        await policy.CanResumeAsync(context, claim, prior.Request, artifact, cancellationToken);

    // One read-only statement: an idle sweep opens no transaction. SettleRetiredAsync still rechecks retirement under its
    // own locks, so a launch read here as retired is never settled while its work is live.
    internal async Task<IReadOnlyList<WorkflowSupervisorLaunch>> ReadRetiredAsync(CancellationToken cancellationToken)
    {
        await using var command = transactions.DataSource.CreateCommand($"""
            SELECT l.id FROM {documents.Options.DatabaseSchemaName}.mt_doc_workflowsupervisorlaunch l
            JOIN bifrost_allocation.intent i ON i.tenant = l.data->'Request'->'Address'->>'Tenant'
                AND i.scope = l.data->'Request'->'Address'->>'Scope'
                AND i.invocation_id = (l.data->'Request'->'Address'->>'InvocationId')::uuid
            JOIN bifrost_allocation.generation g ON g.tenant = i.tenant AND g.scope = i.scope
            LEFT JOIN LATERAL (
                SELECT ro.outcome_kind
                FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS ro
                WHERE ro.revision = i.revision
            ) o ON i.revision > 0
            WHERE l.data->>'Budget' = $1 AND (l.data->>'Phase')::int <> 2
                AND i.work_id = (l.data->>'WorkId')::uuid
                AND i.generation = (l.data->'Request'->'Address'->>'Generation')::bigint
                AND (g.generation > i.generation OR o.outcome_kind IS NOT NULL)
            LIMIT $2
            """);
        command.Parameters.AddWithValue(limits.Budget);
        command.Parameters.AddWithValue(limits.ProviderPermits);
        var ids = new List<Guid>();
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                ids.Add(reader.GetGuid(0));
            }
        }

        if (ids.Count == 0)
        {
            return [];
        }

        await using var read = documents.QuerySession();
        return await read.LoadManyAsync<WorkflowSupervisorLaunch>(cancellationToken, ids);
    }

    internal async Task<SupervisorProviderOccupancy> ReadOccupancyAsync(string tenant, CancellationToken cancellationToken)
    {
        await using var read = documents.QuerySession();
        var budget = limits.Budget;
        var active = await read.Query<WorkflowSupervisorLaunch>()
            .Where(launch => launch.Budget == budget && launch.Phase != SupervisorLaunchPhase.Closed)
            .Select(launch => new { Tenant = launch.Request.Address.Tenant, launch.Phase })
            .ToListAsync(cancellationToken);
        return new(active.Count, active.Count(entry => entry.Tenant == tenant),
            active.Count(entry => entry.Phase == SupervisorLaunchPhase.ExternalWait),
            active.Count(entry => entry.Tenant == tenant && entry.Phase == SupervisorLaunchPhase.ExternalWait));
    }

    internal async Task<bool> IsRetiredAsync(Guid launchId, CancellationToken cancellationToken)
    {
        await using var read = documents.QuerySession();
        var launch = await read.LoadAsync<WorkflowSupervisorLaunch>(launchId, cancellationToken);
        return launch is not null && await this.IsRetiredAsync(launch, cancellationToken);
    }

    internal Task<bool> IsRetiredAsync(WorkflowSupervisorLaunch launch, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, launch.Id, null, Scope(launch.Request.Address),
            (context, cancellationToken) => this.IsRetiredAsync(context, launch, cancellationToken), cancellationToken);

    internal Task<bool> SettleRetiredAsync(WorkflowSupervisorLaunch known, long actualSpend, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, known.Id, null, Scope(known.Request.Address), async (context, cancellationToken) =>
        {
            var launch = await this.LoadLaunchForUpdateAsync(context, known.Id, cancellationToken);
            if (launch is null || launch.Request.Address != known.Request.Address ||
                !await this.IsRetiredAsync(context, launch, cancellationToken))
            {
                return false;
            }

            var closedAt = await DurableCoordinator.DatabaseNowAsync(context, cancellationToken);
            if (launch.Metered) await CloseOperationsAsync(context, launch, closedAt, cancellationToken);
            var retired = launch with
            {
                Phase = SupervisorLaunchPhase.Closed,
                ActualSpend = actualSpend,
                Reason = "The retired launch was stopped by the supervisor.",
                ClosedAt = closedAt,
            };
            retired = await RecordDependencyTransitionAsync(context, retired, closedAt, cancellationToken);
            await RecordSupervisorStateAsync(context.Transaction, retired, cancellationToken);
            await this.StoreClosureAsync(context, launch, retired, actualSpend, cancellationToken);
            await context.ObserveWriteAsync("supervisor-retired-launch-closed", cancellationToken);
            return true;
        }, cancellationToken);

    internal Task<DateTimeOffset?> ClockAsync(SupervisedClaim claim, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, claim.Address.InvocationId, null, Scope(claim.Address),
            (context, cancellationToken) => RenewAsync(context, claim, null, cancellationToken), cancellationToken);

    internal Task<WorkflowSupervisorLaunch?> RecordExternalReferenceAsync(
        SupervisedClaim claim, Guid launchId, string reference, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, claim.Address.InvocationId, null, Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = now is null ? null : await context.Documents.LoadAsync<WorkflowSupervisorLaunch>(launchId, cancellationToken);
            if (launch is null || launch.WorkId != claim.WorkId || launch.Phase == SupervisorLaunchPhase.Closed ||
                launch.ExternalReference is not null)
            {
                return launch;
            }

            var recorded = launch with { ExternalReference = reference };
            context.Documents.Store(recorded);
            await context.ObserveWriteAsync("supervisor-external-reference", cancellationToken);
            return recorded;
        }, cancellationToken);

    internal static readonly TimeSpan FirstUnknownRecheck = TimeSpan.FromSeconds(1);
    internal static readonly TimeSpan MaxUnknownRecheck = TimeSpan.FromSeconds(60);

    internal static TimeSpan UnknownBackoff(int previous) =>
        TimeSpan.FromTicks(Math.Min(MaxUnknownRecheck.Ticks, FirstUnknownRecheck.Ticks << Math.Min(previous, 6)));

    /// <summary>
    /// Releases the claim until the next look at a launch whose provider state is unknown: at the launcher's requested time, or
    /// after a backoff that doubles from one second to a minute for consecutive unknown observations. The look never passes the
    /// launch's execution or external deadline, where the normal deadline handling takes over.
    /// </summary>
    internal Task<bool> RecheckUnknownAsync(SupervisedClaim claim, Guid launchId, DateTimeOffset? requested, CancellationToken cancellationToken,
        TimeSpan? fallbackInterval = null) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, claim.Address.InvocationId, null, Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = now is null ? null : await context.Documents.LoadAsync<WorkflowSupervisorLaunch>(launchId, cancellationToken);
            if (launch is null || launch.WorkId != claim.WorkId || launch.Phase == SupervisorLaunchPhase.Closed)
            {
                return false;
            }

            var ceiling = launch.ExternalDeadline is { } external && external < launch.Request.ExecutionDeadline
                ? external
                : launch.Request.ExecutionDeadline;
            var remaining = ceiling - now!.Value;
            if (remaining <= TimeSpan.Zero)
            {
                return false;
            }

            DateTimeOffset at;
            if (requested is { } explicitAt)
            {
                at = explicitAt > ceiling ? ceiling : explicitAt;
            }
            else
            {
                var delay = fallbackInterval ?? UnknownBackoff(launch.UnknownCount);
                at = delay >= remaining ? ceiling : now.Value + delay;
            }

            if (at <= now || !await PostgresAllocator.ReleaseForExternalRecheckAsync(context.Transaction, claim.Address.Tenant,
                claim.WorkId, claim.LeaseId, at, cancellationToken))
            {
                return false;
            }

            context.Documents.Store(launch with { UnknownCount = launch.UnknownCount + 1 });
            await context.ObserveWriteAsync("supervisor-unknown-recheck", cancellationToken);
            return true;
        }, cancellationToken);

    /// <summary>Restarts the unknown-state backoff once the provider answers again.</summary>
    internal Task ClearUnknownAsync(SupervisedClaim claim, Guid launchId, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, claim.Address.InvocationId, null, Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = now is null ? null : await context.Documents.LoadAsync<WorkflowSupervisorLaunch>(launchId, cancellationToken);
            if (launch is { UnknownCount: > 0 } && launch.WorkId == claim.WorkId)
            {
                context.Documents.Store(launch with { UnknownCount = 0 });
            }

            return true;
        }, cancellationToken);

    internal const int MaxFinalFailureReason = 256;

    internal const string DefaultFinalFailureReason = "The worker reported a failure that another attempt cannot fix.";

    /// <summary>Remembers that a launcher reported the launch's failure as final, so the closure schedules no retry.</summary>
    /// <remarks>Diagnostics storage and listeners are outside the attempt transaction.</remarks>
    internal async Task<WorkflowSupervisorLaunch?> MarkFailureAsync(
        SupervisedClaim claim, Guid launchId, IsolatedWorkerObservation observation, CancellationToken cancellationToken)
    {
        var committed = await transactions.ExecuteScopedAsync<WorkflowSupervisorLaunch?>(ExecutionTransaction.Admit, claim.Address.InvocationId, null,
            Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = now is null ? null : await this.LoadLaunchForUpdateAsync(context, launchId, cancellationToken);
            if (launch is null || launch.WorkId != claim.WorkId || launch.Phase == SupervisorLaunchPhase.Closed)
            {
                return null;
            }

            var detail = WorkerFailure.Validate(observation.Failure, launch.Id);
            if (detail is not null && transactions.FailureCodes is { } policy) detail = policy.Apply(detail);
            var marked = launch with
            {
                Failure = launch.Failure ?? detail,
                FinalFailureReason = launch.FinalFailureReason ??
                    (observation.IsFinalFailure ? BoundFinalReason(observation.FailureReason) : null),
            };
            if (marked == launch) return launch;
            context.Documents.Store(marked);
            return marked;
        }, cancellationToken);
        if (committed?.Failure is { } failure && transactions.Diagnostics is { } diagnostics)
        {
            try
            {
                await diagnostics.ReportFailureAsync(claim.Address.Tenant, failure, cancellationToken);
            }
            catch (Exception)
            {
            }
        }

        return committed;
    }

    internal static string BoundFinalReason(string? reason) =>
        string.IsNullOrWhiteSpace(reason) ? DefaultFinalFailureReason
            : reason.Length <= MaxFinalFailureReason ? reason : reason[..MaxFinalFailureReason];

    internal sealed record CompletedYield(long Spend, WorkerResultArtifact Artifact, RecoveryArtifactRegistration? Registration);

    internal async Task<bool> WaitAsync(SupervisedClaim claim, Guid launchId, IsolatedWorkerObservation observation,
        CancellationToken cancellationToken, CompletedYield? yielded = null)
    {
        try
        {
            return await this.ParkAsync(claim, launchId, observation, cancellationToken, yielded);
        }
        catch (BudgetExhaustedException)
        {
            return false;
        }
    }

    private Task<bool> ParkAsync(SupervisedClaim claim, Guid launchId, IsolatedWorkerObservation observation, CancellationToken cancellationToken,
        CompletedYield? yielded) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, claim.Address.InvocationId, null, Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = now is null ? null : await this.LoadLaunchForUpdateAsync(context, launchId, cancellationToken);
            if (launch is null || launch.Phase == SupervisorLaunchPhase.Closed)
            {
                return false;
            }

            if (yielded is not null && (yielded.Spend < 0 || yielded.Spend > launch.Request.SpendLimit ||
                launch.Request.HandlerReentryPolicy is null || now >= launch.Request.ExecutionDeadline || launch.YieldedLease.HasValue))
                return false;
            var until = yielded is null ? launch.ExternalDeadline ?? now!.Value.Add(limits.ExternalWait) :
                launch.Request.DurableProgress!.ExternalDeadline!.Value;
            if (yielded is null && until > launch.Request.ExecutionDeadline)
            {
                until = launch.Request.ExecutionDeadline;
            }

            if (now >= until)
            {
                return false;
            }

            bool parking = launch.Phase != SupervisorLaunchPhase.ExternalWait;
            if (parking && (await this.ReadBudgetAsync(context, cancellationToken)).Waits >= limits.WaitSlots)
            {
                return false;
            }

            DateTimeOffset? recheckAt = observation.RecheckAt is { } requested && requested > until ? until : observation.RecheckAt;
            if (recheckAt is { } next &&
                !await PostgresAllocator.ReleaseForExternalRecheckAsync(context.Transaction, claim.Address.Tenant, claim.WorkId,
                    claim.LeaseId, next, cancellationToken))
            {
                return false;
            }

            if (parking || recheckAt is not null)
            {
                var reason = observation.WaitReason is { Length: > 0 and <= 256 } supplied ? supplied : "External operation pending.";
                var waiting = launch with
                {
                    Phase = SupervisorLaunchPhase.ExternalWait,
                    DependencyHeld = launch.DependencyHeld && !launch.ReleaseDependencyWhileParked,
                    WaitUntil = until,
                    InheritedWaitUntil = yielded is null ? launch.InheritedWaitUntil : until,
                    YieldedLease = yielded is null ? null : claim.LeaseId,
                    ActualSpend = yielded?.Spend ?? launch.ActualSpend,
                    Artifact = yielded?.Artifact ?? launch.Artifact,
                    ArtifactRegistration = yielded?.Registration ?? launch.ArtifactRegistration,
                    RecheckAt = recheckAt,
                    WaitReason = reason,
                    WaitCount = launch.WaitCount + 1,
                };
                waiting = await RecordDependencyTransitionAsync(context, waiting, now!.Value, cancellationToken);
                await RecordSupervisorStateAsync(context.Transaction, waiting, cancellationToken);
                context.Documents.Store(waiting);
            }
            else if (launch.DependencyHeld && launch.ReleaseDependencyWhileParked)
            {
                context.Documents.Store(launch with { DependencyHeld = false });
            }

            if (parking && !await this.ChangeBudgetAsync(context, new BudgetDelta(-1, 0, 1, 0), cancellationToken))
            {
                throw new BudgetExhaustedException(launch);
            }

            await context.ObserveWriteAsync("supervisor-external-wait", cancellationToken);
            return true;
        }, cancellationToken);

    internal Task<WorkflowSupervisorLaunch?> CloseAsync(
        SupervisedClaim claim, Guid launchId, long actualSpend, AllocationOutcomeKind outcome, string? reason,
        WorkerResultArtifact? artifact, string? resultJson, IWorkerEffectReconciler? stoppedEffects, CancellationToken cancellationToken,
        WorkerInferenceCandidate? candidate = null, RecoveryArtifactRegistration? registration = null) =>
        transactions.ExecuteScopedAsync<WorkflowSupervisorLaunch?>(ExecutionTransaction.Outcome, claim.Address.InvocationId, null,
            Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = now is null ? null : await this.LoadLaunchForUpdateAsync(context, launchId, cancellationToken);
            if (launch?.Request.Address != claim.Address || launch.WorkId != claim.WorkId || launch.Budget != limits.Budget)
            {
                return null;
            }

            if (launch.Phase == SupervisorLaunchPhase.Closed)
            {
                return launch;
            }

            bool canRetry = false;
            if (stoppedEffects is not null)
            {
                var decision = await stoppedEffects.ReconcileAsync(context, claim, launch.Request, cancellationToken);
                canRetry = decision == WorkerEffectDecision.SafeToRetry;
                if (canRetry)
                {
                    outcome = AllocationOutcomeKind.Failed;
                    reason = launch.FinalFailureReason ?? "Isolated worker stopped before producing a successful result.";
                    canRetry = launch.FinalFailureReason is null;
                }
            }

            now = await RenewAsync(context, claim, null, cancellationToken);
            if (now is null)
            {
                return null;
            }

            if (outcome == AllocationOutcomeKind.Succeeded && (now >= launch.Request.ExecutionDeadline || now >= launch.ExternalDeadline))
            {
                outcome = AllocationOutcomeKind.ReviewRequired;
                reason = "Worker success was not verified before the execution deadline.";
                artifact = null;
                resultJson = null;
            }

            if (outcome == AllocationOutcomeKind.Succeeded && recoveryArtifacts is not null &&
                (artifact is null || registration is null || registration.RetainUntil <= now ||
                    !RecoveryWorkerArtifactRegistrar.Matches(claim.Address, artifact, registration.Reference)))
            {
                outcome = AllocationOutcomeKind.ReviewRequired;
                reason = "The independent artifact registration was unavailable at worker closure.";
                artifact = null;
                resultJson = null;
            }

            if (launch.Metered && await CloseOperationsAsync(context, launch, now!.Value, cancellationToken))
            {
                outcome = AllocationOutcomeKind.ReviewRequired;
                reason = "An operation may have reached its supplier. Reconcile the grant before resolving the work.";
                canRetry = false;
                artifact = null;
                resultJson = null;
            }

            DateTimeOffset? retryAt = canRetry && (launch.Request.HandlerReentryPolicy is null ? launch.Attempt : launch.Request.DurableProgress!.FailureCount + 1) < launch.MaxAttempts ? now!.Value.Add(launch.RetryDelay) : null;
            if (retryAt is null && outcome == AllocationOutcomeKind.Failed && launch.ReviewFailedActivities &&
                launch.EffectFreePlan && !launch.RequiresInferenceEvidence && !launch.Metered &&
                launch.CompensableEffect is null && reason != AttemptSupervisor.ExternalDeadlineElapsed)
            {
                outcome = AllocationOutcomeKind.ReviewRequired;
            }

            var closed = launch with
            {
                Phase = SupervisorLaunchPhase.Closed,
                ClosedAt = now,
                RetryAt = retryAt >= launch.ExternalDeadline ? null : retryAt,
                ActualSpend = actualSpend,
                Outcome = outcome,
                Reason = reason,
                Artifact = artifact,
                ArtifactRegistration = outcome == AllocationOutcomeKind.Succeeded ? registration : null,
                ResultJson = resultJson,
                InferenceCandidate = outcome == AllocationOutcomeKind.Succeeded ? candidate : null,
            };
            closed = await RecordDependencyTransitionAsync(context, closed, now!.Value, cancellationToken);
            await RecordSupervisorStateAsync(context.Transaction, closed, cancellationToken);
            await this.StoreClosureAsync(context, launch, closed, actualSpend, cancellationToken);
            await context.ObserveWriteAsync("supervisor-launch-closed", cancellationToken);
            return closed;
        }, cancellationToken);

    internal const string DeferredPastDeadline = "DeferredPastDeadline";

    /// <summary>
    /// Closes a reserved launch whose start the provider deferred. The launch ran nothing, so it closes with no outcome and no
    /// spend, releases its CPU slot, provider permit and spend reservation, refunds its dependency start token, and releases the
    /// claim until the retry. The next launch does not count it as an attempt. A retry at or past the external deadline instead
    /// closes the launch Failed with reason DeferredPastDeadline.
    /// </summary>
    /// <remarks>
    /// The dependency lock comes before the budget change, the order a serialized renewal takes them in.
    /// </remarks>
    internal Task<WorkflowSupervisorLaunch?> DeferAsync(
        SupervisedClaim claim, Guid launchId, DateTimeOffset retryAt, string? reason, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync<WorkflowSupervisorLaunch?>(ExecutionTransaction.Outcome, claim.Address.InvocationId, null,
            Scope(claim.Address), async (context, cancellationToken) =>
        {
            var now = await RenewAsync(context, claim, null, cancellationToken);
            var launch = now is null ? null : await this.LoadLaunchForUpdateAsync(context, launchId, cancellationToken);
            if (launch?.Request.Address != claim.Address || launch.WorkId != claim.WorkId || launch.Budget != limits.Budget ||
                launch.Phase != SupervisorLaunchPhase.Reserved)
            {
                return null;
            }

            if (launch is { DependencyKey: { } dependency, DependencyHeld: true })
            {
                await DurableDependencyAdministration.LockAsync(context.Transaction, dependency, cancellationToken);
            }

            now = await RenewAsync(context, claim, null, cancellationToken);
            if (now is null)
            {
                return null;
            }

            bool uncertain = launch.Metered && await CloseOperationsAsync(context, launch, now.Value, cancellationToken);
            var at = retryAt > now ? retryAt : now.Value;
            bool expired = launch.ExternalDeadline is { } deadline && at >= deadline;
            var closed = launch with
            {
                Phase = SupervisorLaunchPhase.Closed,
                ClosedAt = now,
                Deferred = !uncertain,
                RetryAt = expired || uncertain ? null : at,
                ActualSpend = 0,
                Outcome = uncertain ? AllocationOutcomeKind.ReviewRequired : expired ? AllocationOutcomeKind.Failed : null,
                Reason = uncertain ? "An operation requires reconciliation." : expired ? DeferredPastDeadline : null,
                WaitReason = reason ?? launch.WaitReason,
            };
            closed = await RecordDependencyTransitionAsync(context, closed, now.Value, cancellationToken);
            await RecordSupervisorStateAsync(context.Transaction, closed, cancellationToken);
            if (!launch.Metered && launch is { DependencyKey: { } key, DependencyHeld: true })
            {
                await RefundDependencyAsync(context, key, now.Value, cancellationToken);
            }

            if (!expired && !uncertain)
            {
                await PostgresAllocator.ReleaseForExternalRecheckAsync(context.Transaction, claim.Address.Tenant, claim.WorkId,
                    claim.LeaseId, at, cancellationToken);
            }

            await this.StoreClosureAsync(context, launch, closed, 0, cancellationToken);
            await context.ObserveWriteAsync("supervisor-launch-deferred", cancellationToken);
            return closed;
        }, cancellationToken);

    // A deferred start consumed no provider capacity, so its start token goes back to the bucket, never above the burst.
    // The caller holds the dependency lock.
    private static async Task RefundDependencyAsync(WorkflowTransactionContext context, string key, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        if (await context.Documents.LoadAsync<WorkflowDependencyBucket>(key, cancellationToken) is not { } bucket)
        {
            return;
        }

        var tokens = bucket.TokensAt(now) + 1;
        context.Documents.Store(bucket with
        {
            Tokens = tokens > bucket.Quota.Burst ? bucket.Quota.Burst : tokens,
            RefilledAt = now > bucket.RefilledAt ? now : bucket.RefilledAt,
        });
    }

    private async Task<bool> IsRetiredAsync(
        WorkflowTransactionContext context, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken)
    {
        if (launch.Budget != limits.Budget || launch.Phase == SupervisorLaunchPhase.Closed)
        {
            return false;
        }

        var address = launch.Request.Address;
        var work = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId,
            cancellationToken);
        return work is not null && work.WorkId == launch.WorkId && work.VisitGeneration == address.Generation &&
            (work.ActiveGeneration > address.Generation || work.CurrentOutcome is not null);
    }

    private static async Task<WorkflowSupervisorLaunch> RecordDependencyTransitionAsync(WorkflowTransactionContext context, WorkflowSupervisorLaunch launch, DateTimeOffset at, CancellationToken cancellationToken)
    {
        long revision = checked(launch.DependencyRevision + 1);
        var transition = new WorkflowDependencyTransition($"{launch.WorkId:N}/{revision}", launch.WorkId, revision, launch.Number, at,
            launch.Phase, launch.Phase == SupervisorLaunchPhase.Closed && launch.Outcome is null && !launch.Deferred,
            HasRetainedPermit(launch), launch.WaitCount);
        var state = launch.Phase switch
        {
            SupervisorLaunchPhase.Reserved => "running",
            SupervisorLaunchPhase.ExternalWait => "external-wait",
            _ when launch.Deferred && launch.RetryAt.HasValue => "deferred",
            _ when launch.RetryAt.HasValue => "retry-pending",
            _ => "launch-closed",
        };
        await using var command = new NpgsqlCommand("""
            SELECT bifrost_allocation.record_work_history($1, $2, $3, $4, jsonb_build_object(
                'state', $3::text, 'waits', $5::bigint, 'waitReason', $6::text, 'eligible', $7::timestamptz,
                'deadline', $8::timestamptz, 'permit', $9::boolean, 'launch', $10::integer,
                'failureCode', CASE WHEN $11 THEN 'ExecutionFailed' END), $11)
            """, context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(launch.Request.Address.Tenant);
        command.Parameters.AddWithValue(launch.WorkId);
        command.Parameters.AddWithValue(state);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(checked((launch.Request.DurableProgress?.WaitCount ?? 0) + launch.WaitCount));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)launch.WaitReason ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.TimestampTz, (object?)(launch.RetryAt ??
            (launch.Phase == SupervisorLaunchPhase.ExternalWait ? launch.RecheckAt : null)) ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.TimestampTz, (object?)launch.ExternalDeadline ?? DBNull.Value);
        command.Parameters.AddWithValue(transition.PermitHeld);
        command.Parameters.AddWithValue(launch.Number);
        command.Parameters.AddWithValue(launch.Phase == SupervisorLaunchPhase.Closed && launch.Outcome == AllocationOutcomeKind.Failed);
        await command.ExecuteNonQueryAsync(cancellationToken);
        if (context.RecordHistory && launch.Request.SubmittedWork is null)
        {
            var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(launch.Request.Address.InvocationId, cancellationToken);
            if (visit is null || visit.Visit.Intent.Address != launch.Request.Address || visit.Visit.WorkId != launch.WorkId)
            {
                throw new InvalidOperationException("The launch history must belong to its durable visit.");
            }

            var kind = launch.Phase switch
            {
                SupervisorLaunchPhase.Reserved => "WorkerReserved",
                SupervisorLaunchPhase.ExternalWait => "WorkerWaiting",
                SupervisorLaunchPhase.Closed => "WorkerClosed",
                _ => throw new InvalidOperationException("Unknown supervisor launch phase."),
            };
            context.Record(visit.Visit.Intent.Run, kind, visit.Visit.Intent.Node, at, launch.Id, launch.Number,
                launch.Outcome?.ToString() ?? (launch.Phase != SupervisorLaunchPhase.Closed ? null : launch.Deferred ? "Deferred" : "Retired"));
        }

        context.Documents.Insert(transition);
        return launch with { DependencyRevision = revision };
    }

    internal static bool HasRetainedPermit(WorkflowSupervisorLaunch launch) =>
        launch.Phase != SupervisorLaunchPhase.Closed && launch.DependencyHeld && !launch.ReleaseDependencyWhileParked;

    private static async Task RecordSupervisorStateAsync(NpgsqlTransaction transaction, WorkflowSupervisorLaunch launch,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            UPDATE bifrost_allocation.intent SET supervisor_waiting = $3, supervisor_retry_at = $4
            WHERE tenant = $1 AND work_id = $2 AND outcome_kind IS NULL
                AND (supervisor_waiting, supervisor_retry_at) IS DISTINCT FROM ($3, $4)
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(launch.Request.Address.Tenant);
        command.Parameters.AddWithValue(launch.WorkId);
        command.Parameters.AddWithValue(launch.Phase == SupervisorLaunchPhase.ExternalWait);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.TimestampTz, (object?)launch.RetryAt ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private Task StoreClosureAsync(WorkflowTransactionContext context, WorkflowSupervisorLaunch launch, WorkflowSupervisorLaunch closed,
        long actualSpend, CancellationToken cancellationToken)
    {
        if (actualSpend < 0 || actualSpend > launch.Request.SpendLimit)
        {
            throw new InvalidOperationException("The runner's confirmed spend exceeded the immutable launch budget.");
        }

        bool externalWait = launch.Phase == SupervisorLaunchPhase.ExternalWait;
        context.Documents.Store(closed with { DependencyHeld = false });
        return this.ChangeBudgetAsync(context, new BudgetDelta(externalWait ? 0 : -1, -1, externalWait ? -1 : 0,
            actualSpend - launch.Request.SpendLimit), cancellationToken);
    }

    private static async Task<bool> ReserveDependencyAsync(WorkflowTransactionContext context, DurableJobRoute route, DateTimeOffset now, CancellationToken cancellationToken, Guid? existingLaunch = null)
    {
        var key = route.Dependency!;
        var declared = route.DependencyQuota!;
        if (!await DurableDependencyAdministration.TryLockAsync(context.Transaction, key, cancellationToken))
        {
            return false;
        }

        return await DebitAsync(context, key, declared, now, existingLaunch, cancellationToken) is null;
    }

    private static async Task<OperationWait?> DebitAsync(WorkflowTransactionContext context, string key, DurableDependencyQuota declared,
        DateTimeOffset now, Guid? existingLaunch, CancellationToken cancellationToken)
    {
        var bucket = await context.Documents.LoadAsync<WorkflowDependencyBucket>(key, cancellationToken)
            ?? new(key, declared, declared.Burst, now);
        if (!bucket.OperatorAdjusted)
        {
            bucket.RequireQuota(declared);
        }

        var quota = bucket.Quota;
        var tokens = bucket.TokensAt(now);
        if (tokens < 1)
        {
            var seconds = quota.StartsPerSecond < 0.0000001m ? 86400m : (1 - tokens) / quota.StartsPerSecond;
            return new(now.AddTicks((long)decimal.Ceiling(seconds * TimeSpan.TicksPerSecond)), "operation-rate");
        }

        Guid excluded = existingLaunch ?? Guid.Empty;
        var occupied = await context.Documents.Query<WorkflowSupervisorLaunch>().CountAsync(item =>
            item.Id != excluded && item.Phase != SupervisorLaunchPhase.Closed && ((item.DependencyKey == key && item.DependencyHeld &&
                (item.DependencyWakeUntil == null || item.DependencyWakeUntil > now)) ||
                (item.DependencyKey == null && item.Budget == key)), cancellationToken);
        occupied += await context.Documents.Query<WorkflowOperation>().CountAsync(item => item.Resource == key && item.Holding, cancellationToken);
        if (occupied >= quota.MaximumConcurrent)
        {
            return new(now.AddMilliseconds(250), "operation-capacity");
        }

        context.Documents.Store(bucket with { Tokens = tokens - 1, RefilledAt = now > bucket.RefilledAt ? now : bucket.RefilledAt });
        return null;
    }

    // Only TenantProviderPermits, a count of launch documents, needs the pool lock: every counter limit is enforced by the
    // guarded change at the end of the transaction, so no other launch or closure waits on this budget's lock.
    private async Task LockTenantPermitsAsync(WorkflowTransactionContext context, CancellationToken cancellationToken)
    {
        await using var mutex = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 76331))",
            context.Transaction.Connection, context.Transaction);
        mutex.Parameters.AddWithValue(limits.Budget);
        await mutex.ExecuteNonQueryAsync(cancellationToken);
    }

    // Reads the counters without a lock. The read only decides early refusals; the guarded change decides admission.
    private async Task<WorkflowSupervisorBudget> ReadBudgetAsync(WorkflowTransactionContext context, CancellationToken cancellationToken)
    {
        var budget = await context.Documents.LoadAsync<WorkflowSupervisorBudget>(limits.Budget, cancellationToken);
        if (budget is null)
        {
            await this.CreateBudgetAsync(cancellationToken);
            return new WorkflowSupervisorBudget(limits.Budget, limits);
        }

        return budget.Limits.Pinned != limits.Pinned
            ? throw new InvalidOperationException("The shared supervisor budget already has different pinned limits.")
            : budget;
    }

    // The budget document is created once, in its own transaction, so the guarded change always finds its row. A failed
    // insert is accepted only when another supervisor created the document first; anything else is rethrown.
    private async Task CreateBudgetAsync(CancellationToken cancellationToken)
    {
        await using var create = documents.LightweightSession();
        create.Insert(new WorkflowSupervisorBudget(limits.Budget, limits));
        try
        {
            await create.SaveChangesAsync(cancellationToken);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            await using var read = documents.QuerySession();
            if (await read.LoadAsync<WorkflowSupervisorBudget>(limits.Budget, cancellationToken) is null)
            {
                throw;
            }
        }
    }

    private string BudgetTable => $"{documents.Options.DatabaseSchemaName}.mt_doc_workflowsupervisorbudget";

    // Applies the counter change as one statement. A positive change of a counter must stay within its pinned limit,
    // otherwise nothing changes and the caller rolls its transaction back. Decrements are never refused.
    private async Task<bool> ChangeBudgetAsync(WorkflowTransactionContext context, BudgetDelta delta, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            UPDATE {this.BudgetTable} SET data = data || jsonb_build_object(
                    'Cpu', coalesce((data->>'Cpu')::int, 0) + $2, 'Providers', coalesce((data->>'Providers')::int, 0) + $3,
                    'Waits', coalesce((data->>'Waits')::int, 0) + $4, 'Spend', coalesce((data->>'Spend')::bigint, 0) + $5),
                mt_last_modified = transaction_timestamp()
            WHERE id = $1
                AND ($2 <= 0 OR coalesce((data->>'Cpu')::int, 0) + $2 <= $6)
                AND ($3 <= 0 OR coalesce((data->>'Providers')::int, 0) + $3 <= $7)
                AND ($4 <= 0 OR coalesce((data->>'Waits')::int, 0) + $4 <= $8)
                AND ($5 <= 0 OR coalesce((data->>'Spend')::bigint, 0) + $5 <= $9)
            """, context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(limits.Budget);
        command.Parameters.AddWithValue(delta.Cpu);
        command.Parameters.AddWithValue(delta.Providers);
        command.Parameters.AddWithValue(delta.Waits);
        command.Parameters.AddWithValue(delta.Spend);
        command.Parameters.AddWithValue(limits.CpuSlots);
        command.Parameters.AddWithValue(limits.ProviderPermits);
        command.Parameters.AddWithValue(limits.WaitSlots);
        command.Parameters.AddWithValue(limits.SpendLimit);
        if (await command.ExecuteNonQueryAsync(cancellationToken) == 1)
        {
            return true;
        }

        return delta is { Cpu: <= 0, Providers: <= 0, Waits: <= 0, Spend: <= 0 }
            ? throw new InvalidOperationException("The supervisor budget document is missing.")
            : false;
    }

    // Serializes the closers of one launch, so two of them can never both release its reservations.
    private async Task<WorkflowSupervisorLaunch?> LoadLaunchForUpdateAsync(WorkflowTransactionContext context, Guid launchId,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"""
            SELECT 1 FROM {documents.Options.DatabaseSchemaName}.mt_doc_workflowsupervisorlaunch WHERE id = $1 FOR UPDATE
            """, context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(launchId);
        await command.ExecuteScalarAsync(cancellationToken);
        return await context.Documents.LoadAsync<WorkflowSupervisorLaunch>(launchId, cancellationToken);
    }

    private readonly record struct BudgetDelta(int Cpu, int Providers, int Waits, long Spend);

    private sealed class BudgetExhaustedException(WorkflowSupervisorLaunch? last) : Exception
    {
        internal WorkflowSupervisorLaunch? Last { get; } = last;
    }

    internal static RecoveryScope Scope(DispatchAddress address) => new(address.Tenant, address.Scope);

    private static Task<DateTimeOffset?> RenewAsync(
        WorkflowTransactionContext context, SupervisedClaim claim, TimeSpan? duration, CancellationToken cancellationToken) =>
        PostgresAllocator.RenewSupervisedLeaseAsync(context.Transaction, claim.Address, claim.WorkId, claim.LeaseId, duration, cancellationToken);
}
