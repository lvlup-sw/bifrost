// =============================================================================
// <copyright file="DirectStepExecutionService.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Runtime.InteropServices;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Claims and executes workflow steps directly through <see cref="IStepExecutor"/> for routes without external work,
/// spend budgets, or dependency quotas, renewing active leases in one batched SQL statement per interval.
/// </summary>
internal sealed partial class DirectStepExecutionService(
    IServiceProvider rootServices,
    IServiceScopeFactory scopes,
    IEnumerable<HostActivationCheck> registrations,
    TimeProvider clock,
    ILogger<DirectStepExecutionService> logger) : BackgroundService, IHostedLifecycleService
{
    /// <summary>One claim attempt in this many tries to reclaim expired work first, so a steady backlog cannot starve it.</summary>
    private const int ReclaimShareUnderLoad = 64;

    /// <summary>The number of expired candidates one reclaim reads. A full page moves the pool's cursor past it.</summary>
    private const int ReclaimPageSize = 8;

    private readonly HostActivationCheck[] roles = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly ConcurrentDictionary<Guid, ActiveLease> activeLeases = new();
    private readonly ConcurrentDictionary<string, Guid> reclaimCursors = new(StringComparer.Ordinal);

    public Task StartingAsync(CancellationToken cancellationToken)
    {
        if (this.roles.Length == 0 || rootServices.GetService<IStepExecutor>() is null)
        {
            return Task.CompletedTask;
        }

        var explicitOptions = rootServices.GetService<StepExecutionOptions>();
        var pollingPolicy = rootServices.GetService<SupervisorPollingPolicy>();
        if (explicitOptions is null && pollingPolicy is null && rootServices.GetService<ManualSupervisionMarker>() is not null)
        {
            return Task.CompletedTask;
        }

        if (rootServices.GetService<DurableDispatchRoutes>() is not { } routes ||
            rootServices.GetService<DirectStepExecutionHub>() is not { } directHub)
        {
            return Task.CompletedTask;
        }

        var graphs = this.roles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        var customLaunchers = rootServices.GetService<IsolatedWorkerLaunchers>();
        bool recoveryEnabled = rootServices.GetService<RecoveryRuntimeSession>() is not null;
        var activations = rootServices.GetService<WorkflowActivationCatalog>();
        string[] pools = routes.DirectPoolsFor(graphs, customLaunchers, recoveryEnabled, activations);
        if (pools.Length == 0)
        {
            return Task.CompletedTask;
        }

        TimeSpan leaseDuration = explicitOptions?.LeaseDuration
            ?? rootServices.GetService<SupervisorLimits>()?.HeartbeatLease
            ?? TimeSpan.FromSeconds(30);
        foreach (string pool in pools)
        {
            directHub.RegisterPool(pool, leaseDuration);
        }

        return Task.CompletedTask;
    }

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (this.roles.Length == 0 || rootServices.GetService<IStepExecutor>() is not { } stepExecutor)
        {
            return;
        }

        var explicitOptions = rootServices.GetService<StepExecutionOptions>();
        var pollingPolicy = rootServices.GetService<SupervisorPollingPolicy>();
        if (explicitOptions is null && pollingPolicy is null && rootServices.GetService<ManualSupervisionMarker>() is not null)
        {
            return;
        }

        var routes = rootServices.GetService<DurableDispatchRoutes>();
        if (routes is null)
        {
            return;
        }

        var graphs = this.roles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        var customLaunchers = rootServices.GetService<IsolatedWorkerLaunchers>();
        bool recoveryEnabled = rootServices.GetService<RecoveryRuntimeSession>() is not null;
        var activations = rootServices.GetService<WorkflowActivationCatalog>();
        string[] pools = routes.DirectPoolsFor(graphs, customLaunchers, recoveryEnabled, activations);
        if (pools.Length == 0)
        {
            return;
        }

        var supervisorLimits = rootServices.GetService<SupervisorLimits>();
        TimeSpan leaseDuration = explicitOptions?.LeaseDuration
            ?? supervisorLimits?.HeartbeatLease
            ?? TimeSpan.FromSeconds(30);
        TimeSpan pollInterval = explicitOptions?.PollInterval
            ?? pollingPolicy?.Interval
            ?? TimeSpan.FromMilliseconds(10);
        TimeSpan executionTimeout = explicitOptions?.ExecutionTimeout
            ?? supervisorLimits?.ExecutionTimeout
            ?? TimeSpan.FromMinutes(5);
        int configuredMaxInFlight = explicitOptions?.MaxInFlight
            ?? pollingPolicy?.MaxOwned
            ?? 128;

        var dataSource = DurableWorkflowRegistration.DataSource(rootServices);
        var wakeNotifier = rootServices.GetService<IPoolWakeNotifier>() ?? PostgresWakeNotifier.SharedFor(dataSource);
        var directHub = rootServices.GetService<DirectStepExecutionHub>();
        await using var listenerScope = wakeNotifier.AcquireScope();

        var tasks = new List<Task>(pools.Length + 1)
        {
            this.RunBatchedLeaseRenewalLoopAsync(dataSource, leaseDuration, stoppingToken),
        };
        foreach (string pool in pools)
        {
            int poolCeiling = routes.GetPoolCeiling(pool) ?? configuredMaxInFlight;
            int maxPoolInFlight = Math.Max(1, Math.Min(configuredMaxInFlight, poolCeiling));
            tasks.Add(this.RunPoolPumpAsync(
                pool,
                maxPoolInFlight,
                leaseDuration,
                pollInterval,
                executionTimeout,
                stepExecutor,
                dataSource,
                wakeNotifier,
                directHub,
                stoppingToken));
        }

        await Task.WhenAll(tasks);
    }

    /// <remarks>
    /// After an empty poll, leave room for committed handoffs while probing for queued work and expired leases.
    /// Returning an unused reservation wakes the handoff reader only. Waking the pump itself would make an
    /// empty poll immediately reacquire the slots and starve that reader.
    /// </remarks>
    private async Task RunPoolPumpAsync(
        string pool,
        int maxInFlight,
        TimeSpan leaseDuration,
        TimeSpan pollInterval,
        TimeSpan executionTimeout,
        IStepExecutor stepExecutor,
        NpgsqlDataSource dataSource,
        IPoolWakeNotifier wakeNotifier,
        DirectStepExecutionHub? directHub,
        CancellationToken stoppingToken)
    {
        await using var pumpScope = scopes.CreateAsyncScope();
        var pumpDispatcher = pumpScope.ServiceProvider.GetRequiredService<DurableDispatcher>();
        var pumpWriter = pumpScope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();
        var kernelService = rootServices.GetService<EmbeddedWorkflowKernelService>();
        var slotTracker = directHub?.GetOrCreateSlotTracker(pool, maxInFlight) ?? new DirectPoolSlotTracker(maxInFlight);
        using var slotReleased = new SemaphoreSlim(0);
        using var handoffSlotReleased = new SemaphoreSlim(0);
        var runningTasks = new ConcurrentDictionary<Guid, Task>();
        long idleSweepCounter = 0;
        long claimAttempts = 0;
        long lastIdleEpoch = -1;

        int refillBatchFloor = Math.Max(1, Math.Min(32, maxInFlight / 4));
        TimeSpan refillCoalesceWait = TimeSpan.FromMilliseconds(1);

        int ReserveSlots(int wanted) => slotTracker.TryReserve(wanted);

        void ReleaseSlots(int count, bool completed)
        {
            if (count <= 0)
            {
                return;
            }

            slotTracker.Release(count);
            if (completed)
            {
                slotReleased.Release();
            }

            handoffSlotReleased.Release();
        }

        void SpawnClaimedVisit(ClaimedStepVisit item)
        {
            Guid workId = item.Claim.WorkId;
            Task task = this.ExecuteAndCompleteVisitAsync(
                pool,
                item,
                executionTimeout,
                stepExecutor,
                pumpWriter,
                dataSource,
                wakeNotifier,
                stoppingToken,
                () => ReleaseSlots(1, completed: true));
            runningTasks[workId] = task;
            _ = task.ContinueWith(
                finished => runningTasks.TryRemove(new KeyValuePair<Guid, Task>(workId, finished)),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        Task directReaderTask = Task.CompletedTask;
        if (directHub is not null)
        {
            var reader = directHub.RegisterPool(pool, leaseDuration);
            directReaderTask = Task.Run(
                async () =>
                {
                    try
                    {
                        await foreach (var directClaim in reader.ReadAllAsync(stoppingToken))
                        {
                            if (await this.WaitForHandoffSlotAsync(directClaim, ReserveSlots, handoffSlotReleased, pollInterval, stoppingToken))
                            {
                                SpawnClaimedVisit(directClaim);
                            }
                        }
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                    }
                },
                CancellationToken.None);
        }

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                int currentInFlight = slotTracker.InFlight;
                int room = slotTracker.AvailableSlots;
                if (room <= 0)
                {
                    await Task.WhenAny(
                        slotReleased.WaitAsync(pollInterval, stoppingToken),
                        slotTracker.WaitForReleaseAsync(pollInterval, stoppingToken));
                    DrainSignal(slotReleased);
                    continue;
                }

                if (currentInFlight > 0 && room < refillBatchFloor)
                {
                    await Task.Delay(refillCoalesceWait, stoppingToken);
                    DrainSignal(slotReleased);
                    room = slotTracker.AvailableSlots;
                    if (room <= 0)
                    {
                        continue;
                    }
                }

                long observedEpoch = wakeNotifier.ReadEpoch(pool);
                if (kernelService is not null && idleSweepCounter > 0 && observedEpoch == lastIdleEpoch)
                {
                    bool stillIdle = !await wakeNotifier.WaitForWakeAsync(pool, observedEpoch, pollInterval, stoppingToken);
                    DrainSignal(slotReleased);
                    if (stillIdle)
                    {
                        if (idleSweepCounter % 16 == 0)
                        {
                            await kernelService.SweepPoolAsync(pool, reclaimExpired: true, stoppingToken);
                        }

                        idleSweepCounter++;
                        continue;
                    }

                    observedEpoch = wakeNotifier.ReadEpoch(pool);
                }

                int wanted = directHub is not null && idleSweepCounter > 0 ? (room + 1) / 2 : room;
                int reserved = ReserveSlots(Math.Min(wanted, 128));
                if (reserved == 0)
                {
                    continue;
                }

                IReadOnlyList<ClaimedStepVisit> claimed = [];
                try
                {
                    claimed = await this.ClaimVisitsAsync(
                        pool,
                        dataSource,
                        pumpDispatcher,
                        pumpScope.ServiceProvider,
                        leaseDuration,
                        reserved,
                        idleSweepCounter,
                        ++claimAttempts,
                        stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception error)
                {
                    LogPoolPumpFailure(logger, pool, error);
                    await Task.Delay(pollInterval, stoppingToken);
                    continue;
                }
                finally
                {
                    ReleaseSlots(reserved - claimed.Count, completed: false);
                }

                if (claimed.Count == 0)
                {
                    lastIdleEpoch = observedEpoch;
                    if (kernelService is not null && (idleSweepCounter == 0 || idleSweepCounter % 16 == 0))
                    {
                        await kernelService.SweepPoolAsync(pool, reclaimExpired: true, stoppingToken);
                    }

                    idleSweepCounter++;
                    if (slotTracker.InFlight > 0 && slotReleased.CurrentCount > 0)
                    {
                        DrainSignal(slotReleased);
                        continue;
                    }

                    bool woken = await wakeNotifier.WaitForWakeAsync(pool, observedEpoch, pollInterval, stoppingToken);
                    DrainSignal(slotReleased);
                    if (kernelService is not null && woken)
                    {
                        await kernelService.SweepPoolAsync(pool, reclaimExpired: false, stoppingToken);
                    }

                    continue;
                }

                idleSweepCounter = 0;
                foreach (var item in claimed)
                {
                    SpawnClaimedVisit(item);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            directHub?.UnregisterPool(pool);
            await directReaderTask;
            var remaining = runningTasks.Values.ToArray();
            if (remaining.Length > 0)
            {
                try
                {
                    await Task.WhenAll(remaining);
                }
                catch (OperationCanceledException)
                {
                }
            }
        }
    }

    /// <summary>
    /// Holds a committed handoff until the pool has a free slot. The renewal loop keeps the lease live while the claim waits.
    /// Returns false when the lease is lost or the host stops before a slot is free.
    /// </summary>
    private async Task<bool> WaitForHandoffSlotAsync(
        ClaimedStepVisit item,
        Func<int, int> reserveSlots,
        SemaphoreSlim slotReleased,
        TimeSpan pollInterval,
        CancellationToken stoppingToken)
    {
        if (reserveSlots(1) == 1)
        {
            return true;
        }

        using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var waiting = new ActiveLease(item.Claim, waitCts);
        this.activeLeases[item.Claim.WorkId] = waiting;
        try
        {
            while (!waitCts.IsCancellationRequested)
            {
                if (reserveSlots(1) == 1)
                {
                    return true;
                }

                try
                {
                    await slotReleased.WaitAsync(pollInterval, waitCts.Token);
                }
                catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
                {
                    return false;
                }
            }

            stoppingToken.ThrowIfCancellationRequested();
            return false;
        }
        finally
        {
            this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveLease>(item.Claim.WorkId, waiting));
        }
    }

    private async Task<IReadOnlyList<ClaimedStepVisit>> ClaimVisitsAsync(
        string pool,
        NpgsqlDataSource dataSource,
        DurableDispatcher dispatcher,
        IServiceProvider scopedServices,
        TimeSpan leaseDuration,
        int wanted,
        long idleSweepCounter,
        long claimAttempt,
        CancellationToken cancellationToken)
    {
        if (claimAttempt % ReclaimShareUnderLoad == 0)
        {
            var reclaimedUnderLoad = await this.TryReclaimExpiredVisitAsync(pool, dataSource, scopedServices, leaseDuration, cancellationToken);
            if (reclaimedUnderLoad is not null)
            {
                return [reclaimedUnderLoad];
            }
        }

        var batch = await dispatcher.GrantBatchAndClaimVisitsAsync(pool, this.roles, leaseDuration, wanted, cancellationToken);
        if (batch is { Count: > 0 })
        {
            return batch;
        }

        if (batch is null)
        {
            var single = await dispatcher.GrantAndClaimVisitAsync(pool, this.roles, leaseDuration, cancellationToken);
            if (single is not null)
            {
                return [single];
            }
        }

        if (idleSweepCounter == 0 || idleSweepCounter % 16 == 0)
        {
            var reclaimed = await this.TryReclaimExpiredVisitAsync(pool, dataSource, scopedServices, leaseDuration, cancellationToken);
            if (reclaimed is not null)
            {
                return [reclaimed];
            }
        }

        return [];
    }

    /// <remarks>Resume at the cursor even when the first visit is stored. A settled run only needs its carrier released.</remarks>
    private async Task<ClaimedStepVisit?> TryReclaimExpiredVisitAsync(
        string pool,
        NpgsqlDataSource dataSource,
        IServiceProvider scopedServices,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        Guid after = this.reclaimCursors.TryGetValue(pool, out var cursor) ? cursor : Guid.Empty;
        var candidates = await PostgresAllocator.ReadSupervisionCandidatesAsync(tx, [pool], after, ReclaimPageSize, cancellationToken);
        if (candidates.Count == 0)
        {
            this.reclaimCursors.TryRemove(pool, out _);
            return null;
        }

        if (candidates.Count < ReclaimPageSize)
        {
            this.reclaimCursors.TryRemove(pool, out _);
        }
        else
        {
            this.reclaimCursors[pool] = candidates[^1].WorkId;
        }

        var allocator = scopedServices.GetRequiredService<PostgresAllocator>();
        var documents = scopedServices.GetRequiredService<Marten.IDocumentStore>();
        var activations = scopedServices.GetService<WorkflowActivationCatalog>();
        var routes = scopedServices.GetService<DurableDispatchRoutes>();
        await using var query = documents.QuerySession();
        foreach (var candidate in candidates)
        {
            var visit = await query.LoadAsync<WorkflowVisitDocument>(candidate.Address.InvocationId, cancellationToken);
            var (reconstructed, carrier, runSettled) = await WorkflowActivationStore.TryReconstructDirectVisitAsync(
                dataSource,
                tx,
                query,
                documents.Options.DatabaseSchemaName,
                candidate.Address,
                candidate.WorkId,
                activations,
                routes,
                cancellationToken,
                carrierOnly: visit is not null);
            if (visit is null || carrier is not null)
            {
                visit = reconstructed;
            }
            else if (visit.Visit.WorkId is null && visit.PendingReserved)
            {
                visit = visit with
                {
                    Visit = visit.Visit with { Phase = DispatchPhase.AwaitingOutcome, WorkId = candidate.WorkId },
                    WakeAt = null,
                    WakeToken = null,
                    CapacityRetry = false,
                };
            }

            if (runSettled)
            {
                var settledLease = await allocator.ClaimAsync(tx, candidate.Address.Tenant, candidate.WorkId, leaseDuration, cancellationToken);
                if (settledLease is null)
                {
                    continue;
                }

                await PostgresAllocator.CompleteLeaseBatchAsync(
                    tx,
                    [new CompleteLeaseBatchEntry(candidate.Address, candidate.WorkId, settledLease.LeaseId, AllocationOutcomeKind.Superseded, null, "RunSettled")],
                    cancellationToken);
                await tx.CommitAsync(cancellationToken);
                return null;
            }

            var stepAddress = carrier is null ? candidate.Address : candidate.Address with { InvocationId = visit?.Id ?? Guid.Empty };
            if (visit is null || visit.Visit.Intent.Address != stepAddress || visit.Visit.WorkId is not { } stepWorkId
                || (carrier is null && stepWorkId != candidate.WorkId)
                || !DurableDispatcher.CanDispatch(this.roles, visit))
            {
                continue;
            }

            var lease = await allocator.ClaimAsync(tx, candidate.Address.Tenant, candidate.WorkId, leaseDuration, cancellationToken);
            if (lease is null)
            {
                continue;
            }

            var reclaimed = new SupervisedClaim(candidate.Address, candidate.WorkId, lease.LeaseId);
            bool refusesReplay = visit.Submission is { ReplayExpiredClaims: false } &&
                await SupervisorStore.HasExpiredGrantAsync(tx, reclaimed, cancellationToken);
            await tx.CommitAsync(cancellationToken);
            return new ClaimedStepVisit(new SupervisedClaim(stepAddress, stepWorkId, lease.LeaseId), visit, carrier) { RefusesReplay = refusesReplay };
        }

        return null;
    }

    private async Task ExecuteAndCompleteVisitAsync(
        string pool,
        ClaimedStepVisit item,
        TimeSpan defaultExecutionTimeout,
        IStepExecutor stepExecutor,
        DurableOutcomeWriter writer,
        NpgsqlDataSource dataSource,
        IPoolWakeNotifier wakeNotifier,
        CancellationToken stoppingToken,
        Action onFinished)
    {
        var claim = item.Claim;
        var allocatorClaim = item.AllocatorClaim;
        using var leaseCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var active = new ActiveLease(allocatorClaim, leaseCts);
        this.activeLeases[claim.WorkId] = active;
        try
        {
            var visit = item.Document;
            var intent = visit.Visit.Intent;
            if (intent.Run.ActivationId is not { } activationId || intent.Executable is not { } executable || intent.Job != executable.Job)
            {
                await writer.CompleteClaimedVisitAsync(
                    item,
                    new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "MissingPinnedActivationOrExecutable"),
                    result: null,
                    stoppingToken);
                wakeNotifier.PulseLocal(pool);
                return;
            }

            if (item.RefusesReplay)
            {
                await writer.CompleteClaimedVisitAsync(
                    item,
                    new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "uncertain-effect"),
                    result: null,
                    stoppingToken);
                wakeNotifier.PulseLocal(pool);
                return;
            }

            var now = clock.GetUtcNow();
            if (visit.ExternalDeadline is { } externalDeadline && now >= externalDeadline)
            {
                await writer.CompleteClaimedVisitAsync(
                    item,
                    new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"),
                    result: null,
                    stoppingToken);
                wakeNotifier.PulseLocal(pool);
                return;
            }

            var executionDeadline = now.Add(intent.ExecutionTimeout ?? defaultExecutionTimeout);
            if (visit.ExternalDeadline is { } cap && executionDeadline > cap)
            {
                executionDeadline = cap;
            }

            DurableSubmittedWork? submitted = visit.Origin is { } origin
                ? new DurableSubmittedWork(
                    claim.Address.Tenant,
                    visit.FairnessKey,
                    visit.RerunDecisionId?.ToString("N") ?? origin.Key.DeliveryKey,
                    executable.Handler,
                    executable.Job.Version,
                    visit.Route.AllocationClass,
                    visit.Submission?.Deadline ?? (origin.Schedule is not null ? intent.AdmissionDeadline : null),
                    visit.Submission?.NotBefore,
                    visit.Route.Dependency,
                    intent.AuthoredRetry?.MaxAttempts ?? 1,
                    visit.Submission?.ReplayExpiredClaims ?? true,
                    visit.ExternalWork?.Lifetime,
                    visit.ExternalWork?.RetainDependencyPermit ?? false)
                {
                    RerunDecisionId = visit.RerunDecisionId,
                    ScheduleKey = visit.RerunDecisionId is null ? origin.Schedule?.Key : null,
                    FinalizeOnFull = visit.RerunDecisionId is null && origin.Schedule?.RejectOnFull == true,
                }
                : null;

            ReadOnlyMemory<byte> inputBytes = ImmutableCollectionsMarshal.AsArray(intent.InputBytes);
            var request = new StepExecutionRequest
            {
                Address = claim.Address,
                WorkId = claim.WorkId,
                LeaseId = claim.LeaseId,
                AttemptId = Guid.CreateVersion7(),
                EffectId = visit.InheritedEffectId ?? claim.WorkId,
                ActivationId = activationId,
                GraphDigest = intent.Run.GraphDigest,
                Executable = executable,
                OperationKey = intent.OperationKey,
                InputSchema = intent.InputSchema,
                InputUtf8 = inputBytes,
                ResultSchema = intent.ResultSchema,
                ExecutionDeadline = executionDeadline,
                SubmittedWork = submitted,
            };

            StepExecutionOutcome stepOutcome = await stepExecutor.ExecuteAsync(request, leaseCts.Token);
            if (stepOutcome.YieldRecheckAt is { } deferredAt && visit.ExternalDeadline is { } yieldDeadline && deferredAt >= yieldDeadline)
            {
                await writer.CompleteClaimedVisitAsync(
                    item,
                    new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: SupervisorStore.DeferredPastDeadline),
                    result: null,
                    stoppingToken);
                wakeNotifier.PulseLocal(pool);
                return;
            }

            if (stepOutcome.YieldRecheckAt is { } recheckAt)
            {
                await ReleaseForRecheckAsync(dataSource, allocatorClaim, recheckAt, stoppingToken);
                wakeNotifier.PulseLocal(pool);
                return;
            }

            await writer.CompleteClaimedVisitAsync(item, stepOutcome.Outcome, stepOutcome.Result, stoppingToken);
        }
        catch (OperationCanceledException) when (leaseCts.IsCancellationRequested)
        {
            if (stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [allocatorClaim], CancellationToken.None);
                }
                catch
                {
                }
            }
        }
        catch (Exception error) when (!stoppingToken.IsCancellationRequested)
        {
            LogStepCompletionFailure(logger, claim.WorkId, error);
        }
        finally
        {
            this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveLease>(claim.WorkId, active));
            onFinished();
        }
    }

    private static async Task ReleaseForRecheckAsync(
        NpgsqlDataSource dataSource,
        SupervisedClaim claim,
        DateTimeOffset recheckAt,
        CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await PostgresAllocator.ReleaseForExternalRecheckAsync(tx, claim.Address.Tenant, claim.WorkId, claim.LeaseId, recheckAt, cancellationToken);
        await tx.CommitAsync(cancellationToken);
    }

    private async Task RunBatchedLeaseRenewalLoopAsync(
        NpgsqlDataSource dataSource,
        TimeSpan leaseDuration,
        CancellationToken stoppingToken)
    {
        TimeSpan interval = TimeSpan.FromTicks(Math.Max(TimeSpan.FromMilliseconds(10).Ticks, leaseDuration.Ticks / 3));
        using var timer = new PeriodicTimer(interval, clock);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var snapshot = this.activeLeases.Values.ToArray();
                if (snapshot.Length == 0)
                {
                    continue;
                }

                try
                {
                    var claims = new SupervisedClaim[snapshot.Length];
                    for (int i = 0; i < snapshot.Length; i++)
                    {
                        claims[i] = snapshot[i].Claim;
                    }

                    var renewed = await PostgresAllocator.RenewLeaseBatchAsync(dataSource, claims, leaseDuration, stoppingToken);
                    foreach (var active in snapshot)
                    {
                        if (!renewed.Contains(active.Claim.WorkId))
                        {
                            active.Cancel();
                        }
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error)
                {
                    LogLeaseRenewalFailure(logger, error);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private static void DrainSignal(SemaphoreSlim signal)
    {
        while (signal.CurrentCount > 0 && signal.Wait(0))
        {
        }
    }

    private sealed record ActiveLease(SupervisedClaim Claim, CancellationTokenSource Cts)
    {
        public void Cancel()
        {
            try
            {
                Cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    [LoggerMessage(EventId = 1212, Level = LogLevel.Warning, Message = "Direct step pump for pool {Pool} hit a transient failure.")]
    private static partial void LogPoolPumpFailure(ILogger logger, string pool, Exception error);

    [LoggerMessage(EventId = 1213, Level = LogLevel.Error, Message = "Direct step execution or outcome write failed for work {WorkId}.")]
    private static partial void LogStepCompletionFailure(ILogger logger, Guid workId, Exception error);

    [LoggerMessage(EventId = 1214, Level = LogLevel.Warning, Message = "Batched direct step lease renewal failed.")]
    private static partial void LogLeaseRenewalFailure(ILogger logger, Exception error);
}
