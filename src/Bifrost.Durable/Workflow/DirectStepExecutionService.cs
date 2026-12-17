// =============================================================================
// <copyright file="DirectStepExecutionService.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Runtime.InteropServices;
using System.Threading.Channels;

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
    private readonly Hosting.DurableWorkerDrain? drain = rootServices.GetService<Hosting.DurableWorkerDrain>();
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

    // Let the executor persist review after cutoff, within the host shutdown budget.
    public async Task StoppingAsync(CancellationToken cancellationToken)
    {
        if (this.drain is not { } retiring) return;
        retiring.BeginDrain();
        while (!this.activeLeases.IsEmpty)
            await Task.Delay(10, cancellationToken);
    }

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
        var activeToken = stoppingToken;
        using var claims = this.drain is null ? null : CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, this.drain.Stopping);
        stoppingToken = claims?.Token ?? stoppingToken;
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
        long docIdleReclaimTicks = Math.Clamp(leaseDuration.Ticks / Math.Max(1L, pollInterval.Ticks * 2), 16L, 100L);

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
                leaseDuration,
                executionTimeout,
                stepExecutor,
                pumpWriter,
                dataSource,
                wakeNotifier,
                activeToken,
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
                () => this.RunDirectHandoffReaderAsync(
                    reader,
                    dataSource,
                    leaseDuration,
                    pollInterval,
                    ReserveSlots,
                    count => ReleaseSlots(count, completed: false),
                    SpawnClaimedVisit,
                    handoffSlotReleased,
                    stoppingToken),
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
                if (kernelService is not null &&
                    idleSweepCounter > 0 &&
                    observedEpoch == lastIdleEpoch &&
                    wakeNotifier is not PostgresWakeNotifier { IsListening: false })
                {
                    bool stillIdle = !await wakeNotifier.WaitForWakeAsync(pool, observedEpoch, pollInterval, stoppingToken);
                    DrainSignal(slotReleased);
                    if (stillIdle)
                    {
                        if (idleSweepCounter % 16 == 0)
                        {
                            await kernelService.SweepPoolAsync(pool, reclaimExpired: true, stoppingToken);
                        }

                        if (idleSweepCounter % docIdleReclaimTicks == 0 && ReserveSlots(1) == 1)
                        {
                            ClaimedStepVisit? idleReclaimed = null;
                            try
                            {
                                idleReclaimed = await this.TryReclaimExpiredVisitAsync(
                                    pool,
                                    dataSource,
                                    pumpScope.ServiceProvider,
                                    leaseDuration,
                                    stoppingToken);
                            }
                            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                            {
                                break;
                            }
                            catch (Exception error)
                            {
                                LogPoolPumpFailure(logger, pool, error);
                            }
                            finally
                            {
                                if (idleReclaimed is null)
                                {
                                    ReleaseSlots(1, completed: false);
                                }
                            }

                            if (idleReclaimed is not null)
                            {
                                idleSweepCounter = 0;
                                SpawnClaimedVisit(idleReclaimed);
                                continue;
                            }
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
                if (kernelService is not null && claimAttempts % ReclaimShareUnderLoad == 0)
                {
                    await kernelService.SweepPoolAsync(pool, reclaimExpired: true, stoppingToken);
                }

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
    /// Eagerly drains committed handoffs from <paramref name="reader"/> into an in-memory queue registered in
    /// <see cref="activeLeases"/> so the batched renewal loop keeps every waiting handoff's allocator lease live until a
    /// worker slot opens.
    /// </summary>
    private async Task RunDirectHandoffReaderAsync(
        ChannelReader<ClaimedStepVisit> reader,
        NpgsqlDataSource dataSource,
        TimeSpan leaseDuration,
        TimeSpan pollInterval,
        Func<int, int> reserveSlots,
        Action<int> releaseUnusedSlots,
        Action<ClaimedStepVisit> spawnClaimedVisit,
        SemaphoreSlim slotReleased,
        CancellationToken stoppingToken)
    {
        bool channelOpen = true;
        Task<bool>? pendingChannelWait = null;
        Task? pendingSlotWait = null;
        var waitingQueue = new Queue<(ClaimedStepVisit Item, ActiveLease Lease, CancellationTokenSource WaitCts)>();
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (pendingChannelWait is { IsCompleted: true })
                {
                    channelOpen = await pendingChannelWait;
                    pendingChannelWait = null;
                }

                if (pendingSlotWait is { IsCompleted: true })
                {
                    await pendingSlotWait;
                    pendingSlotWait = null;
                }

                if (pendingChannelWait is null && channelOpen)
                {
                    while (reader.TryRead(out var incomingClaim))
                    {
                        if (waitingQueue.Count == 0 && reserveSlots(1) == 1)
                        {
                            spawnClaimedVisit(incomingClaim);
                        }
                        else
                        {
                            var waitCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                            long initialTicks = (incomingClaim.LeaseExpiresAt ?? (clock.GetUtcNow() + leaseDuration)).UtcTicks;
                            var waitingLease = new ActiveLease(incomingClaim.AllocatorClaim, waitCts, initialTicks);
                            this.activeLeases[incomingClaim.Claim.WorkId] = waitingLease;
                            waitingQueue.Enqueue((incomingClaim, waitingLease, waitCts));
                        }
                    }
                }

                bool progressed = false;
                while (waitingQueue.TryPeek(out var head))
                {
                    if (head.WaitCts.IsCancellationRequested)
                    {
                        _ = waitingQueue.Dequeue();
                        this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveLease>(head.Item.Claim.WorkId, head.Lease));
                        head.WaitCts.Dispose();
                        stoppingToken.ThrowIfCancellationRequested();
                        progressed = true;
                        continue;
                    }

                    if (reserveSlots(1) != 1)
                    {
                        break;
                    }

                    _ = waitingQueue.Dequeue();
                    this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveLease>(head.Item.Claim.WorkId, head.Lease));
                    long latestTicks = head.Lease.ConfirmedExpiresUtcTicks;
                    bool lostDuringWait = head.WaitCts.IsCancellationRequested && !stoppingToken.IsCancellationRequested;
                    head.WaitCts.Dispose();
                    progressed = true;
                    if (lostDuringWait)
                    {
                        releaseUnusedSlots(1);
                        continue;
                    }

                    var refreshedExpiry = new DateTimeOffset(latestTicks, TimeSpan.Zero);
                    var itemToSpawn = head.Item.LeaseExpiresAt == refreshedExpiry
                        ? head.Item
                        : head.Item with { LeaseExpiresAt = refreshedExpiry };
                    spawnClaimedVisit(itemToSpawn);
                }

                if (progressed)
                {
                    continue;
                }

                if (waitingQueue.Count == 0)
                {
                    if (!channelOpen)
                    {
                        break;
                    }

                    if (pendingChannelWait is null)
                    {
                        ValueTask<bool> readVt = reader.WaitToReadAsync(stoppingToken);
                        if (readVt.IsCompleted)
                        {
                            channelOpen = await readVt;
                            continue;
                        }

                        pendingChannelWait = readVt.AsTask();
                    }

                    channelOpen = await pendingChannelWait;
                    pendingChannelWait = null;
                    continue;
                }

                if (pendingChannelWait is null && channelOpen)
                {
                    ValueTask<bool> readVt = reader.WaitToReadAsync(stoppingToken);
                    if (readVt.IsCompleted)
                    {
                        channelOpen = await readVt;
                        continue;
                    }

                    pendingChannelWait = readVt.AsTask();
                }

                pendingSlotWait ??= slotReleased.WaitAsync(pollInterval, stoppingToken);
                if (pendingChannelWait is not null)
                {
                    _ = await Task.WhenAny(pendingSlotWait, pendingChannelWait);
                }
                else
                {
                    await pendingSlotWait;
                    pendingSlotWait = null;
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            if (pendingChannelWait is not null)
            {
                try
                {
                    _ = await pendingChannelWait;
                }
                catch (OperationCanceledException)
                {
                }
            }

            if (pendingSlotWait is not null)
            {
                try
                {
                    await pendingSlotWait;
                }
                catch (OperationCanceledException)
                {
                }
            }

            while (waitingQueue.TryDequeue(out var leftover))
            {
                this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveLease>(leftover.Item.Claim.WorkId, leftover.Lease));
                if (stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [leftover.Item.AllocatorClaim], CancellationToken.None);
                    }
                    catch (Exception error)
                    {
                        LogShutdownLeaseExpiryFailure(logger, leftover.Item.Claim.WorkId, error);
                    }
                }

                leftover.WaitCts.Dispose();
            }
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
            return new ClaimedStepVisit(new SupervisedClaim(stepAddress, stepWorkId, lease.LeaseId), visit, carrier)
            {
                LeaseExpiresAt = lease.ExpiresAt,
                RefusesReplay = refusesReplay,
            };
        }

        return null;
    }

    private async Task ExecuteAndCompleteVisitAsync(
        string pool,
        ClaimedStepVisit item,
        TimeSpan leaseDuration,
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
        long initialExpiresTicks = (item.LeaseExpiresAt ?? (clock.GetUtcNow() + leaseDuration)).UtcTicks;
        var active = new ActiveLease(allocatorClaim, leaseCts, initialExpiresTicks);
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

            if (leaseCts.IsCancellationRequested)
            {
                stoppingToken.ThrowIfCancellationRequested();
                return;
            }

            if (clock.GetUtcNow().UtcTicks >= active.ConfirmedExpiresUtcTicks)
            {
                DateTimeOffset renewAttemptStart = clock.GetUtcNow();
                var renewedBeforeExecute = await PostgresAllocator.RenewLeaseBatchAsync(dataSource, [allocatorClaim], leaseDuration, stoppingToken);
                if (!renewedBeforeExecute.Contains(allocatorClaim.WorkId))
                {
                    active.Cancel();
                    return;
                }

                active.AdvanceConfirmedExpiry((renewAttemptStart + leaseDuration).UtcTicks);
            }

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

            if (this.drain is { IsAccepting: false })
            {
                await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [allocatorClaim], CancellationToken.None);
                return;
            }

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
            if (stoppingToken.IsCancellationRequested && this.drain is null)
            {
                try
                {
                    await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [allocatorClaim], CancellationToken.None);
                }
                catch (Exception error)
                {
                    LogShutdownLeaseExpiryFailure(logger, claim.WorkId, error);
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

                DateTimeOffset attemptStart = clock.GetUtcNow();
                try
                {
                    var liveSnapshot = new List<ActiveLease>(snapshot.Length);
                    var claims = new List<SupervisedClaim>(snapshot.Length);
                    for (int i = 0; i < snapshot.Length; i++)
                    {
                        var candidate = snapshot[i];
                        if (!candidate.Token.IsCancellationRequested)
                        {
                            liveSnapshot.Add(candidate);
                            claims.Add(candidate.Claim);
                        }
                    }

                    if (claims.Count > 0)
                    {
                        var renewed = await PostgresAllocator.RenewLeaseBatchAsync(dataSource, claims, leaseDuration, stoppingToken);
                        long nextConfirmedTicks = (attemptStart + leaseDuration).UtcTicks;
                        for (int i = 0; i < liveSnapshot.Count; i++)
                        {
                            var active = liveSnapshot[i];
                            if (renewed.Contains(active.Claim.WorkId))
                            {
                                active.AdvanceConfirmedExpiry(nextConfirmedTicks);
                            }
                            else
                            {
                                active.Cancel();
                            }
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

                long nowTicks = clock.GetUtcNow().UtcTicks;
                for (int i = 0; i < snapshot.Length; i++)
                {
                    var active = snapshot[i];
                    if (active.ConfirmedExpiresUtcTicks <= nowTicks)
                    {
                        active.Cancel();
                    }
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

    private sealed class ActiveLease(SupervisedClaim claim, CancellationTokenSource cts, long confirmedExpiresUtcTicks)
    {
        private long confirmedExpiresUtcTicks = confirmedExpiresUtcTicks;

        public SupervisedClaim Claim { get; } = claim;

        public CancellationToken Token => cts.Token;

        public long ConfirmedExpiresUtcTicks => Volatile.Read(ref this.confirmedExpiresUtcTicks);

        public void AdvanceConfirmedExpiry(long expiresUtcTicks)
        {
            while (true)
            {
                long current = Volatile.Read(ref this.confirmedExpiresUtcTicks);
                if (expiresUtcTicks <= current)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref this.confirmedExpiresUtcTicks, expiresUtcTicks, current) == current)
                {
                    return;
                }
            }
        }

        public void Cancel()
        {
            try
            {
                cts.Cancel();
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

    [LoggerMessage(EventId = 1216, Level = LogLevel.Debug, Message = "Direct step lease expiry on shutdown failed for work {WorkId}.")]
    private static partial void LogShutdownLeaseExpiryFailure(ILogger logger, Guid workId, Exception error);
}
