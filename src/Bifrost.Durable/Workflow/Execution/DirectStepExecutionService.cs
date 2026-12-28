// =============================================================================
// <copyright file="DirectStepExecutionService.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Threading.Channels;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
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

    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        if (this.roles.Length == 0 || rootServices.GetService<IStepExecutor>() is null)
        {
            return;
        }

        var explicitOptions = rootServices.GetService<StepExecutionOptions>();
        var pollingPolicy = rootServices.GetService<SupervisorPollingPolicy>();
        if (explicitOptions is null && pollingPolicy is null && rootServices.GetService<ManualSupervisionMarker>() is not null)
        {
            return;
        }

        if (rootServices.GetService<DurableDispatchRoutes>() is not { } routes ||
            rootServices.GetService<DirectStepExecutionHub>() is not { } directHub)
        {
            return;
        }

        var graphs = this.roles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        var customLaunchers = rootServices.GetService<IsolatedWorkerLaunchers>();
        bool recoveryEnabled = rootServices.GetService<RecoveryRuntimeSession>() is not null;
        var activations = rootServices.GetService<WorkflowActivationCatalog>();
        bool customEffectReconciler = await DurableDispatchRoutes.HasCustomWorkerEffectReconcilerAsync(rootServices);
        bool kernelTimedRetries = DurableDispatchRoutes.IsKernelTimedRetriesEnabled(rootServices);
        string[] pools = routes.DirectPoolsFor(graphs, customLaunchers, recoveryEnabled, activations, customEffectReconciler, kernelTimedRetries);
        if (pools.Length == 0)
        {
            return;
        }

        TimeSpan leaseDuration = explicitOptions?.LeaseDuration
            ?? rootServices.GetService<SupervisorLimits>()?.HeartbeatLease
            ?? TimeSpan.FromSeconds(30);
        foreach (string pool in pools)
        {
            directHub.RegisterPool(pool, leaseDuration);
        }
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
        bool customEffectReconciler = await DurableDispatchRoutes.HasCustomWorkerEffectReconcilerAsync(rootServices);
        bool kernelTimedRetries = DurableDispatchRoutes.IsKernelTimedRetriesEnabled(rootServices);
        string[] pools = routes.DirectPoolsFor(graphs, customLaunchers, recoveryEnabled, activations, customEffectReconciler, kernelTimedRetries);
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
        var wakeNotifier = rootServices.GetService<IPoolWakeNotifier>() ?? PostgresWakeNotifier.Shared(dataSource).Notifier;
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
        long reclaimSweepIntervalTicks = (long)(Math.Clamp(leaseDuration.TotalSeconds * 0.25, 0.05, 2.0) * System.Diagnostics.Stopwatch.Frequency);
        long nextKernelReclaimSweepTicks = 0;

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
                if (await WaitForCapacityAsync(pollInterval, stoppingToken, slotTracker, slotReleased, room))
                {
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
                        long nowSweepTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                        if (nowSweepTicks >= nextKernelReclaimSweepTicks)
                        {
                            nextKernelReclaimSweepTicks = nowSweepTicks + reclaimSweepIntervalTicks;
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

                    if (kernelService is not null)
                    {
                        await kernelService.SweepPoolAsync(pool, reclaimExpired: false, stoppingToken, checkTimedHorizon: true);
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
                    long nowSweepTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                    if (kernelService is not null && nowSweepTicks >= nextKernelReclaimSweepTicks)
                    {
                        nextKernelReclaimSweepTicks = nowSweepTicks + reclaimSweepIntervalTicks;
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
                        await kernelService.SweepPoolAsync(pool, reclaimExpired: false, stoppingToken, checkTimedHorizon: true);
                    }

                    continue;
                }

                idleSweepCounter = 0;
                await SweepExpiredClaimsAsync(pool, stoppingToken, kernelService, claimAttempts);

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
            await ReleaseResourcesAsync(pool, directHub, runningTasks, directReaderTask);
        }

        static async ValueTask ReleaseResourcesAsync(
            string pool,
            DirectStepExecutionHub? directHub,
            ConcurrentDictionary<Guid, Task> runningTasks,
            Task directReaderTask)
        {
            directHub?.UnregisterPool(pool);
            await directReaderTask;
            var remaining = runningTasks.Values.ToArray();
            if (!(remaining.Length > 0))
            {
                return;
            }

            try
            {
                await Task.WhenAll(remaining);
            }
            catch (OperationCanceledException)
            {
            }
        }

        static async ValueTask SweepExpiredClaimsAsync(
            string pool,
            CancellationToken stoppingToken,
            EmbeddedWorkflowKernelService? kernelService,
            long claimAttempts)
        {
            if (kernelService is not null && claimAttempts % ReclaimShareUnderLoad == 0)
            {
                await kernelService.SweepPoolAsync(pool, reclaimExpired: true, stoppingToken);
            }
        }

        static async ValueTask<bool> WaitForCapacityAsync(
            TimeSpan pollInterval,
            CancellationToken stoppingToken,
            DirectPoolSlotTracker slotTracker,
            SemaphoreSlim slotReleased,
            int room)
        {
            if (!(room <= 0))
            {
                return false;
            }

            await Task.WhenAny(
                slotReleased.WaitAsync(pollInterval, stoppingToken),
                slotTracker.WaitForReleaseAsync(pollInterval, stoppingToken));
            DrainSignal(slotReleased);
            return true;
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
                StartWaitingVisits(reserveSlots, releaseUnusedSlots, spawnClaimedVisit, stoppingToken, waitingQueue, ref progressed);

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
            await ReleaseResourcesAsync(dataSource, stoppingToken, pendingChannelWait, pendingSlotWait, waitingQueue, logger);
        }

        async ValueTask ReleaseResourcesAsync(
            NpgsqlDataSource dataSource,
            CancellationToken stoppingToken,
            Task<bool>? pendingChannelWait,
            Task? pendingSlotWait,
            Queue<(ClaimedStepVisit Item, ActiveLease Lease, CancellationTokenSource WaitCts)> waitingQueue,
            ILogger<DirectStepExecutionService> logger)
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
                    await ProcessPostgresAllocatorAsync(dataSource, leftover, logger);
                }

                leftover.WaitCts.Dispose();
            }

            static async ValueTask ProcessPostgresAllocatorAsync(
                NpgsqlDataSource dataSource,
                (ClaimedStepVisit Item, ActiveLease Lease, CancellationTokenSource WaitCts) leftover,
                ILogger<DirectStepExecutionService> logger)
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
        }

        void StartWaitingVisits(
            Func<int, int> reserveSlots,
            Action<int> releaseUnusedSlots,
            Action<ClaimedStepVisit> spawnClaimedVisit,
            CancellationToken stoppingToken,
            Queue<(ClaimedStepVisit Item, ActiveLease Lease, CancellationTokenSource WaitCts)> waitingQueue,
            ref bool progressed)
        {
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
        using var maintenance = this.drain?.TryBeginMaintenance();
        if (this.drain is not null && (maintenance is null || !this.drain.IsAccepting)) return [];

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
        using var maintenance = this.drain?.TryBeginMaintenance();
        if (this.drain is not null && (maintenance is null || !this.drain.IsAccepting)) return null;

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        Guid after = this.reclaimCursors.TryGetValue(pool, out var cursor) ? cursor : Guid.Empty;
        var candidates = await PostgresAllocator.ReadSupervisionCandidatesAsync(tx, [pool], after, ReclaimPageSize, cancellationToken);
        if (candidates.Count == 0)
        {
            if (after != Guid.Empty)
            {
                this.reclaimCursors.TryRemove(KeyValuePair.Create(pool, after));
            }

            return null;
        }

        if (candidates.Count < ReclaimPageSize)
        {
            if (after != Guid.Empty)
            {
                this.reclaimCursors.TryRemove(KeyValuePair.Create(pool, after));
            }
        }
        else
        {
            this.reclaimCursors[pool] = candidates[^1].WorkId;
        }

        var allocator = scopedServices.GetRequiredService<PostgresAllocator>();
        var documents = scopedServices.GetRequiredService<VisitAndResultStore>();
        await using var query = documents.QuerySession(tx);
        foreach (var candidate in candidates)
        {
            var visit = await query.LoadAsync<WorkflowVisitDocument>(candidate.Address.InvocationId, cancellationToken);
            if (visit is not null && visit.Visit.WorkId is null && visit.PendingReserved)
            {
                visit = visit with
                {
                    Visit = visit.Visit with { Phase = DispatchPhase.AwaitingOutcome, WorkId = candidate.WorkId },
                    WakeAt = null,
                    WakeToken = null,
                    CapacityRetry = false,
                };
            }

            if (visit is null || visit.Visit.Intent.Address != candidate.Address || visit.Visit.WorkId != candidate.WorkId
                || !DurableDispatcher.CanDispatch(this.roles, visit))
            {
                continue;
            }

            if (await HasPendingRetryMarkAsync(tx, candidate.Address.Tenant, candidate.WorkId, cancellationToken))
            {
                if (!await PostgresAllocator.DueRetryHasPlaceAsync(
                    tx,
                    pool,
                    candidate.Address.Tenant,
                    candidate.WorkId,
                    visit.FairnessKey,
                    visit.Route.Limits,
                    cancellationToken))
                {
                    continue;
                }

                await ClearRetryMarkAsync(tx, candidate.Address.Tenant, candidate.WorkId, cancellationToken);
            }

            var lease = await allocator.ClaimAsync(tx, candidate.Address.Tenant, candidate.WorkId, leaseDuration, cancellationToken);
            if (lease is null)
            {
                continue;
            }

            var reclaimed = new SupervisedClaim(candidate.Address, candidate.WorkId, lease.LeaseId);
            bool refusesReplay = visit.Submission is { ReplayExpiredClaims: false } &&
                await SupervisorStore.HasExpiredGrantAsync(tx, reclaimed, cancellationToken);
            int reclaimedAttempt = await AdvanceReclaimedAttemptAsync(
                tx,
                candidate.Address.Tenant,
                candidate.WorkId,
                cancellationToken);
            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
            return new ClaimedStepVisit(reclaimed, visit)
            {
                LeaseExpiresAt = lease.ExpiresAt,
                RefusesReplay = refusesReplay,
                Attempt = reclaimedAttempt,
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
            using var activity = this.drain?.TryBeginActivity();
            if (this.drain is not null && activity is null)
            {
                await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [allocatorClaim], CancellationToken.None);
                return;
            }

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
                if (CancelIfLeaseLost(allocatorClaim, active, renewedBeforeExecute))
                {
                    return;
                }

                active.AdvanceConfirmedExpiry((renewAttemptStart + leaseDuration).UtcTicks);
            }

            var effectPlan = rootServices.GetService<IWorkerEffectPlan>();
            bool enforceEffectPlan = effectPlan is not null && !await DurableDispatchRoutes.HasCustomWorkerEffectReconcilerAsync(rootServices);
            int maxAttempts = Math.Max(1, intent.AuthoredRetry?.MaxAttempts ?? 1);
            int currentAttempt = Math.Max(1, item.Attempt);
            Guid effectId = visit.InheritedEffectId ?? claim.WorkId;
            ReadOnlyMemory<byte> inputBytes = ImmutableCollectionsMarshal.AsArray(intent.InputBytes);

            if (maxAttempts > 1 && currentAttempt > maxAttempts)
            {
                var exhaustedOutcome = enforceEffectPlan && !IsDirectEffectFree(
                    effectPlan!,
                    claim.Address,
                    claim.WorkId,
                    effectId,
                    activationId,
                    executable,
                    intent.OperationKey,
                    intent.InputSchema,
                    inputBytes,
                    intent.ResultSchema,
                    executionDeadline,
                    submitted)
                    ? new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "Isolated worker effect requires reconciliation.")
                    : new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "Isolated worker stopped before producing a successful result.");
                await writer.CompleteClaimedVisitAsync(item, exhaustedOutcome, result: null, stoppingToken);
                wakeNotifier.PulseLocal(pool);
                return;
            }

            StepExecutionOutcome stepOutcome;
            while (true)
            {
                now = clock.GetUtcNow();
                executionDeadline = now.Add(intent.ExecutionTimeout ?? defaultExecutionTimeout);
                UpdateExecutionDeadline(visit, ref executionDeadline);

                if (visit.ExternalDeadline is { } elapsedCap && now >= elapsedCap)
                {
                    stepOutcome = ElapsedDeadline();
                    break;
                }

                var request = new StepExecutionRequest
                {
                    AttemptNumber = currentAttempt,
                    Address = claim.Address,
                    WorkId = claim.WorkId,
                    LeaseId = claim.LeaseId,
                    AttemptId = Guid.CreateVersion7(),
                    EffectId = effectId,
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

                if (await ProcessPostgresAllocatorAsync(dataSource, allocatorClaim))
                {
                    return;
                }

                if (leaseCts.IsCancellationRequested || clock.GetUtcNow().UtcTicks >= active.ConfirmedExpiresUtcTicks)
                {
                    return;
                }

                stepOutcome = await stepExecutor.ExecuteAsync(request, leaseCts.Token);
                if (stepOutcome.YieldRecheckAt is not null)
                {
                    break;
                }

                if (RequireReviewAfterEffectFailure(submitted, effectPlan, enforceEffectPlan, inputBytes, ref stepOutcome, request))
                {
                    break;
                }

                if (stepOutcome.Outcome.Kind != AllocationOutcomeKind.Failed ||
                    stepOutcome.IsFinalFailure ||
                    currentAttempt >= maxAttempts ||
                    (visit.ExternalDeadline is { } retryCap && clock.GetUtcNow() >= retryCap))
                {
                    break;
                }

                if (await TryParkForRetryAsync(pool, dataSource, wakeNotifier, stoppingToken, allocatorClaim, active, intent))
                {
                    return;
                }

                if (!active.TryBeginRotation())
                {
                    return;
                }

                (Guid LeaseId, DateTimeOffset ExpiresAt)? rotated;
                try
                {
                    rotated = await TryRotateDirectLeaseForRetryAsync(
                        dataSource,
                        allocatorClaim,
                        leaseDuration,
                        stoppingToken);
                }
                catch (Exception)
                {
                    active.EndRotation(null, null);
                    throw;
                }

                if (rotated is not { } nextLease)
                {
                    active.EndRotation(null, null);
                    active.Cancel();
                    return;
                }

                claim = claim with { LeaseId = nextLease.LeaseId };
                allocatorClaim = allocatorClaim with { LeaseId = nextLease.LeaseId };
                item = item with { Claim = claim, LeaseExpiresAt = nextLease.ExpiresAt, Attempt = currentAttempt + 1 };
                active.EndRotation(allocatorClaim, nextLease.ExpiresAt.UtcTicks);
                currentAttempt++;
            }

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
            if (!(stoppingToken.IsCancellationRequested && this.drain is null))
            {
                return;
            }

            try
            {
                await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [allocatorClaim], CancellationToken.None);
            }
            catch (Exception error)
            {
                LogShutdownLeaseExpiryFailure(logger, claim.WorkId, error);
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

        static void UpdateExecutionDeadline(WorkflowVisitDocument visit, ref DateTimeOffset executionDeadline)
        {
            if (visit.ExternalDeadline is { } deadlineCap && executionDeadline > deadlineCap)
            {
                executionDeadline = deadlineCap;
            }
        }

        static bool CancelIfLeaseLost(
            SupervisedClaim allocatorClaim,
            ActiveLease active,
            HashSet<Guid> renewedBeforeExecute)
        {
            if (renewedBeforeExecute.Contains(allocatorClaim.WorkId))
            {
                return false;
            }

            active.Cancel();
            return true;
        }

        static StepExecutionOutcome ElapsedDeadline() => new()
        {
            Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"),
        };

        static bool RequireReviewAfterEffectFailure(
            DurableSubmittedWork? submitted,
            IWorkerEffectPlan effectPlan,
            bool enforceEffectPlan,
            ReadOnlyMemory<byte> inputBytes,
            ref StepExecutionOutcome stepOutcome,
            StepExecutionRequest request)
        {
            if (!(stepOutcome.Outcome.Kind == AllocationOutcomeKind.Failed &&
                enforceEffectPlan &&
                !IsDirectEffectFree(
                    effectPlan!,
                    request.Address,
                    request.WorkId,
                    request.EffectId,
                    request.ActivationId,
                    request.Executable,
                    request.OperationKey,
                    request.InputSchema,
                    inputBytes,
                    request.ResultSchema,
                    request.ExecutionDeadline,
                    submitted,
                    request.AttemptId)))
            {
                return false;
            }

            stepOutcome = new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(
                    AllocationOutcomeKind.ReviewRequired,
                    Reason: "Isolated worker effect requires reconciliation."),
            };
            return true;
        }

        async ValueTask<bool> ProcessPostgresAllocatorAsync(NpgsqlDataSource dataSource, SupervisedClaim allocatorClaim)
        {
            if (this.drain is not { IsAccepting: false })
            {
                return false;
            }

            await PostgresAllocator.ExpireOwnedLeasesAsync(dataSource, [allocatorClaim], CancellationToken.None);
            return true;
        }

        async ValueTask<bool> TryParkForRetryAsync(
            string pool,
            NpgsqlDataSource dataSource,
            IPoolWakeNotifier wakeNotifier,
            CancellationToken stoppingToken,
            SupervisedClaim allocatorClaim,
            ActiveLease active,
            DispatchIntent intent)
        {
            if (intent.AuthoredRetry?.Delay is not { Ticks: > 0 } retryDelay)
            {
                return false;
            }

            bool parked = await TryParkDirectLeaseForTimedRetryAsync(
                dataSource,
                allocatorClaim,
                retryDelay,
                stoppingToken);
            if (parked)
            {
                this.ScheduleDirectRetryWake(pool, retryDelay, wakeNotifier, stoppingToken);
            }

            active.Cancel();
            return true;
        }
    }

    private const string RotateDirectIntentLeaseWithAttemptSql = """
        WITH locked AS MATERIALIZED (
            SELECT i.fast_lease_id, i.admitted_at AS granted_at
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.generation = $5
              AND i.outcome_kind IS NULL
              AND i.lease_id = $6
            FOR UPDATE
        ),
        eligible AS MATERIALIZED (
            SELECT locked.*, clock_timestamp() AS now FROM locked
        ),
        rotated AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET fast_claim = false,
                lease_id = $3,
                lease_expires_at = eligible.now + $4
            FROM eligible
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.generation = $5
              AND i.outcome_kind IS NULL
              AND i.lease_id = $6
              AND i.lease_expires_at > eligible.now
            RETURNING i.lease_expires_at, eligible.now, eligible.fast_lease_id, eligible.granted_at
        ),
        tracked AS (
            SELECT r.now,
                   coalesce(a.sequence, 0) AS sequence,
                   coalesce(a.attempt, 0) AS attempt,
                   r.fast_lease_id IS NOT NULL AND NOT EXISTS (
                       SELECT 1 FROM bifrost_allocation.attempt_event WHERE tenant = $1 AND work_id = $2) AS virtual_head,
                   r.fast_lease_id,
                   r.granted_at
            FROM rotated AS r
            LEFT JOIN LATERAL (
                SELECT sequence, attempt
                FROM bifrost_allocation.read_attempt_journal($1, $2)
                ORDER BY sequence DESC
                LIMIT 1
            ) AS a ON true
        ),
        journal AS (
            INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint)
            SELECT $1, $2, 1, 1, 1, granted_at, sha256(uuid_send(fast_lease_id)) FROM tracked WHERE virtual_head
            UNION ALL
            SELECT $1, $2, sequence + 1, attempt + 1, 1, now, sha256(uuid_send($3)) FROM tracked
        )
        SELECT r.lease_expires_at
        FROM rotated AS r
        """;

    private static bool IsDirectEffectFree(
        IWorkerEffectPlan effectPlan,
        DispatchAddress address,
        Guid workId,
        Guid effectId,
        string activationId,
        ActivatedJobExecutable executable,
        string operationKey,
        string inputSchema,
        ReadOnlyMemory<byte> inputBytes,
        string resultSchema,
        DateTimeOffset executionDeadline,
        DurableSubmittedWork? submittedWork,
        Guid? attemptId = null)
    {
        JsonElement input = JsonSerializer.Deserialize(
            inputBytes.Span,
            DurableDefaultJsonContext.Default.JsonElement);
        var workerRequest = new IsolatedWorkerRequest(
            attemptId ?? Guid.CreateVersion7(),
            address,
            effectId,
            activationId,
            executable,
            inputSchema,
            resultSchema,
            input,
            executionDeadline,
            SpendLimit: 1)
        {
            WorkId = workId,
            OperationKey = operationKey,
            SubmittedWork = submittedWork,
        };
        return effectPlan.Describe(workerRequest) is { Count: 0 };
    }

    private static async Task<int> AdvanceReclaimedAttemptAsync(
        NpgsqlTransaction tx,
        string tenant,
        Guid allocatorWorkId,
        CancellationToken cancellationToken)
    {
        await using var journalCmd = new NpgsqlCommand(
            "SELECT COALESCE(MAX(attempt), 1)::integer FROM bifrost_allocation.read_attempt_journal($1, $2)",
            tx.Connection,
            tx);
        PgParamBuilder.For(journalCmd.Parameters)
            .Text(tenant)
            .Uuid(allocatorWorkId);
        return await journalCmd.ExecuteScalarAsync(cancellationToken) is int journalAttempt
            ? Math.Max(1, journalAttempt)
            : 1;
    }

    internal static async Task<(Guid LeaseId, DateTimeOffset ExpiresAt)?> TryRotateDirectLeaseForRetryAsync(
        NpgsqlDataSource dataSource,
        SupervisedClaim allocatorClaim,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await using var rotateCmd = new NpgsqlCommand(
            RotateDirectIntentLeaseWithAttemptSql,
            connection,
            tx);
        PgParamBuilder.For(rotateCmd.Parameters)
            .Text(allocatorClaim.Address.Tenant)
            .Uuid(allocatorClaim.WorkId)
            .Uuid(nextLeaseId)
            .Interval(leaseDuration)
            .BigInt(allocatorClaim.Address.Generation)
            .Uuid(allocatorClaim.LeaseId);

        DateTimeOffset? expiresAt = await rotateCmd.ExecuteScalarAsync(cancellationToken) switch
        {
            DateTimeOffset dto => dto,
            DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
            _ => null,
        };
        if (expiresAt is not { } confirmedExpiry)
        {
            return null;
        }

        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return (nextLeaseId, confirmedExpiry);
    }

    private static async Task ReleaseForRecheckAsync(
        NpgsqlDataSource dataSource,
        SupervisedClaim claim,
        DateTimeOffset recheckAt,
        CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await PostgresAllocator.ReleaseForExternalRecheckAsync(tx, claim.Address.Tenant, claim.WorkId, claim.LeaseId, recheckAt, cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
    }

    /// <summary>
    /// Parks a step's own allocator row for a delayed retry. It locks the unsettled row, samples
    /// <c>clock_timestamp()</c> once after the lock, and applies only under a lease that is later than the sample.
    /// It writes <c>supervisor_waiting = false</c> because the fast path leaves that column null, and the check
    /// <c>intent_check4</c> refuses a due retry on such a row (defect B-17).
    /// </summary>
    private const string ParkDirectIntentForTimedRetrySql = """
        WITH locked AS MATERIALIZED (
            SELECT i.fast_lease_id, i.admitted_at AS granted_at
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.generation = $4
              AND i.outcome_kind IS NULL
              AND i.lease_id = $5
            FOR UPDATE
        ),
        eligible AS MATERIALIZED (
            SELECT locked.*, clock_timestamp() AS now FROM locked
        ),
        parked AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET fast_claim = false,
                lease_id = NULL,
                lease_expires_at = NULL,
                external_recheck_at = eligible.now + $3,
                supervisor_retry_at = eligible.now + $3,
                supervisor_waiting = false
            FROM eligible
            WHERE i.tenant = $1
              AND i.work_id = $2
              AND i.generation = $4
              AND i.outcome_kind IS NULL
              AND i.lease_id = $5
              AND i.lease_expires_at > eligible.now
            RETURNING eligible.now, eligible.fast_lease_id, eligible.granted_at
        ),
        journal AS (
            INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint)
            SELECT $1, $2, 1, 1, 1, p.granted_at, sha256(uuid_send(p.fast_lease_id))
            FROM parked AS p
            WHERE p.fast_lease_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.attempt_event WHERE tenant = $1 AND work_id = $2)
        )
        SELECT EXISTS (SELECT 1 FROM parked)
        """;

    internal static async Task<bool> TryParkDirectLeaseForTimedRetryAsync(
        NpgsqlDataSource dataSource,
        SupervisedClaim allocatorClaim,
        TimeSpan retryDelay,
        CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var cmd = new NpgsqlCommand(ParkDirectIntentForTimedRetrySql, connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(allocatorClaim.Address.Tenant)
            .Uuid(allocatorClaim.WorkId)
            .Interval(retryDelay)
            .BigInt(allocatorClaim.Address.Generation)
            .Uuid(allocatorClaim.LeaseId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task<bool> HasPendingRetryMarkAsync(
        NpgsqlTransaction tx,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT supervisor_retry_at IS NOT NULL FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id = $2",
            tx.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(workId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task ClearRetryMarkAsync(
        NpgsqlTransaction tx,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "UPDATE bifrost_allocation.intent SET supervisor_retry_at = NULL, external_recheck_at = NULL WHERE tenant = $1 AND work_id = $2",
            tx.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(workId);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private void ScheduleDirectRetryWake(
        string pool,
        TimeSpan retryDelay,
        IPoolWakeNotifier wakeNotifier,
        CancellationToken stoppingToken)
    {
        _ = Task.Run(
            async () =>
            {
                try
                {
                    await Task.Delay(retryDelay, clock, stoppingToken);
                    wakeNotifier.PulseLocal(pool);
                }
                catch (OperationCanceledException)
                {
                }
            },
            CancellationToken.None);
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
            if (await RenewActiveLeasesAsync(dataSource, leaseDuration, stoppingToken, timer, clock, logger))
            {
                return;
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }

        async ValueTask<bool> RenewActiveLeasesAsync(
            NpgsqlDataSource dataSource,
            TimeSpan leaseDuration,
            CancellationToken stoppingToken,
            PeriodicTimer timer,
            TimeProvider clock,
            ILogger<DirectStepExecutionService> logger)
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
                    await TrySnapshotAsync(dataSource, leaseDuration, stoppingToken, snapshot, attemptStart);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return true;
                }
                catch (Exception error)
                {
                    LogLeaseRenewalFailure(logger, error);
                }

                long nowTicks = clock.GetUtcNow().UtcTicks;
                for (int i = 0; i < snapshot.Length; i++)
                {
                    var active = snapshot[i];
                    active.CancelIfExpired(nowTicks);
                }
            }

            return false;

            static async ValueTask TrySnapshotAsync(
                NpgsqlDataSource dataSource,
                TimeSpan leaseDuration,
                CancellationToken stoppingToken,
                ActiveLease[] snapshot,
                DateTimeOffset attemptStart)
            {
                var liveSnapshot = new List<ActiveLease>(snapshot.Length);
                var claims = new List<SupervisedClaim>(snapshot.Length);
                var epochs = new List<int>(snapshot.Length);
                for (int i = 0; i < snapshot.Length; i++)
                {
                    var candidate = snapshot[i];
                    if (!candidate.TrySnapshot(out var current, out int epoch))
                    {
                        continue;
                    }

                    liveSnapshot.Add(candidate);
                    claims.Add(current);
                    epochs.Add(epoch);
                }

                if (!(claims.Count > 0))
                {
                    return;
                }

                var renewed = await PostgresAllocator.RenewLeaseBatchAsync(dataSource, claims, leaseDuration, stoppingToken);
                long nextConfirmedTicks = (attemptStart + leaseDuration).UtcTicks;
                for (int i = 0; i < liveSnapshot.Count; i++)
                {
                    var active = liveSnapshot[i];
                    active.ApplyRenewal(epochs[i], renewed.Contains(claims[i].WorkId) ? nextConfirmedTicks : null);
                }
            }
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
        private SupervisedClaim claim = claim;
        private long confirmedExpiresUtcTicks = confirmedExpiresUtcTicks;
        private readonly object gate = new();
        private bool rotating;
        private int rotationEpoch;

        public SupervisedClaim Claim => Volatile.Read(ref this.claim);

        public long ConfirmedExpiresUtcTicks => Volatile.Read(ref this.confirmedExpiresUtcTicks);

        public bool TrySnapshot(out SupervisedClaim current, out int epoch)
        {
            lock (this.gate)
            {
                current = this.claim;
                epoch = this.rotationEpoch;
                return !this.rotating && !cts.IsCancellationRequested;
            }
        }

        public bool TryBeginRotation()
        {
            lock (this.gate)
            {
                if (cts.IsCancellationRequested)
                {
                    return false;
                }

                this.rotationEpoch++;
                this.rotating = true;
                return true;
            }
        }

        public void EndRotation(SupervisedClaim? rotatedClaim, long? expiresUtcTicks)
        {
            lock (this.gate)
            {
                if (rotatedClaim is not null && expiresUtcTicks is { } ticks)
                {
                    Volatile.Write(ref this.claim, rotatedClaim);
                    Volatile.Write(ref this.confirmedExpiresUtcTicks, ticks);
                }

                this.rotating = false;
            }
        }

        public void ApplyRenewal(int epoch, long? expiresUtcTicks)
        {
            lock (this.gate)
            {
                if (!(!this.rotating && this.rotationEpoch == epoch))
                {
                    return;
                }

                if (expiresUtcTicks is { } ticks)
                {
                    this.AdvanceConfirmedExpiry(ticks);
                }
                else
                {
                    this.Cancel();
                }
            }
        }

        public void CancelIfExpired(long nowTicks)
        {
            lock (this.gate)
            {
                if (!this.rotating && this.ConfirmedExpiresUtcTicks <= nowTicks)
                {
                    this.Cancel();
                }
            }
        }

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
