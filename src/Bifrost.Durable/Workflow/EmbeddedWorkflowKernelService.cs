// =============================================================================
// <copyright file="EmbeddedWorkflowKernelService.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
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
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal sealed record EmbeddedKernelStepPayload(
    WorkflowRunIdentity RunIdentity,
    WorkflowActivationInputs Inputs,
    string? IngressActor,
    WorkflowWorkClass? WorkClass,
    int ExpectedRunRevision,
    JsonElement State,
    ImmutableDictionary<string, int> LoopIterations,
    DispatchIntent Intent,
    Guid EffectId,
    string EffectScope,
    int Attempt,
    EmbeddedKernelStagedDispatch? CompensationStaged = null,
    WorkflowEffectTransfer? EffectTransfer = null);

internal sealed record EmbeddedKernelStartOutcome(
    bool Inserted,
    Guid RunId,
    DateTimeOffset StartedAt,
    DispatchIntent? FirstIntent)
{
    internal static readonly EmbeddedKernelStartOutcome DuplicateOrConflict = new(false, Guid.Empty, default, null);
}

internal sealed record KernelGraphEligibility(
    bool Eligible,
    string Pool,
    WorkflowPendingLimits PendingLimits,
    AllocationLimits AllocationLimits,
    bool HasCompensations = false,
    bool HasEmittingTerminalEnd = false);

/// <summary>
/// Hosts the shared PostgreSQL <see cref="WorkflowKernel"/> inside an embedded <see cref="DurableCoordinator"/> process
/// (#533 DR-2, DR-3, DR-8, DR-9, DR-10).
/// </summary>
internal sealed partial class EmbeddedWorkflowKernelService(
    IServiceProvider rootServices,
    IEnumerable<HostActivationCheck> registrations,
    TimeProvider clock,
    ILogger<EmbeddedWorkflowKernelService> logger) : BackgroundService, IHostedLifecycleService
{
    private readonly Hosting.DurableWorkerDrain? drain = rootServices.GetService<Hosting.DurableWorkerDrain>();
    private readonly HostActivationCheck[] dispatcherRoles = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly HostActivationCheck[] coordinatorRoles = registrations.Where(role => role.Role == ServiceRole.Coordinator).ToArray();
    private readonly ConcurrentDictionary<string, EmbeddedPoolKernel> poolKernels = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string ActivationId, VersionedKey Workflow), KernelGraphEligibility> eligibilityCache = new();
    private readonly ConcurrentDictionary<VersionedKey, ScopeModeTracker> scopeModeTrackers = new();
    private readonly ConcurrentDictionary<Guid, ActiveKernelLease> activeLeases = new();
    private readonly ConcurrentDictionary<long, Task> runningTasks = new();
    private readonly ConcurrentDictionary<string, (bool Timed, bool Reclaim)> pendingResweepPools = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim sweepGate = new(1, 1);
    private long nextExecutionId;
    private string? controlPoolName;

    private NpgsqlDataSource? dataSource;
    private DurableRecordStore? documentStore;
    private WorkflowActivationCatalog? activations;
    private DurableDispatchRoutes? routes;
    private IStepExecutor? stepExecutor;
    private IDurableResultReader? resultReader;
    private IWorkerEffectPlan? effectPlan;
    private bool customEffectReconciler;
    private CancellationTokenSource? executionCts;
    private KernelGeneration? generation;
    private TimeSpan leaseDuration = TimeSpan.FromSeconds(30);
    private TimeSpan executionTimeout = TimeSpan.FromMinutes(5);
    private volatile bool isReady;

    internal bool IsReady => this.isReady && this.drain is not { IsAccepting: false };

    internal TimeProvider Clock => clock;

    internal string? FallbackPoolName => this.controlPoolName ?? this.poolKernels.Keys.FirstOrDefault();

    /// <summary>Gives the services of a wait call that this host sends for a run of <paramref name="poolKernel"/>.</summary>
    internal EmbeddedWorkflowKernelStore.KernelWaitHost CreateWaitHost(EmbeddedPoolKernel poolKernel) =>
        new()
        {
            Kernel = poolKernel,
            Pool = poolKernel.PoolName,
            ServiceSchema = this.documentStore!.Options.DatabaseSchemaName,
            DataSource = this.dataSource!,
            Activations = this.activations!,
            Routes = this.routes,
            Service = this,
            TerminalMessages = rootServices.GetService<DurableTerminalMessages>(),
            RecordHistory = rootServices.GetService<WorkflowHistoryRecorder>() is not null,
            ReportWakeFailure = error => LogKernelSweepFailure(logger, "outbox-flush", error),
        };

    private bool HasEmittingTerminalEnd(string? activationId, string workflowName, int workflowVersion, string? endNode) =>
        endNode is not null &&
        this.activations?.Find(activationId ?? string.Empty) is { } act &&
        act.FindWorkflow(new VersionedKey(workflowName, workflowVersion)) is { } tbl &&
        tbl.Nodes.TryGetValue(endNode, out var endDef) &&
        endDef.Emit is not null;

    /// <summary>
    /// Projects the terminal message of a run that ends at an emitting end node, and carries it on the transition, so the
    /// receipt commits in the finish of the lane with the outcome. The projection runs here, with no transaction open.
    /// </summary>
    /// <remarks>
    /// A finish is one exchange, so no point exists between its writes and its commit. The observer gets the staged
    /// writes and the moment before the commit here, before the lane sends the call.
    /// </remarks>
    /// <returns>The relay wake and the end node, or null when the end emits nothing.</returns>
    private async Task<KernelStagedTerminalMessage?> StageKernelTerminalMessageAsync(
        EmbeddedPoolKernel poolKernel,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string originJson,
        Guid observeInvocationId,
        CancellationToken cancellationToken)
    {
        if (transition.TerminalEndNode is not { } end
            || EmbeddedWorkflowKernelStore.TryProjectKernelTerminalMessage(
                this.CreateWaitHost(poolKernel), transition, originJson, checked(transition.ExpectedRunRevision + 1), end) is not { } message)
        {
            return null;
        }

        transition.Carry([message.Record]);
        string invocationHex = observeInvocationId.ToString("N");
        if (rootServices.GetService<ITransactionObserver>() is { } observer)
        {
            await observer.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeBegin, invocationHex), cancellationToken);
            foreach (string write in StagedTerminalWrites)
            {
                await observer.ReachAsync(
                    new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocationHex, write), cancellationToken);
            }

            await observer.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, invocationHex), cancellationToken);
        }

        return new KernelStagedTerminalMessage(end, message.Wake, invocationHex);
    }

    /// <summary>
    /// Runs the work after the finish that committed a terminal message: the observer, the history row and the relay wake.
    /// </summary>
    private async Task CompleteKernelTerminalMessageAsync(
        EmbeddedPoolKernel poolKernel,
        DurableCoordinator.EmbeddedKernelTransition transition,
        KernelStagedTerminalMessage staged,
        CancellationToken cancellationToken)
    {
        if (rootServices.GetService<ITransactionObserver>() is { } observer)
        {
            await observer.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterCommit, staged.InvocationHex), cancellationToken);
        }

        var host = this.CreateWaitHost(poolKernel);
        int committed = checked(transition.ExpectedRunRevision + 1);
        try
        {
            await EmbeddedWorkflowKernelStore.RecordKernelWaitHistoryAsync(
                host, transition.RunIdentity, "TerminalEmitted", staged.End, clock.GetUtcNow(),
                WorkflowEmissionReceipt.Key(transition.RunIdentity, committed, staged.End), null, cancellationToken, afterCommit: true);
            await staged.Wake.FlushAsync(CancellationToken.None);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            LogKernelSweepFailure(logger, "outbox-flush", error);
        }
    }

    private static readonly string[] StagedTerminalWrites = ["terminal-receipt", "documents"];

    /// <summary>A terminal message that a finish carries: its end node, its relay wake and the invocation that the observer names.</summary>
    private sealed record KernelStagedTerminalMessage(string End, IOutboxFlushHandle Wake, string InvocationHex);

    internal void CancelActiveLease(Guid workId)
    {
        if (this.activeLeases.TryGetValue(workId, out var lease))
        {
            lease.Cancel();
        }
    }

    /// <summary>Gets the generation that runs now, or null when the host is stopped.</summary>
    internal KernelGeneration? CurrentGeneration => Volatile.Read(ref this.generation);

    internal void TriggerTimedPoolSweep(string pool) => this.TriggerTimedPoolSweep(pool, this.CurrentGeneration);

    /// <summary>
    /// Starts a detached sweep of <paramref name="pool"/> for <paramref name="owner"/>. A callback of a generation that
    /// is stopped or replaced starts nothing, so it cannot act on the generation that runs now.
    /// </summary>
    /// <returns>True when the sweep started.</returns>
    internal bool TriggerTimedPoolSweep(string pool, KernelGeneration? owner)
    {
        if (!this.isReady || owner is null || !owner.IsCurrentOf(this))
        {
            return false;
        }

        var token = owner.Token;
        bool reclaim = this.poolKernels.TryGetValue(pool, out var poolKernel) && poolKernel.ReclaimAtWake;
        return owner.Run(() => this.SweepPoolAsync(pool, reclaimExpired: reclaim, token, checkTimedHorizon: true));
    }

    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        var workflowOptions = rootServices.GetService<DurableWorkflowOptions>();
        if (workflowOptions?.UseWorkflowKernel != true ||
            (this.dispatcherRoles.Length == 0 && this.coordinatorRoles.Length == 0) ||
            rootServices.GetService<RecoveryRuntimeSession>() is not null ||
            (rootServices.GetService<ITransactionObserver>() is not null && !workflowOptions.ExplicitUseWorkflowKernel) ||
            (rootServices.GetService<WorkflowHistoryRecorder>() is not null && !workflowOptions.ExplicitUseWorkflowKernel) ||
            rootServices.GetService<WorkflowActivationCatalog>() is not { } resolvedActivations ||
            rootServices.GetService<DurableRecordStore>() is not { Options: not null, TestOverride: null } resolvedDocuments)
        {
            return;
        }

        var resolvedExecutor = rootServices.GetService<IStepExecutor>();
        var resolvedReader = rootServices.GetService<IDurableResultReader>();
        var resolvedRoutes = rootServices.GetService<DurableDispatchRoutes>();
        var directHub = rootServices.GetService<DirectStepExecutionHub>();

        var explicitOptions = rootServices.GetService<StepExecutionOptions>();
        var pollingPolicy = rootServices.GetService<SupervisorPollingPolicy>();
        if (explicitOptions is null && pollingPolicy is null && rootServices.GetService<ManualSupervisionMarker>() is not null)
        {
            return;
        }

        var customLaunchers = rootServices.GetService<IsolatedWorkerLaunchers>();
        bool hasCustomReconciler = await DurableDispatchRoutes.HasCustomWorkerEffectReconcilerAsync(rootServices);
        string[] directPools = [];
        if (this.dispatcherRoles.Length > 0 &&
            resolvedRoutes is not null &&
            resolvedExecutor is not null &&
            resolvedReader is not null &&
            directHub is not null)
        {
            var graphs = this.dispatcherRoles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
            directPools = resolvedRoutes.DirectPoolsFor(
                graphs,
                customLaunchers,
                recoveryEnabled: false,
                resolvedActivations,
                hasCustomReconciler,
                kernelTimedRetries: true);
        }

        var supervisorLimits = rootServices.GetService<SupervisorLimits>();
        this.leaseDuration = explicitOptions?.LeaseDuration
            ?? supervisorLimits?.HeartbeatLease
            ?? TimeSpan.FromSeconds(30);
        this.executionTimeout = explicitOptions?.ExecutionTimeout
            ?? supervisorLimits?.ExecutionTimeout
            ?? TimeSpan.FromMinutes(5);
        int configuredMaxInFlight = explicitOptions?.MaxInFlight
            ?? pollingPolicy?.MaxOwned
            ?? 128;

        var resolvedDataSource = DurableWorkflowRegistration.DataSource(rootServices);
        this.dataSource = resolvedDataSource;
        this.documentStore = resolvedDocuments;
        this.activations = resolvedActivations;
        this.routes = resolvedRoutes;
        this.stepExecutor = resolvedExecutor;
        this.resultReader = resolvedReader;
        this.effectPlan = rootServices.GetService<IWorkerEffectPlan>();
        this.customEffectReconciler = hasCustomReconciler;
        var started = new KernelGeneration();
        this.executionCts = started.Cancellation;
        Volatile.Write(ref this.generation, started);

        string serviceSchema = resolvedDocuments.Options.DatabaseSchemaName;
        await using var conn = await resolvedDataSource.OpenConnectionAsync(cancellationToken);
        EmbeddedWorkflowKernelStore.MarkWorkflowSchemaReady(resolvedDataSource);

        foreach (string pool in directPools)
        {
            if (resolvedRoutes!.GetBatchLimits(pool) is not { } allocLimits ||
                resolvedRoutes.GetUniformPendingLimits(pool) is not { } pendingLimits ||
                allocLimits.Capacity is not null || allocLimits.FirstInFirstOut ||
                allocLimits.RelaxedPriority is not null ||
                allocLimits.FairnessKey is not null ||
                allocLimits.VirtualPriority is not null ||
                allocLimits.MaximumAdmissionWindow is not null)
            {
                continue;
            }

            if (!await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(conn, pool, pendingLimits, allocLimits, cancellationToken))
            {
                LogIncompatiblePoolConfig(logger, pool);
                continue;
            }

            int poolCeiling = resolvedRoutes.GetPoolCeiling(pool) ?? configuredMaxInFlight;
            int maxPoolInFlight = Math.Max(1, Math.Min(configuredMaxInFlight, poolCeiling));
            _ = directHub!.RegisterPool(pool, this.leaseDuration);
            var slotTracker = directHub.GetOrCreateSlotTracker(pool, maxPoolInFlight);
            var poolKernel = new EmbeddedPoolKernel(
                this,
                started,
                resolvedDataSource,
                pool,
                serviceSchema,
                this.leaseDuration,
                pendingLimits,
                allocLimits,
                slotTracker);
            poolKernel.RegisterPool(pool, pendingLimits, allocLimits);
            await poolKernel.TryHydrateLaneStateAsync(conn, cancellationToken);
            this.poolKernels[pool] = poolKernel;
        }

        if (this.coordinatorRoles.Length > 0 || !this.poolKernels.IsEmpty)
        {
            string ctrlPool = $"__kernel_ctrl:{serviceSchema}";
            int ctrlCap = Math.Max(128, configuredMaxInFlight);
            var ctrlPending = new WorkflowPendingLimits { Pool = 65_536, PerTenant = 65_536 };
            var ctrlLimits = new AllocationLimits { Pool = ctrlCap, PerTenant = ctrlCap };
            if (await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(conn, ctrlPool, ctrlPending, ctrlLimits, cancellationToken))
            {
                DirectPoolSlotTracker ctrlTracker;
                if (directHub is not null)
                {
                    _ = directHub.RegisterPool(ctrlPool, this.leaseDuration);
                    ctrlTracker = directHub.GetOrCreateSlotTracker(ctrlPool, ctrlCap);
                }
                else
                {
                    ctrlTracker = new DirectPoolSlotTracker(ctrlCap);
                }

                var ctrlKernel = new EmbeddedPoolKernel(
                    this,
                    started,
                    resolvedDataSource,
                    ctrlPool,
                    serviceSchema,
                    this.leaseDuration,
                    ctrlPending,
                    ctrlLimits,
                    ctrlTracker);
                ctrlKernel.RegisterPool(ctrlPool, ctrlPending, ctrlLimits);
                await ctrlKernel.TryHydrateLaneStateAsync(conn, cancellationToken);
                this.poolKernels[ctrlPool] = ctrlKernel;
                this.controlPoolName = ctrlPool;
            }
        }

        this.isReady = !this.poolKernels.IsEmpty;
    }

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <remarks>Drain any sweep already claiming leases before taking the final snapshot of running tasks.</remarks>
    public async Task StoppingAsync(CancellationToken cancellationToken)
    {
        this.isReady = false;
        if (this.drain is { } retiring)
        {
            retiring.BeginDrain();
            while (!this.runningTasks.IsEmpty && !retiring.Cutoff.IsCancellationRequested)
                await Task.Delay(10, cancellationToken);
        }

        if (this.executionCts is { } cts)
        {
            await cts.CancelAsync();
        }

        await this.sweepGate.WaitAsync(cancellationToken);
        this.sweepGate.Release();
        var remaining = this.runningTasks.Values.ToArray();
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

        if (this.CurrentGeneration is { } stopping)
        {
            await stopping.DrainAsync();
        }
    }

    public async Task StoppedAsync(CancellationToken cancellationToken)
    {
        foreach (var poolKernel in this.poolKernels.Values)
        {
            await poolKernel.DisposeTimersAsync();
        }

        if (Interlocked.Exchange(ref this.generation, null) is { } ended)
        {
            await ended.DrainAsync();
            ended.Dispose();
        }

        this.executionCts = null;
    }

    private readonly TaskCompletionSource startupSweepDone = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal async Task WaitForIdleAsync(CancellationToken cancellationToken)
    {
        if (this.ExecuteTask is not null && this.isReady && this.dataSource is not null)
        {
            await this.startupSweepDone.Task.WaitAsync(cancellationToken);
        }

        while (true)
        {
            await this.sweepGate.WaitAsync(cancellationToken);
            this.sweepGate.Release();

            var active = this.runningTasks.Values.ToArray();
            if (active.Length > 0)
            {
                await Task.WhenAll(active).WaitAsync(cancellationToken);
                continue;
            }

            if (this.CurrentGeneration is { DetachedCount: > 0 } current)
            {
                await current.DrainAsync().WaitAsync(cancellationToken);
                continue;
            }

            if (this.pendingResweepPools.IsEmpty && this.runningTasks.IsEmpty)
            {
                return;
            }
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!this.isReady || this.dataSource is null)
        {
            this.startupSweepDone.TrySetResult();
            return;
        }

        try
        {
            await this.SweepAllPoolsAsync(reclaimExpired: true, stoppingToken);
        }
        finally
        {
            this.startupSweepDone.TrySetResult();
        }

        TimeSpan interval = TimeSpan.FromTicks(Math.Max(TimeSpan.FromMilliseconds(10).Ticks, this.leaseDuration.Ticks / 3));
        using var timer = new PeriodicTimer(interval, clock);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                await this.RenewActiveLeasesAsync(stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    internal bool TryGetPoolKernel(string pool, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out EmbeddedPoolKernel? kernel) =>
        this.poolKernels.TryGetValue(pool, out kernel);

    internal KernelGraphEligibility EvaluateGraphEligibility(WorkflowActivation activation, VersionedKey workflowKey)
    {
        var cacheKey = (activation.Manifest.Identity, workflowKey);
        if (this.eligibilityCache.TryGetValue(cacheKey, out var cached))
        {
            return cached;
        }

        return this.eligibilityCache.GetOrAdd(
            cacheKey,
            static (key, state) => state.Service.ComputeGraphEligibility(state.Activation, key.Workflow, []),
            (Service: this, Activation: activation));
    }

    private KernelGraphEligibility ComputeGraphEligibility(
        WorkflowActivation activation,
        VersionedKey workflowKey,
        HashSet<VersionedKey> activeWorkflowStack)
    {
        var ineligible = new KernelGraphEligibility(false, string.Empty, default, new AllocationLimits { Pool = 1, PerTenant = 1 });
        if (!this.isReady || this.activations is null || activation.FindWorkflow(workflowKey) is not { } table)
        {
            return ineligible;
        }

        if (!activeWorkflowStack.Add(workflowKey))
        {
            var cyclePool = this.poolKernels.Values.FirstOrDefault();
            return cyclePool is null
                ? ineligible
                : new KernelGraphEligibility(true, cyclePool.PoolName, cyclePool.ConfiguredPendingLimits, cyclePool.ConfiguredAllocationLimits);
        }

        try
        {
            string graphDigest = activation.Manifest.GraphDigest;
            var customLaunchers = rootServices.GetService<IsolatedWorkerLaunchers>();
            string? primaryPool = null;
            WorkflowPendingLimits primaryPending = default;
            AllocationLimits? primaryLimits = null;
            bool hasCompensations = false;
            bool hasEmittingTerminalEnd = false;

            var visited = new HashSet<string>(StringComparer.Ordinal);
            var queue = new Queue<string>();
            queue.Enqueue(table.Entry);
            visited.Add(table.Entry);

            while (queue.TryDequeue(out string? nodeKey))
            {
                if (!table.Nodes.TryGetValue(nodeKey, out var node))
                {
                    return ineligible;
                }

                switch (node.Kind)
                {
                    case NodeKind.End:
                        if (node.Emit is not null)
                        {
                            hasEmittingTerminalEnd = true;
                        }

                        break;

                    case NodeKind.Step:
                        if (node.Retry is { MaxAttempts: > 1 })
                        {
                            return ineligible;
                        }

                        if (node.Compensation is not null)
                        {
                            hasCompensations = true;
                        }

                        foreach (var edge in node.Edges)
                        {
                            if (edge?.Target is { } target && visited.Add(target))
                            {
                                queue.Enqueue(target);
                            }
                        }

                        break;

                    case NodeKind.Branch:
                    case NodeKind.Loop:
                    case NodeKind.Sleep:
                    case NodeKind.Signal:
                    case NodeKind.Approval:
                    case NodeKind.Fork:
                    case NodeKind.Join:
                        foreach (var edge in node.Edges)
                        {
                            if (edge?.Target is { } target && visited.Add(target))
                            {
                                queue.Enqueue(target);
                            }
                        }

                        break;

                    case NodeKind.Subworkflow:
                        if (node.Subworkflow is not { } subDef)
                        {
                            return ineligible;
                        }

                        var childElig = this.ComputeGraphEligibility(activation, subDef.Workflow, activeWorkflowStack);
                        if (!childElig.Eligible)
                        {
                            return ineligible;
                        }

                        if (childElig.HasCompensations)
                        {
                            hasCompensations = true;
                        }

                        foreach (var edge in node.Edges)
                        {
                            if (edge?.Target is { } target && visited.Add(target))
                            {
                                queue.Enqueue(target);
                            }
                        }

                        break;

                    case NodeKind.Dispatch:
                        if (this.routes is null ||
                            this.stepExecutor is null ||
                            this.resultReader is null ||
                            node.Dispatch is not { } dispatch ||
                            this.routes.HasSpecialBindings(graphDigest, dispatch.Job) ||
                            this.routes.Find(graphDigest, dispatch.Job) is not { } route ||
                            this.routes.RequiresSupervision((graphDigest, dispatch.Job), route, customLaunchers, this.activations, this.customEffectReconciler, kernelTimedRetries: true) ||
                            !this.poolKernels.TryGetValue(route.Pool, out var routePoolKernel))
                        {
                            return ineligible;
                        }

                        if (node.Compensation is { } compDef)
                        {
                            hasCompensations = true;
                            if (compDef.Dispatch is { } compDisp)
                            {
                                if (this.routes.HasSpecialBindings(graphDigest, compDisp.Job) ||
                                    this.routes.Find(graphDigest, compDisp.Job) is not { } compRoute ||
                                    this.routes.RequiresSupervision((graphDigest, compDisp.Job), compRoute, customLaunchers, this.activations, this.customEffectReconciler, kernelTimedRetries: true) ||
                                    !this.poolKernels.ContainsKey(compRoute.Pool))
                                {
                                    return ineligible;
                                }
                            }
                        }

                        if (primaryPool is null)
                        {
                            primaryPool = route.Pool;
                            primaryPending = routePoolKernel.ConfiguredPendingLimits;
                            primaryLimits = routePoolKernel.ConfiguredAllocationLimits;
                        }

                        foreach (var edge in node.Edges)
                        {
                            if (edge?.Target is { } nextTarget && visited.Add(nextTarget))
                            {
                                queue.Enqueue(nextTarget);
                            }
                        }

                        break;

                    default:
                        return ineligible;
                }
            }

            if (primaryPool is null)
            {
                if (this.controlPoolName is { } ctrlName && this.poolKernels.TryGetValue(ctrlName, out var ctrlKernel))
                {
                    return new KernelGraphEligibility(true, ctrlKernel.PoolName, ctrlKernel.ConfiguredPendingLimits, ctrlKernel.ConfiguredAllocationLimits, hasCompensations, hasEmittingTerminalEnd);
                }

                var firstKernel = this.poolKernels.Values.FirstOrDefault();
                return firstKernel is null
                    ? ineligible
                    : new KernelGraphEligibility(true, firstKernel.PoolName, firstKernel.ConfiguredPendingLimits, firstKernel.ConfiguredAllocationLimits, hasCompensations, hasEmittingTerminalEnd);
            }

            return new KernelGraphEligibility(true, primaryPool, primaryPending, primaryLimits!.Value, hasCompensations, hasEmittingTerminalEnd);
        }
        finally
        {
            activeWorkflowStack.Remove(workflowKey);
        }
    }

    internal void NotifyRunCancelled(WorkflowRunIdentity run)
    {
        foreach (var lease in this.activeLeases.Values)
        {
            if (string.Equals(lease.Tenant, run.Tenant, StringComparison.Ordinal) &&
                string.Equals(lease.WorkflowName, run.Workflow.Name, StringComparison.Ordinal) &&
                lease.WorkflowVersion == run.Workflow.Version &&
                string.Equals(lease.Scope, run.Scope, StringComparison.Ordinal))
            {
                lease.Cancel();
            }
        }

        if (this.isReady && this.CurrentGeneration is { } owner)
        {
            var token = owner.Token;
            _ = owner.Run(() => this.SweepAllPoolsAsync(reclaimExpired: false, token));
        }
    }

    internal ValueTask<int> ObserveScopeModeAsync(VersionedKey workflow, int currentMode, CancellationToken cancellationToken)
    {
        var tracker = this.scopeModeTrackers.GetOrAdd(workflow, static _ => new ScopeModeTracker());
        if (tracker.TryObserveFast(currentMode, out int observed))
        {
            return ValueTask.FromResult(observed);
        }

        return this.ObserveScopeModeSlowAsync(tracker, workflow, currentMode, cancellationToken);
    }

    internal void RecordDocumentScopeMode(VersionedKey workflow)
    {
        var tracker = this.scopeModeTrackers.GetOrAdd(workflow, static _ => new ScopeModeTracker());
        tracker.RecordMode(8);
    }

    private async ValueTask<int> ObserveScopeModeSlowAsync(
        ScopeModeTracker tracker,
        VersionedKey workflow,
        int currentMode,
        CancellationToken cancellationToken)
    {
        if (this.dataSource is not { } source || this.documentStore is not { } store)
        {
            tracker.RecordMode(currentMode);
            return currentMode;
        }

        return await tracker.InitializeAndObserveAsync(
            source,
            store.Options.DatabaseSchemaName,
            workflow,
            currentMode,
            cancellationToken);
    }

    private sealed class ScopeModeTracker
    {
        private readonly SemaphoreSlim initGate = new(1, 1);
        private int modes;
        private volatile bool initialized;

        public bool TryObserveFast(int currentMode, out int observed)
        {
            if (!this.initialized)
            {
                observed = 0;
                return false;
            }

            observed = Interlocked.Or(ref this.modes, currentMode) | currentMode;
            return true;
        }

        public void RecordMode(int mode) => Interlocked.Or(ref this.modes, mode);

        public async Task<int> InitializeAndObserveAsync(
            NpgsqlDataSource dataSource,
            string serviceSchema,
            VersionedKey workflow,
            int currentMode,
            CancellationToken cancellationToken)
        {
            if (this.TryObserveFast(currentMode, out int fast))
            {
                return fast;
            }

            await this.initGate.WaitAsync(cancellationToken);
            try
            {
                if (!this.initialized)
                {
                    int persisted = await EmbeddedWorkflowKernelStore.ProbeObservedScopeModesAsync(
                        dataSource,
                        serviceSchema,
                        workflow.Name,
                        workflow.Version,
                        cancellationToken);
                    Interlocked.Or(ref this.modes, persisted);
                    this.initialized = true;
                }

                return Interlocked.Or(ref this.modes, currentMode) | currentMode;
            }
            finally
            {
                this.initGate.Release();
            }
        }
    }

    internal async Task SweepPoolAsync(
        string pool,
        bool reclaimExpired,
        CancellationToken cancellationToken,
        bool checkTimedHorizon = false)
    {
        if (!this.poolKernels.TryGetValue(pool, out var poolKernel))
        {
            return;
        }

        this.pendingResweepPools.AddOrUpdate(
            pool,
            (checkTimedHorizon, reclaimExpired),
            (_, prior) => (prior.Timed || checkTimedHorizon, prior.Reclaim || reclaimExpired));
        if (!await this.sweepGate.WaitAsync(0, cancellationToken))
        {
            return;
        }

        while (true)
        {
            try
            {
                await this.DrainPendingPoolResweepsUnderGateAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception error)
            {
                LogKernelSweepFailure(logger, pool, error);
                poolKernel.ArmLocalWakeTimer(clock.GetUtcNow().AddSeconds(1), notifyPeers: false);
            }
            finally
            {
                this.sweepGate.Release();
            }

            if (cancellationToken.IsCancellationRequested ||
                this.pendingResweepPools.IsEmpty ||
                !await this.sweepGate.WaitAsync(0, cancellationToken))
            {
                break;
            }
        }
    }

    private async Task DrainPendingPoolResweepsUnderGateAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested && !this.pendingResweepPools.IsEmpty)
        {
            foreach (var entry in this.pendingResweepPools)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                if (!this.pendingResweepPools.TryRemove(entry.Key, out var pending))
                {
                    continue;
                }

                if (!this.poolKernels.TryGetValue(entry.Key, out var pk))
                {
                    continue;
                }

                try
                {
                    await this.SweepSinglePoolCoreAsync(pk, pending.Reclaim, cancellationToken, refreshTimedHorizon: pending.Timed);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error)
                {
                    LogKernelSweepFailure(logger, pk.PoolName, error);
                    pk.ArmLocalWakeTimer(clock.GetUtcNow().AddSeconds(1), notifyPeers: false);
                }
            }
        }
    }

    private async Task SweepAllPoolsAsync(bool reclaimExpired, CancellationToken cancellationToken)
    {
        try
        {
            await this.sweepGate.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        while (true)
        {
            try
            {
                foreach (var poolKernel in this.poolKernels.Values)
                {
                    try
                    {
                        this.pendingResweepPools.TryRemove(poolKernel.PoolName, out var pending);
                        await this.SweepSinglePoolCoreAsync(poolKernel, reclaimExpired || pending.Reclaim, cancellationToken, refreshTimedHorizon: true);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception error)
                    {
                        LogKernelSweepFailure(logger, poolKernel.PoolName, error);
                        poolKernel.ArmLocalWakeTimer(clock.GetUtcNow().AddSeconds(1), notifyPeers: false);
                    }
                }

                reclaimExpired = false;
                await this.DrainPendingPoolResweepsUnderGateAsync(cancellationToken);
            }
            finally
            {
                this.sweepGate.Release();
            }

            if (cancellationToken.IsCancellationRequested ||
                this.pendingResweepPools.IsEmpty ||
                !await this.sweepGate.WaitAsync(0, cancellationToken))
            {
                break;
            }
        }
    }

    private enum PayloadReconstructionStatus
    {
        Success,
        UnknownActivation,
        InvalidState,
        NoLocalSlot,
        RestingPosition,
    }

    /// <summary>
    /// The resident payload of a granted run that rests at a position that is not a dispatch: a child or a fork arm
    /// that was inserted at a wait, at a composition or before its entry, or a run whose host stopped before it left
    /// such a position. The host plans the position under the lease and commits it as the next transition of the run.
    /// </summary>
    /// <param name="Step">The claimed run with its state.</param>
    internal sealed record KernelRestingRun(WorkflowKernel.RecoveredStep Step);

    /// <summary>What happened to a run that rested at a position that is not a dispatch.</summary>
    private enum RestingEntry
    {
        /// <summary>The run did not leave the position. The caller gives back its place.</summary>
        Stayed,

        /// <summary>The run left the position and gave back its place in the store. The caller gives back the local slot.</summary>
        Left,

        /// <summary>The run ended through the finish of the lane, which gave back its place and the local slot.</summary>
        EndedOnLane,
    }

    private async Task SweepSinglePoolCoreAsync(
        EmbeddedPoolKernel poolKernel,
        bool reclaimExpired,
        CancellationToken cancellationToken,
        bool refreshTimedHorizon = false)
    {
        if (!this.isReady)
        {
            return;
        }

        bool inspectTimed = reclaimExpired || refreshTimedHorizon || poolKernel.HasPotentialTimedWaits;
        if (inspectTimed)
        {
            await this.DrainDueSleepsOnPoolAsync(poolKernel, cancellationToken);
        }

        if (reclaimExpired)
        {
            int room = poolKernel.SlotTracker.AvailableSlots;
            if (room > 0)
            {
                List<(WorkflowKernel.RecoveredStep Step, PayloadReconstructionStatus Status)>? deferredCleanup = null;
                try
                {
                    _ = await poolKernel.ClaimExpiredLeasesAsync(
                        cancellationToken,
                        Math.Min(room, 64),
                        room,
                        step =>
                        {
                            Guid newLeaseId = step.Grant.Lease?.LeaseId ?? Guid.Empty;
                            if (this.activeLeases.TryGetValue(step.Grant.WorkId, out var staleLease) && staleLease.LeaseId != newLeaseId)
                            {
                                staleLease.Cancel();
                            }

                            var status = this.TryReconstructRecoveredStepPayload(step, out var hydrated);
                            if (status == PayloadReconstructionStatus.RestingPosition)
                            {
                                step.Grant.ResidentPayload = new KernelRestingRun(step);
                                if (!poolKernel.TryDispatchClaimedStep(step.Grant))
                                {
                                    (deferredCleanup ??= []).Add((step, PayloadReconstructionStatus.NoLocalSlot));
                                }

                                return;
                            }

                            if (status != PayloadReconstructionStatus.Success || hydrated is null)
                            {
                                (deferredCleanup ??= []).Add((step, status));
                                return;
                            }

                            step.Grant.ResidentPayload = hydrated;
                            if (!poolKernel.TryDispatchClaimedStep(step.Grant))
                            {
                                (deferredCleanup ??= []).Add((step, PayloadReconstructionStatus.NoLocalSlot));
                            }
                        });
                }
                finally
                {
                    if (deferredCleanup is not null)
                    {
                        for (int i = 0; i < deferredCleanup.Count; i++)
                        {
                            var (step, status) = deferredCleanup[i];
                            if (status is PayloadReconstructionStatus.UnknownActivation or PayloadReconstructionStatus.NoLocalSlot)
                            {
                                await this.ReexpireUndispatchedClaimAsync(step);
                            }
                            else if (step.Grant.Lease is { } lostLease)
                            {
                                _ = await poolKernel.ReleaseKernelSlotAsync(step.Grant.Tenant, step.Grant.WorkId, lostLease.LeaseId);
                            }
                        }
                    }
                }
            }
        }

        int available = poolKernel.SlotTracker.AvailableSlots;
        if (available > 0 && this.drain is not { IsAccepting: false })
        {
            int reserved = poolKernel.SlotTracker.TryReserve(Math.Min(available, 128));
            if (reserved > 0)
            {
                int dispatched = 0;
                try
                {
                    var queued = await poolKernel.ClaimQueuedLeasesAsync(
                        poolKernel.ConfiguredPendingLimits,
                        poolKernel.ConfiguredAllocationLimits,
                        reserved,
                        cancellationToken);
                    poolKernel.RecordQueuedStartsClaimed(queued.Count);
                    for (int i = 0; i < queued.Count; i++)
                    {
                        var qStep = queued[i];
                        var status = this.TryReconstructRecoveredStepPayload(qStep, out var hydrated);
                        qStep.Grant.ResidentPayload = status == PayloadReconstructionStatus.RestingPosition ? new KernelRestingRun(qStep) : hydrated;
                        if (status == PayloadReconstructionStatus.RestingPosition)
                        {
                            if (poolKernel.DispatchWithAlreadyReservedSlot(qStep.Grant))
                            {
                                dispatched++;
                            }

                            continue;
                        }

                        if (status != PayloadReconstructionStatus.Success || hydrated is null)
                        {
                            if (status == PayloadReconstructionStatus.UnknownActivation)
                            {
                                await this.ReexpireUndispatchedClaimAsync(qStep);
                            }
                            else if (qStep.Grant.Lease is { } badLease)
                            {
                                _ = await poolKernel.ReleaseKernelSlotAsync(qStep.Grant.Tenant, qStep.Grant.WorkId, badLease.LeaseId);
                            }

                            continue;
                        }

                        if (poolKernel.DispatchWithAlreadyReservedSlot(qStep.Grant))
                        {
                            dispatched++;
                        }
                    }
                }
                finally
                {
                    int unused = reserved - dispatched;
                    if (unused > 0)
                    {
                        poolKernel.SlotTracker.Release(unused);
                    }
                }
            }
        }

        if (inspectTimed)
        {
            await this.RefreshPoolTimedWakeHorizonAsync(poolKernel, cancellationToken);
        }
    }

    private async Task DrainDueSleepsOnPoolAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        if (this.activations is null)
        {
            return;
        }

        while (!cancellationToken.IsCancellationRequested)
        {
            var dueWaits = await poolKernel.ClaimDueWaitsAsync(poolKernel.PoolName, 64, cancellationToken);
            if (dueWaits.Count == 0)
            {
                break;
            }

            var waitHost = this.CreateWaitHost(poolKernel);
            for (int i = 0; i < dueWaits.Count; i++)
            {
                try
                {
                    await EmbeddedWorkflowKernelStore.ApplyDueKernelWaitAsync(waitHost, dueWaits[i], clock.GetUtcNow(), cancellationToken);
                }
                catch (Exception error) when (error is not OperationCanceledException)
                {
                    LogKernelSweepFailure(logger, poolKernel.PoolName, error);
                }
            }

            if (dueWaits.Count < 64)
            {
                break;
            }
        }
    }

    private async Task RefreshPoolTimedWakeHorizonAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        var activeSnapshot = this.activeLeases.Values.Where(static entry => !entry.IsCanceled).Select(static entry => (entry.WorkId, entry.LeaseId)).ToArray();
        var horizon = await poolKernel.ReadTimedHorizonAsync(
            poolKernel.PoolName,
            [.. activeSnapshot.Select(static item => item.WorkId)],
            [.. activeSnapshot.Select(static item => item.LeaseId)],
            cancellationToken);
        poolKernel.ReclaimAtWake = horizon.LeaseExpiresAt is not null;
        DateTimeOffset? earliest = horizon switch
        {
            { DueAt: { } due, LeaseExpiresAt: { } lease } => due < lease ? due : lease,
            { DueAt: { } due } => due,
            { LeaseExpiresAt: { } lease } => lease,
            _ => null,
        };
        if (earliest is not { } dueAt)
        {
            poolKernel.ClearPotentialTimedWaits();
            return;
        }

        poolKernel.RecordTimedWaitParked();
        DateTimeOffset now = clock.GetUtcNow();
        DateTimeOffset target = dueAt <= now ? now + TimeSpan.FromMilliseconds(15) : dueAt + TimeSpan.FromMilliseconds(15);
        poolKernel.ArmLocalWakeTimer(target, notifyPeers: false);
    }

    /// <summary>
    /// Puts a claimed lease back in the past when this host has no free slot to run it.
    /// Deleting the slot would leave the run with nothing for the next host to resume.
    /// </summary>
    private async Task ReexpireUndispatchedClaimAsync(WorkflowKernel.RecoveredStep step)
    {
        if (this.dataSource is null || step.Grant.Lease is not { } lease)
        {
            return;
        }

        using var cts = new CancellationTokenSource();
        await ExpireOwnedLeasesAsync(
            this.dataSource,
            [
                new ActiveKernelLease(
                    step.Grant.Tenant,
                    step.Run.WorkflowName,
                    step.Run.WorkflowVersion,
                    step.Run.Scope,
                    step.Grant.WorkId,
                    lease.LeaseId,
                    cts),
            ]);
    }

    /// <summary>Gives the resident payload of a run that a lane claimed from the queue: its step, or the run itself when it rests at a position that is not a dispatch.</summary>
    internal object? HydrateQueuedGrant(WorkflowKernel.RecoveredStep step) =>
        this.TryReconstructRecoveredStepPayload(step, out var payload) switch
        {
            PayloadReconstructionStatus.Success => payload,
            PayloadReconstructionStatus.RestingPosition => new KernelRestingRun(step),
            _ => null,
        };

    /// <summary>
    /// Tells every pool of this host, and its peers, that a run-ready row can be due now. A child or a fork arm that
    /// ends writes the wake of its parent in its own commit, in the pool of the parent, and the host that ended the
    /// child does not know that pool.
    /// </summary>
    internal void HintParentWake()
    {
        if (!this.isReady)
        {
            return;
        }

        DateTimeOffset now = clock.GetUtcNow();
        foreach (var pool in this.poolKernels.Values)
        {
            pool.RecordTimedWaitParked();
            pool.ArmLocalWakeTimer(now, notifyPeers: true);
        }
    }

    /// <summary>
    /// Sends the planned start of children or arms under the step lease of the parent, with no transaction of the host
    /// open, and tells the pools of the new runs.
    /// </summary>
    private async Task<bool> TryStartKernelChildrenAsync(
        EmbeddedPoolKernel poolKernel,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        Guid workId,
        Guid leaseId,
        EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children,
        CancellationToken cancellationToken)
    {
        var started = await EmbeddedWorkflowKernelStore.StartKernelChildrenAsync(
            poolKernel,
            this.dataSource,
            this.documentStore!.Options.DatabaseSchemaName,
            poolKernel.PoolName,
            tenant,
            run,
            expectedRevision,
            new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(workId), WorkflowKernel.LeaseId.From(leaseId)),
            children,
            callerTransaction: null,
            cancellationToken);
        if (!started.Applied)
        {
            return false;
        }

        await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(children.Wakes, error => LogKernelSweepFailure(logger, "outbox-flush", error));
        EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(this, started);
        return true;
    }

    /// <summary>
    /// Plans a granted run that rests at a position that is not a dispatch, and commits that position under the lease
    /// as the next transition of the run: a wait through <c>register_wait_v1</c>, children or a fork through
    /// <c>start_children_v1</c>, and an end with its settlement.
    /// </summary>
    /// <remarks>
    /// A child or a fork arm whose first position is not a dispatch is inserted this way by its parent (DR-8), and the
    /// pool that claims its start row comes here. A run with no node is a child that the parent inserted before its
    /// entry: the walk starts at the entry of its workflow. The plan runs before the kernel call, with no transaction
    /// open. A plan that fails moves the run to <c>ReviewRequired</c> through the finish of the lane, with the evidence
    /// as a side record (DR-5), so the run-ready row is not claimed again after each lease.
    /// </remarks>
    /// <returns>
    /// <see cref="RestingEntry.Left"/> when the run left the position and gave back its place in the store,
    /// <see cref="RestingEntry.EndedOnLane"/> when it ended through the finish of the lane, which gave back the local slot, and
    /// <see cref="RestingEntry.Stayed"/> when it did not leave.
    /// </returns>
    private async Task<RestingEntry> EnterRestingKernelRunAsync(
        EmbeddedPoolKernel poolKernel,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        WorkflowKernel.RecoveredStep step,
        Action onEndedOnLane,
        CancellationToken cancellationToken)
    {
        if (this.activations is null || this.dataSource is null || this.documentStore is null)
        {
            return RestingEntry.Stayed;
        }

        var identity = new WorkflowRunIdentity(
            grant.Tenant, step.Run.Scope, step.Run.Generation, new VersionedKey(step.Run.WorkflowName, step.Run.WorkflowVersion), step.Run.GraphDigest)
        {
            ActivationId = step.Run.DeploymentId,
        };
        DateTimeOffset now = clock.GetUtcNow();
        var execution = DurableCoordinator.CreateKernelExecutionStatic(this.activations, identity, step.RunOriginJson, now);
        if (execution is null)
        {
            return RestingEntry.Stayed;
        }

        using var stateDocument = JsonDocument.Parse(step.StateJson);
        JsonElement state = stateDocument.RootElement.Clone();
        var loops = string.IsNullOrWhiteSpace(step.LoopsJson) || step.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(step.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32) ?? ImmutableDictionary<string, int>.Empty;
        DurableCoordinator.EmbeddedKernelTransition? transition;
        EmbeddedWorkflowKernelStore.KernelCompositionPlan? composition = null;
        try
        {
            if (string.IsNullOrWhiteSpace(step.CurrentNode))
            {
                var entry = DurableCoordinator.ResolveKernelCursorStatic(execution, execution.Table.Entry, state, loops, stateAlreadyCloned: true);
                transition = DurableCoordinator.PlanResolvedKernelCursorStatic(
                    execution, this.routes, step.Revision, identity, entry.Node, entry.State, entry.Iterations, now,
                    terminalEndNode: entry.End, terminalChildCall: EmbeddedWorkflowKernelStore.TryExtractChildCallId(identity.Scope));
            }
            else
            {
                transition = DurableCoordinator.PlanResolvedKernelCursorStatic(execution, this.routes, step.Revision, identity, step.CurrentNode, state, loops, now);
            }

            if (transition is not null && EmbeddedWorkflowKernelStore.EntersComposition(transition))
            {
                composition = EmbeddedWorkflowKernelStore.PlanKernelComposition(
                    this.activations, this.routes, rootServices.GetService<DurableTerminalMessages>(), poolKernel.PoolName, step.Revision, step.RunOriginJson,
                    transition, now);
            }
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            transition = DurableCoordinator.ReviewEmbeddedKernelDecision(
                step.Revision,
                identity,
                step.RunOriginJson,
                state,
                loops,
                WorkflowKernel.DecisionFailure.Of(
                    error,
                    WorkflowKernel.DecisionInputKind.Position,
                    step.CurrentNode ?? execution.Table.Entry ?? string.Empty,
                    "position:" + step.Revision.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                now);
        }

        if (transition is null)
        {
            return RestingEntry.Stayed;
        }

        IReadOnlyList<IOutboxFlushHandle>? foldedWakes = null;
        if (transition.Failure is null && EmbeddedWorkflowKernelStore.EntersComposition(transition))
        {
            if (composition is EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children)
            {
                return await this.TryStartKernelChildrenAsync(
                    poolKernel, grant.Tenant, step.Run, step.Revision, grant.WorkId, lease.LeaseId, children, cancellationToken)
                    ? RestingEntry.Left
                    : RestingEntry.Stayed;
            }

            if (composition is not EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded folded)
            {
                return RestingEntry.Stayed;
            }

            transition = folded.Transition;
            foldedWakes = folded.Wakes;
        }

        if (transition.HasDispatch)
        {
            if (transition.NextNode is null)
            {
                return RestingEntry.Stayed;
            }

            var applied = await EmbeddedWorkflowKernelStore.CommitKernelTransitionAsync(
                poolKernel,
                poolKernel.PoolName,
                grant.Tenant,
                step.Run,
                step.Revision,
                new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId)),
                transition,
                extraRecords: [],
                callerTransaction: null,
                cancellationToken);
            if (!applied.Applied)
            {
                return RestingEntry.Stayed;
            }

            if (foldedWakes is { Count: > 0 })
            {
                await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(foldedWakes, error => LogKernelSweepFailure(logger, "outbox-flush", error));
            }

            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(this, applied);
            return RestingEntry.Left;
        }

        if (transition.NextNode is { } waitNode)
        {
            var waitHost = this.CreateWaitHost(poolKernel);
            var registered = await EmbeddedWorkflowKernelStore.RegisterKernelWaitAsync(
                poolKernel,
                poolKernel.PoolName,
                grant.Tenant,
                step.Run,
                step.Revision,
                new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId)),
                transition,
                callerTransaction: null,
                cancellationToken);
            if (registered is null)
            {
                return RestingEntry.Stayed;
            }

            if (foldedWakes is { Count: > 0 })
            {
                await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(foldedWakes, error => LogKernelSweepFailure(logger, "outbox-flush", error));
            }

            if (transition.WaitKind == KernelWaitKind.Approval && waitHost.RecordHistory)
            {
                await EmbeddedWorkflowKernelStore.RecordKernelWaitHistoryAsync(
                    waitHost, identity, "ApprovalOpened", waitNode, registered.Now, transition.PreparedInvocationId ?? Guid.Empty, null, cancellationToken);
            }

            await EmbeddedWorkflowKernelStore.ConsumeBufferedKernelSignalsAsync(
                waitHost, grant.Tenant, step.Run, identity, registered.Revision.Value, waitNode, transition.StateElement, transition.LoopIterations,
                step.RunOriginJson, registered.BufferedSignal, registered.Now, cancellationToken);
            return RestingEntry.Left;
        }

        var terminalMessage = this.HasEmittingTerminalEnd(step.Run.DeploymentId, step.Run.WorkflowName, step.Run.WorkflowVersion, transition.TerminalEndNode)
            ? await this.StageKernelTerminalMessageAsync(poolKernel, transition, step.RunOriginJson ?? string.Empty, grant.InvocationId, cancellationToken)
            : null;
        bool ended = await poolKernel.EnqueueFusedTerminalStepAsync(
            grant, grant, lease, step.Run, previousResultReference: string.Empty, transition, fromDispatcherWorker: true, CancellationToken.None);
        if (!ended)
        {
            return RestingEntry.Stayed;
        }

        onEndedOnLane();

        if (foldedWakes is { Count: > 0 })
        {
            await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(foldedWakes, error => LogKernelSweepFailure(logger, "outbox-flush", error));
        }

        if (terminalMessage is { } staged)
        {
            await this.CompleteKernelTerminalMessageAsync(poolKernel, transition, staged, CancellationToken.None);
        }

        if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(step.Run.Scope))
        {
            this.HintParentWake();
        }

        return RestingEntry.EndedOnLane;
    }

    internal EmbeddedKernelStepPayload? TryReconstructRecoveredStepPayload(WorkflowKernel.RecoveredStep step) =>
        this.TryReconstructRecoveredStepPayload(step, out var payload) == PayloadReconstructionStatus.Success
            ? payload
            : null;

    private PayloadReconstructionStatus TryReconstructRecoveredStepPayload(
        WorkflowKernel.RecoveredStep step,
        out EmbeddedKernelStepPayload? payload)
    {
        if (this.activations is null)
        {
            payload = null;
            return PayloadReconstructionStatus.InvalidState;
        }

        var activation = WorkflowProgramResolver.For(this.activations).FindPinnedActivation(step.Grant.Tenant, step.Run.DeploymentId, step.Run.GraphDigest);
        if (activation is null)
        {
            payload = null;
            return PayloadReconstructionStatus.UnknownActivation;
        }

        if (string.IsNullOrWhiteSpace(step.CurrentNode))
        {
            payload = null;
            return EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(step.Run.Scope) && step.Revision == 1
                ? PayloadReconstructionStatus.RestingPosition
                : PayloadReconstructionStatus.InvalidState;
        }

        if (string.IsNullOrWhiteSpace(step.EffectScope))
        {
            payload = null;
            return activation.FindWorkflow(new VersionedKey(step.Run.WorkflowName, step.Run.WorkflowVersion)) is { } restingTable
                && restingTable.Nodes.GetValueOrDefault(step.CurrentNode) is { Kind: not NodeKind.Dispatch }
                    ? PayloadReconstructionStatus.RestingPosition
                    : PayloadReconstructionStatus.InvalidState;
        }

        var runIdentity = new WorkflowRunIdentity(
            step.Grant.Tenant,
            step.Run.Scope,
            step.Run.Generation,
            new VersionedKey(step.Run.WorkflowName, step.Run.WorkflowVersion),
            step.Run.GraphDigest)
        {
            ActivationId = step.Run.DeploymentId,
        };

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(step.RunOriginJson)
            ? null
            : JsonSerializer.Deserialize(step.RunOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? new WorkflowActivationInputs(origin.CapturedAt, origin.FactsJson)
            : new WorkflowActivationInputs(step.Grant.AdmittedAt, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;

        EmbeddedKernelStagedDispatch? staged = string.IsNullOrWhiteSpace(step.StagedJson)
            ? null
            : JsonSerializer.Deserialize(step.StagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

        using var stateDoc = JsonDocument.Parse(step.StateJson);
        JsonElement state = stateDoc.RootElement.Clone();
        var loops = string.IsNullOrWhiteSpace(step.LoopsJson) || step.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(step.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

        Guid cursorId = staged?.CursorId ?? step.Grant.InvocationId;
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            this.activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: null,
            ingressActor: origin?.IngressActor);
        if (staged is { RollbackId: { } rbId, CompensationStepOrd: { } compOrd, CompensationOriginalInvocationId: { } origInv })
        {
            var compCtx = new CompensationContext(
                origInv.ToString("N"),
                staged.CompensationEffectId ?? string.Empty,
                rbId,
                compOrd,
                step.CurrentNode);
            DateTimeOffset compDeadline = staged.DeadlineUtc is { } dlText &&
                DateTimeOffset.TryParse(dlText, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDl)
                    ? parsedDl
                    : step.Grant.AdmittedAt.AddHours(1);
            int compAttempt = Math.Max(1, staged.CompensationAttempt ?? (step.Attempt + 1));
            var compPrepared = plan.Planner.PrepareCompensation(
                runIdentity,
                step.CurrentNode,
                cursorId,
                state,
                compCtx,
                compDeadline,
                compAttempt);
            Guid compInvId = staged.InvocationId != Guid.Empty ? staged.InvocationId : step.Grant.InvocationId;
            var compIntent = compPrepared with
            {
                InvocationId = compInvId,
                OperationKey = staged.OperationKey ?? compPrepared.OperationKey,
            };
            Guid compEffectId = Guid.TryParseExact(step.EffectScope, "N", out var parsedCompEff) ? parsedCompEff : step.Grant.WorkId;
            payload = new EmbeddedKernelStepPayload(
                runIdentity,
                inputs,
                origin?.IngressActor,
                workClass,
                step.Revision,
                state,
                loops,
                compIntent,
                compEffectId,
                step.EffectScope,
                compAttempt,
                CompensationStaged: staged);
            return PayloadReconstructionStatus.Success;
        }

        var currentNode = plan.Table.Nodes.GetValueOrDefault(step.CurrentNode);
        if (currentNode is not { Kind: NodeKind.Dispatch })
        {
            payload = null;
            return currentNode is null ? PayloadReconstructionStatus.InvalidState : PayloadReconstructionStatus.RestingPosition;
        }

        var prepared = plan.Planner.Prepare(runIdentity, step.CurrentNode, cursorId, state);
        Guid invocationId = staged?.InvocationId is { } sInv && sInv != Guid.Empty ? sInv : step.Grant.InvocationId;
        string operationKey = staged?.OperationKey ?? prepared.OperationKey;
        var intent = prepared with
        {
            InvocationId = invocationId,
            OperationKey = operationKey,
        };

        Guid effectId = staged?.InheritedEffectId
            ?? (Guid.TryParseExact(step.EffectScope, "N", out var parsedEffect) ? parsedEffect : step.Grant.WorkId);
        payload = new EmbeddedKernelStepPayload(
            runIdentity,
            inputs,
            origin?.IngressActor,
            workClass,
            step.Revision,
            state,
            loops,
            intent,
            effectId,
            step.EffectScope,
            Math.Max(1, step.Attempt + 1),
            EffectTransfer: staged?.EffectTransfer);
        return PayloadReconstructionStatus.Success;
    }

    private void SpawnKernelGrant(EmbeddedPoolKernel poolKernel, AllocatedWorkGrant grant)
    {
        var token = this.executionCts?.Token ?? CancellationToken.None;
        long executionId = Interlocked.Increment(ref this.nextExecutionId);
        Task task = this.RunKernelGrantAsync(poolKernel, grant, executionId, token);
        if (!task.IsCompleted)
        {
            this.runningTasks[executionId] = task;
            if (task.IsCompleted)
            {
                this.runningTasks.TryRemove(executionId, out _);
            }
        }
    }

    private async Task RunKernelGrantAsync(
        EmbeddedPoolKernel initialPoolKernel,
        AllocatedWorkGrant initialRootGrant,
        long executionId,
        CancellationToken stoppingToken)
    {
        EmbeddedPoolKernel poolKernel = initialPoolKernel;
        AllocatedWorkGrant rootGrant = initialRootGrant;
        bool localSlotOwned = true;
        var currentGrant = rootGrant;
        var currentLease = rootGrant.Lease!;
        using var leaseCts = stoppingToken.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(stoppingToken)
            : new CancellationTokenSource();
        ActiveKernelLease? trackedLease = null;
        WorkflowKernel.Run? cachedKernelRun = null;
        WorkflowActivation? cachedRunActivation = null;
        KernelGraphEligibility? cachedRunEligibility = null;
        bool stepExecutorAlreadyClonesResult = this.stepExecutor is InProcessStepExecutor;

        try
        {
            while (true)
            {
                if (currentGrant.ResidentPayload is KernelRestingRun resting)
                {
                    switch (await this.EnterRestingKernelRunAsync(poolKernel, currentGrant, currentLease, resting.Step, () => localSlotOwned = false, stoppingToken))
                    {
                        case RestingEntry.Left:
                            localSlotOwned = false;
                            poolKernel.SlotTracker.Release(1);
                            this.TriggerTimedPoolSweep(poolKernel.PoolName);
                            break;
                        case RestingEntry.EndedOnLane:
                            localSlotOwned = false;
                            break;
                        case RestingEntry.Stayed:
                            _ = await poolKernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId);
                            break;
                        default:
                            throw new UnreachableException();
                    }

                    return;
                }

                var payload = currentGrant.ResidentPayload as EmbeddedKernelStepPayload;
                if (payload is null || payload.Intent.Executable is not { } executable)
                {
                    _ = await poolKernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId);
                    return;
                }

                var kernelRun = cachedKernelRun ??= new WorkflowKernel.Run(
                    payload.RunIdentity.Workflow.Name,
                    payload.RunIdentity.Workflow.Version,
                    payload.RunIdentity.Scope,
                    payload.RunIdentity.ActivationId!,
                    payload.RunIdentity.GraphDigest,
                    payload.RunIdentity.Generation);

                if (trackedLease is null)
                {
                    trackedLease = new ActiveKernelLease(
                        currentGrant.Tenant,
                        kernelRun.WorkflowName,
                        kernelRun.WorkflowVersion,
                        kernelRun.Scope,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        leaseCts);
                    this.activeLeases[currentGrant.WorkId] = trackedLease;
                }
                else if (trackedLease.WorkId != currentGrant.WorkId)
                {
                    this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveKernelLease>(trackedLease.WorkId, trackedLease));
                    trackedLease = new ActiveKernelLease(
                        currentGrant.Tenant,
                        kernelRun.WorkflowName,
                        kernelRun.WorkflowVersion,
                        kernelRun.Scope,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        leaseCts);
                    this.activeLeases[currentGrant.WorkId] = trackedLease;
                }
                else
                {
                    trackedLease.LeaseId = currentLease.LeaseId;
                    trackedLease.InTransition = false;
                }

                int maxAttempts = Math.Max(1, payload.Intent.AuthoredRetry?.MaxAttempts ?? 1);
                ReadOnlyMemory<byte> inputBytes = ImmutableCollectionsMarshal.AsArray(payload.Intent.InputBytes);
                var now = clock.GetUtcNow();
                int executedAttempts = 1;
                StepExecutionOutcome stepOutcome;
                if (maxAttempts > 1 && payload.Attempt > maxAttempts)
                {
                    executedAttempts = maxAttempts;
                    var deadline = now.Add(payload.Intent.ExecutionTimeout ?? this.executionTimeout);
                    stepOutcome = new StepExecutionOutcome
                    {
                        Outcome = this.IsKernelStepEffectFree(payload, currentGrant.WorkId, inputBytes, deadline)
                            ? new AllocationOutcome(
                                AllocationOutcomeKind.Failed,
                                Reason: "Isolated worker stopped before producing a successful result.")
                            : new AllocationOutcome(
                                AllocationOutcomeKind.ReviewRequired,
                                Reason: "Isolated worker effect requires reconciliation."),
                    };
                }
                else if (currentGrant.RecoveredAttempt is null &&
                    (currentGrant.AdmittedAt >= payload.Intent.AdmissionDeadline || now >= payload.Intent.AdmissionDeadline))
                {
                    stepOutcome = new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"),
                    };
                }
                else if (payload.EffectTransfer is { } pinnedTransfer &&
                    this.effectPlan is not null &&
                    !this.customEffectReconciler &&
                    !this.MatchesPinnedKernelEffectTransfer(
                        payload,
                        currentGrant.WorkId,
                        inputBytes,
                        now.Add(payload.Intent.ExecutionTimeout ?? this.executionTimeout),
                        pinnedTransfer))
                {
                    stepOutcome = new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(
                            AllocationOutcomeKind.ReviewRequired,
                            Reason: "The replacement worker has lost the original pinned effect plan."),
                    };
                }
                else
                {
                    while (true)
                    {
                        now = clock.GetUtcNow();
                        var deadline = now.Add(payload.Intent.ExecutionTimeout ?? this.executionTimeout);
                        var attemptId = Guid.CreateVersion7();
                        var request = new StepExecutionRequest
                        {
                            Address = payload.Intent.Address,
                            WorkId = currentGrant.WorkId,
                            LeaseId = currentLease.LeaseId,
                            AttemptId = attemptId,
                            EffectId = payload.EffectId,
                            ActivationId = payload.RunIdentity.ActivationId!,
                            GraphDigest = payload.RunIdentity.GraphDigest,
                            Executable = executable,
                            OperationKey = payload.Intent.OperationKey,
                            InputSchema = payload.Intent.InputSchema,
                            InputUtf8 = inputBytes,
                            ResultSchema = payload.Intent.ResultSchema,
                            ExecutionDeadline = deadline,
                        };

                        leaseCts.Token.ThrowIfCancellationRequested();
                        if (this.drain is { IsAccepting: false })
                        {
                            await ExpireOwnedLeasesAsync(this.dataSource!, [trackedLease]);
                            return;
                        }

                        stepOutcome = await this.stepExecutor!.ExecuteAsync(request, leaseCts.Token);
                        executedAttempts = maxAttempts > 1 ? payload.Attempt : Math.Max(1, payload.Attempt);
                        if (stepOutcome.YieldRecheckAt is not null)
                        {
                            break;
                        }

                        if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.Failed &&
                            !this.IsKernelStepEffectFree(payload, currentGrant.WorkId, inputBytes, deadline, attemptId))
                        {
                            stepOutcome = new StepExecutionOutcome
                            {
                                Outcome = new AllocationOutcome(
                                    AllocationOutcomeKind.ReviewRequired,
                                    Reason: "Isolated worker effect requires reconciliation."),
                            };
                            break;
                        }

                        if (stepOutcome.Outcome.Kind != AllocationOutcomeKind.Failed ||
                            stepOutcome.IsFinalFailure ||
                            payload.Attempt >= maxAttempts)
                        {
                            break;
                        }

                        if (payload.Intent.AuthoredRetry?.Delay is { Ticks: > 0 } retryDelay)
                        {
                            DateTimeOffset retryNow = clock.GetUtcNow();
                            DateTimeOffset wakeAtUtc = retryDelay < DateTimeOffset.MaxValue - retryNow
                                ? retryNow + retryDelay
                                : DateTimeOffset.MaxValue;
                            trackedLease.InTransition = true;
                            bool parked = await poolKernel.TryParkRetryBackoffAsync(
                                currentGrant,
                                currentLease,
                                kernelRun,
                                payload.ExpectedRunRevision,
                                poolKernel.PoolName,
                                wakeAtUtc,
                                stoppingToken);
                            if (parked)
                            {
                                localSlotOwned = false;
                                poolKernel.SlotTracker.Release(1);
                                this.TriggerTimedPoolSweep(poolKernel.PoolName);
                                return;
                            }

                            trackedLease.InTransition = false;
                            await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                            return;
                        }

                        trackedLease.InTransition = true;
                        var rotatedLease = await poolKernel.TryRotateKernelLeaseForRetryAsync(
                            currentGrant,
                            currentLease,
                            kernelRun,
                            stoppingToken);
                        if (rotatedLease is null)
                        {
                            trackedLease.InTransition = false;
                            await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                            return;
                        }

                        currentLease = rotatedLease;
                        trackedLease.LeaseId = currentLease.LeaseId;
                        trackedLease.InTransition = false;
                        payload = payload with { Attempt = payload.Attempt + 1 };
                        currentGrant.ResidentPayload = payload;
                    }
                }

                if (stepOutcome.YieldRecheckAt is { } recheckAt)
                {
                    trackedLease.InTransition = true;
                    _ = await poolKernel.TryYieldKernelLeaseAsync(currentGrant, currentLease, kernelRun, recheckAt, stoppingToken);
                    return;
                }

                AllocationOutcome finalOutcome = stepOutcome.Outcome;
                DurableTypedResult? typedResult = stepOutcome.Result;
                WorkflowKernel.DecisionFailureOutcome? invalidResult = null;
                if (finalOutcome.Kind == AllocationOutcomeKind.Succeeded)
                {
                    bool validResult = false;
                    if (typedResult is { } res &&
                        res.Value.ValueKind != JsonValueKind.Undefined &&
                        string.Equals(res.Schema, payload.Intent.ResultSchema, StringComparison.Ordinal))
                    {
                        try
                        {
                            DurableOutcomeWriter.EnsureUniqueElementProperties(res.Value);
                            validResult = this.resultReader!.Accepts(res.Schema, executable.ResultReaderDigest, res.Value);
                            if (validResult && finalOutcome.ResultReference is { } resultRef)
                            {
                                validResult = CanonicalJsonDigest.MatchesHex(res.Value, resultRef);
                            }
                        }
                        catch (ArgumentException)
                        {
                            validResult = false;
                        }
                    }

                    if (!validResult)
                    {
                        invalidResult = WorkflowKernel.DecisionFailureOutcome.InvalidResult(WorkflowKernel.DecisionFailure.Of(
                            "InvalidStepResult",
                            WorkflowKernel.DecisionInputKind.Job,
                            payload.Intent.Node,
                            payload.Intent.InvocationId.ToString("D"),
                            typedResult is { } unfit && unfit.Value.ValueKind != JsonValueKind.Undefined
                                ? "{\"schema\":" + JsonSerializer.Serialize(unfit.Schema, DurableDefaultJsonContext.Default.String) + ",\"result\":" + unfit.Value.GetRawText() + "}"
                                : null));
                        finalOutcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "InvalidStepResult");
                        typedResult = null;
                    }
                }

                if (payload.CompensationStaged is { } compStaged)
                {
                    trackedLease.InTransition = true;
                    bool compApplied = await EmbeddedWorkflowKernelStore.CompleteKernelCompensationStepAsync(
                        this,
                        poolKernel,
                        this.dataSource!,
                        poolKernel.PoolName,
                        currentGrant.Tenant,
                        kernelRun,
                        payload.ExpectedRunRevision,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        payload,
                        compStaged,
                        finalOutcome,
                        typedResult,
                        this.activations!,
                        this.routes,
                        clock.GetUtcNow(),
                        stoppingToken);
                    if (compApplied)
                    {
                        localSlotOwned = false;
                        poolKernel.SlotTracker.Release(1);
                        this.TriggerTimedPoolSweep(poolKernel.PoolName);
                        return;
                    }

                    trackedLease.InTransition = false;
                    await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                    return;
                }

                WorkflowActivation? currentRunActivation = cachedRunActivation ??= this.activations!.Find(payload.RunIdentity.ActivationId ?? string.Empty);
                KernelGraphEligibility? currentRunEligibility = currentRunActivation is not null
                    ? (cachedRunEligibility ??= this.EvaluateGraphEligibility(currentRunActivation, payload.RunIdentity.Workflow))
                    : null;
                bool runHasCompensations = currentRunEligibility is { HasCompensations: true };
                bool jobSucceeded = finalOutcome.Kind == AllocationOutcomeKind.Succeeded;

                (var transition, finalOutcome) = DurableCoordinator.PlanEmbeddedKernelContinuationOrReview(
                    this.activations!,
                    this.routes!,
                    payload,
                    currentGrant.WorkId,
                    finalOutcome,
                    typedResult,
                    clock.GetUtcNow(),
                    resultAlreadyCloned: stepExecutorAlreadyClonesResult);
                bool recordCompensation = jobSucceeded &&
                    runHasCompensations &&
                    currentRunActivation!.FindWorkflow(payload.RunIdentity.Workflow) is { } completedTable &&
                    completedTable.Nodes.TryGetValue(payload.Intent.Node, out var completedNodeDef) &&
                    completedNodeDef.Compensation is not null;
                if (transition is null)
                {
                    _ = await poolKernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId);
                    return;
                }

                if (invalidResult is not null && transition.Failure is null)
                {
                    transition.Carry([invalidResult.Match(
                        review: static evidence => WorkflowKernel.KernelSideRecord.DecisionFailed(evidence),
                        invalidResult: static evidence => WorkflowKernel.KernelSideRecord.DecisionFailed(evidence),
                        noRun: static _ => throw new InvalidOperationException("A step has a run."))]);
                }

                if (recordCompensation
                    && await EmbeddedWorkflowKernelStore.ReadKernelLedgerEntryAsync(
                        this.dataSource!,
                        new ScopedCompensationEvidenceProvider(rootServices),
                        payload.RunIdentity,
                        payload.Intent.Node,
                        payload.Intent.InvocationId,
                        currentGrant.WorkId,
                        payload.EffectId,
                        stoppingToken) is { } ledgerEntry)
                {
                    transition.Carry([ledgerEntry]);
                }

                if (EmbeddedWorkflowKernelStore.EntersComposition(transition))
                {
                    string originJson = JsonSerializer.Serialize(
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } pwc ? (int)pwc : null),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    EmbeddedWorkflowKernelStore.KernelCompositionPlan? composition;
                    try
                    {
                        composition = EmbeddedWorkflowKernelStore.PlanKernelComposition(
                            this.activations!, this.routes, rootServices.GetService<DurableTerminalMessages>(), poolKernel.PoolName,
                            transition.ExpectedRunRevision, originJson, transition, clock.GetUtcNow());
                    }
                    catch (Exception error) when (error is not OperationCanceledException)
                    {
                        var failed = DurableCoordinator.ReviewEmbeddedKernelStep(payload, WorkflowKernel.DecisionFailure.Of(
                            error, WorkflowKernel.DecisionInputKind.Job, payload.Intent.Node, payload.Intent.InvocationId.ToString("D")));
                        if (transition.SideRecords is { Count: > 0 } priorRecords)
                        {
                            failed.Carry(priorRecords);
                        }

                        composition = new EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded(failed, []);
                    }

                    if (composition is EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children)
                    {
                        trackedLease.InTransition = true;
                        if (await this.TryStartKernelChildrenAsync(
                            poolKernel, currentGrant.Tenant, kernelRun, transition.ExpectedRunRevision, currentGrant.WorkId, currentLease.LeaseId, children,
                            stoppingToken))
                        {
                            localSlotOwned = false;
                            poolKernel.SlotTracker.Release(1);
                            this.TriggerTimedPoolSweep(poolKernel.PoolName);
                            return;
                        }

                        trackedLease.InTransition = false;
                        await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                        return;
                    }

                    if (composition is not EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded folded)
                    {
                        _ = await poolKernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId);
                        return;
                    }

                    transition = folded.Transition;
                }

                if (transition.HasDispatch && transition.NextNode is not null)
                {
                    string nextPoolName = transition.TargetPool ?? poolKernel.PoolName;
                    if ((executedAttempts > 1 || !string.Equals(nextPoolName, poolKernel.PoolName, StringComparison.Ordinal)) &&
                        this.TryGetPoolKernel(nextPoolName, out var targetPoolKernel))
                    {
                        trackedLease.InTransition = true;
                        var (crossApplied, crossNext) = await this.TryTransferStepHandoffAsync(
                            poolKernel,
                            targetPoolKernel,
                            rootGrant.DirectSingleSlotRunToken,
                            currentGrant,
                            currentLease,
                            kernelRun,
                            transition,
                            stoppingToken);
                        if (!crossApplied)
                        {
                            trackedLease.InTransition = false;
                            await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                            return;
                        }

                        var releasedPool = poolKernel;
                        releasedPool.SlotTracker.Release(1);
                        this.TriggerTimedPoolSweep(releasedPool.PoolName);
                        if (crossNext is null)
                        {
                            localSlotOwned = false;
                            targetPoolKernel.RecordQueuedWaiterAdded();
                            this.TriggerTimedPoolSweep(targetPoolKernel.PoolName);
                            return;
                        }

                        poolKernel = targetPoolKernel;
                        rootGrant = crossNext.NextGrant;
                        currentGrant = crossNext.NextGrant;
                        currentLease = crossNext.NextLease;
                        currentGrant.ResidentPayload = crossNext.NextPayload;
                        continue;
                    }

                    trackedLease.InTransition = true;
                    var next = await poolKernel.EnqueueFusedStepHandoffAsync(
                        currentGrant,
                        currentLease,
                        kernelRun,
                        transition,
                        stoppingToken);
                    if (next is null)
                    {
                        trackedLease.InTransition = false;
                        await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                        return;
                    }

                    currentGrant = next.NextGrant;
                    currentLease = next.NextLease;
                    trackedLease.LeaseId = currentLease.LeaseId;
                    trackedLease.InTransition = false;
                    currentGrant.ResidentPayload = next.NextPayload;
                    continue;
                }

                if (!transition.HasDispatch &&
                    transition.WaitKind is KernelWaitKind.Sleep or KernelWaitKind.Signal or KernelWaitKind.Approval &&
                    transition.NextNode is { } waitNode)
                {
                    string originJson = JsonSerializer.Serialize(
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } rwc ? (int)rwc : null),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    trackedLease.InTransition = true;
                    var waitHost = this.CreateWaitHost(poolKernel);
                    var registered = await EmbeddedWorkflowKernelStore.RegisterKernelWaitAsync(
                        poolKernel,
                        poolKernel.PoolName,
                        currentGrant.Tenant,
                        kernelRun,
                        transition.ExpectedRunRevision,
                        new WorkflowKernel.StepLeaseClaim(
                            WorkflowKernel.WorkId.From(currentGrant.WorkId), WorkflowKernel.LeaseId.From(currentLease.LeaseId)),
                        transition,
                        callerTransaction: null,
                        stoppingToken);
                    if (registered is null)
                    {
                        trackedLease.InTransition = false;
                        await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                        return;
                    }

                    localSlotOwned = false;
                    poolKernel.SlotTracker.Release(1);
                    this.TriggerTimedPoolSweep(poolKernel.PoolName);
                    if (transition.WaitKind == KernelWaitKind.Approval && waitHost.RecordHistory)
                    {
                        await EmbeddedWorkflowKernelStore.RecordKernelWaitHistoryAsync(
                            waitHost, payload.RunIdentity, "ApprovalOpened", waitNode, registered.Now, transition.PreparedInvocationId ?? Guid.Empty, null, stoppingToken);
                    }

                    await EmbeddedWorkflowKernelStore.ConsumeBufferedKernelSignalsAsync(
                        waitHost,
                        currentGrant.Tenant,
                        kernelRun,
                        payload.RunIdentity,
                        registered.Revision.Value,
                        waitNode,
                        transition.StateElement,
                        transition.LoopIterations,
                        originJson,
                        registered.BufferedSignal,
                        registered.Now,
                        stoppingToken);
                    return;
                }

                if (transition.IsSettled && transition.Status == "Failed" && runHasCompensations)
                {
                    string originJson = JsonSerializer.Serialize(
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } fwc ? (int)fwc : null),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    trackedLease.InTransition = true;
                    bool startedRollback = await EmbeddedWorkflowKernelStore.TryStartUnhandledKernelFailureRollbackAsync(
                        this,
                        poolKernel,
                        this.dataSource!,
                        poolKernel.PoolName,
                        currentGrant.Tenant,
                        kernelRun,
                        transition.ExpectedRunRevision,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        payload.RunIdentity,
                        transition.StateElement,
                        transition.LoopIterations,
                        originJson,
                        finalOutcome.Reason,
                        this.activations!,
                        this.routes,
                        clock.GetUtcNow(),
                        stoppingToken);
                    if (startedRollback)
                    {
                        localSlotOwned = false;
                        poolKernel.SlotTracker.Release(1);
                        this.TriggerTimedPoolSweep(poolKernel.PoolName);
                        return;
                    }

                    trackedLease.InTransition = false;
                }

                var terminalMessage = currentRunEligibility is { HasEmittingTerminalEnd: true } &&
                    this.HasEmittingTerminalEnd(
                        payload.RunIdentity.ActivationId,
                        payload.RunIdentity.Workflow.Name,
                        payload.RunIdentity.Workflow.Version,
                        transition.TerminalEndNode)
                    ? await this.StageKernelTerminalMessageAsync(
                        poolKernel,
                        transition,
                        JsonSerializer.Serialize(
                            new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } ewc ? (int)ewc : null),
                            DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin),
                        payload.Intent.InvocationId,
                        stoppingToken)
                    : null;
                trackedLease.InTransition = true;
                bool applied = await poolKernel.EnqueueFusedTerminalStepAsync(
                    rootGrant,
                    currentGrant,
                    currentLease,
                    kernelRun,
                    previousResultReference: string.Empty,
                    transition,
                    fromDispatcherWorker: true,
                    CancellationToken.None,
                    settledAttempt: Math.Max(0, executedAttempts - 1));
                if (applied)
                {
                    localSlotOwned = false;
                    if (terminalMessage is { } staged)
                    {
                        await this.CompleteKernelTerminalMessageAsync(poolKernel, transition, staged, CancellationToken.None);
                    }

                    if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(kernelRun.Scope))
                    {
                        this.HintParentWake();
                    }
                }
                else
                {
                    trackedLease.InTransition = false;
                    await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                }

                return;
            }
        }
        catch (OperationCanceledException) when (leaseCts.IsCancellationRequested)
        {
            if (stoppingToken.IsCancellationRequested && trackedLease is not null && this.dataSource is not null)
            {
                try
                {
                    await ExpireOwnedLeasesAsync(this.dataSource, [trackedLease]);
                }
                catch (Exception error)
                {
                    LogKernelShutdownLeaseExpiryFailure(logger, trackedLease.WorkId, error);
                }
            }
        }
        catch (Exception error) when (!stoppingToken.IsCancellationRequested)
        {
            LogKernelStepExecutionFailure(logger, currentGrant.WorkId, error);
        }
        finally
        {
            if (trackedLease is not null)
            {
                this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveKernelLease>(trackedLease.WorkId, trackedLease));
            }

            if (localSlotOwned)
            {
                poolKernel.SlotTracker.Release(1);
            }

            this.runningTasks.TryRemove(executionId, out _);
        }
    }

    /// <summary>
    /// Commits a step whose successor runs in another pool, or a step that ran more than one attempt and so leaves its
    /// work id. The step goes through the cross-pool lane of the source pool: one exchange for the whole flush.
    /// </summary>
    /// <remarks>
    /// The host reserves a local place of the target pool before the call. With that place and room in the target pool
    /// the store grants the lease of the successor in the commit of the step, and this run continues there. Without it
    /// the successor has a queue row and the target pool claims it. The reserved place is given back one time, here,
    /// when the successor was not admitted. A same-pool successor never reserves, so it always queues.
    /// </remarks>
    private async Task<(bool Applied, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant? Next)> TryTransferStepHandoffAsync(
        EmbeddedPoolKernel sourcePoolKernel,
        EmbeddedPoolKernel targetPoolKernel,
        object? directRunToken,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        WorkflowKernel.Run kernelRun,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken)
    {
        if (this.dataSource is null)
        {
            return (false, null);
        }

        bool reservedTargetSlot = !ReferenceEquals(sourcePoolKernel, targetPoolKernel) &&
            targetPoolKernel.SlotTracker.TryReserve(1) == 1;
        bool keepTargetSlot = false;
        try
        {
            var outcome = await sourcePoolKernel.EnqueueCrossPoolHandoffAsync(
                currentGrant,
                currentLease,
                kernelRun,
                transition,
                new CrossPoolTarget(
                    targetPoolKernel.PoolName,
                    targetPoolKernel.ConfiguredPendingLimits,
                    targetPoolKernel.ConfiguredAllocationLimits,
                    reservedTargetSlot),
                directRunToken,
                cancellationToken);
            var next = outcome.Match<(bool Applied, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant? Next)>(
                admitted: static grant => (true, grant),
                queued: static () => (true, null),
                notApplied: static () => (false, null));
            keepTargetSlot = next.Next is not null;
            return next;
        }
        finally
        {
            if (reservedTargetSlot && !keepTargetSlot)
            {
                targetPoolKernel.SlotTracker.Release(1);
            }
        }
    }

    private bool IsKernelStepEffectFree(
        EmbeddedKernelStepPayload payload,
        Guid workId,
        ReadOnlyMemory<byte> inputBytes,
        DateTimeOffset executionDeadline,
        Guid? attemptId = null)
    {
        if (this.effectPlan is null || this.customEffectReconciler)
        {
            return true;
        }

        JsonElement input = JsonSerializer.Deserialize(
            inputBytes.Span,
            DurableDefaultJsonContext.Default.JsonElement);
        var workerRequest = new IsolatedWorkerRequest(
            attemptId ?? Guid.CreateVersion7(),
            payload.Intent.Address,
            payload.EffectId,
            payload.RunIdentity.ActivationId!,
            payload.Intent.Executable!,
            payload.Intent.InputSchema,
            payload.Intent.ResultSchema,
            input,
            executionDeadline,
            SpendLimit: 1)
        {
            WorkId = workId,
            OperationKey = payload.Intent.OperationKey,
        };
        return this.effectPlan.Describe(workerRequest) is { Count: 0 };
    }

    private bool MatchesPinnedKernelEffectTransfer(
        EmbeddedKernelStepPayload payload,
        Guid workId,
        ReadOnlyMemory<byte> inputBytes,
        DateTimeOffset executionDeadline,
        WorkflowEffectTransfer transfer)
    {
        if (this.effectPlan is null || this.customEffectReconciler)
        {
            return true;
        }

        JsonElement input = JsonSerializer.Deserialize(
            inputBytes.Span,
            DurableDefaultJsonContext.Default.JsonElement);
        var workerRequest = new IsolatedWorkerRequest(
            Guid.CreateVersion7(),
            payload.Intent.Address,
            payload.EffectId,
            payload.RunIdentity.ActivationId!,
            payload.Intent.Executable!,
            payload.Intent.InputSchema,
            payload.Intent.ResultSchema,
            input,
            executionDeadline,
            SpendLimit: 1)
        {
            WorkId = workId,
            OperationKey = payload.Intent.OperationKey,
        };
        return this.effectPlan.Describe(workerRequest) is { Count: 1 } items && items.Single() == transfer.Intent;
    }

    private async Task HandleFencedKernelTransitionAsync(
        EmbeddedPoolKernel poolKernel,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        WorkflowKernel.Run kernelRun,
        CancellationToken stoppingToken)
    {
        if (this.dataSource is null)
        {
            return;
        }

        if (await EmbeddedWorkflowKernelStore.IsKernelRunClosedOrSupersededAsync(this.dataSource, currentGrant.Tenant, kernelRun, CancellationToken.None))
        {
            _ = await poolKernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId);
            return;
        }

        _ = poolKernel.Generation.Run(() => this.SweepPoolAsync(poolKernel.PoolName, reclaimExpired: true, stoppingToken));
    }

    private async Task RenewActiveLeasesAsync(CancellationToken cancellationToken)
    {
        var snapshot = this.activeLeases.Values.ToArray();
        if (snapshot.Length == 0 || this.dataSource is null)
        {
            return;
        }

        try
        {
            int count = snapshot.Length;
            var tenants = new string[count];
            var wfNames = new string[count];
            var wfVers = new int[count];
            var scopes = new string[count];
            var workIds = new Guid[count];
            var leaseIds = new Guid[count];

            for (int i = 0; i < count; i++)
            {
                var item = snapshot[i];
                tenants[i] = item.Tenant;
                wfNames[i] = item.WorkflowName;
                wfVers[i] = item.WorkflowVersion;
                scopes[i] = item.Scope;
                workIds[i] = item.WorkId;
                leaseIds[i] = item.LeaseId;
            }

            var renewed = await EmbeddedWorkflowKernelStore.RenewKernelLeasesAsync(
                this.dataSource, tenants, wfNames, wfVers, scopes, workIds, leaseIds, this.leaseDuration, cancellationToken);

            for (int i = 0; i < count; i++)
            {
                var item = snapshot[i];
                if (!renewed.Contains(item.WorkId) &&
                    !item.InTransition &&
                    item.LeaseId == leaseIds[i] &&
                    this.activeLeases.TryGetValue(item.WorkId, out var current) &&
                    ReferenceEquals(current, item) &&
                    !current.InTransition &&
                    current.LeaseId == leaseIds[i])
                {
                    item.Cancel();
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            LogKernelLeaseRenewalFailure(logger, error);
        }
    }

    private static async Task ExpireOwnedLeasesAsync(NpgsqlDataSource dataSource, IReadOnlyList<ActiveKernelLease> leases)
    {
        int count = leases.Count;
        if (count == 0)
        {
            return;
        }

        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var workIds = new Guid[count];
        var leaseIds = new Guid[count];

        for (int i = 0; i < count; i++)
        {
            var item = leases[i];
            tenants[i] = item.Tenant;
            wfNames[i] = item.WorkflowName;
            wfVers[i] = item.WorkflowVersion;
            scopes[i] = item.Scope;
            workIds[i] = item.WorkId;
            leaseIds[i] = item.LeaseId;
        }

        await EmbeddedWorkflowKernelStore.ExpireOwnedKernelLeasesAsync(dataSource, tenants, wfNames, wfVers, scopes, workIds, leaseIds);
    }

    private sealed class ActiveKernelLease(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid workId,
        Guid leaseId,
        CancellationTokenSource cts)
    {
        public string Tenant { get; } = tenant;

        public string WorkflowName { get; } = workflowName;

        public int WorkflowVersion { get; } = workflowVersion;

        public string Scope { get; } = scope;

        public Guid WorkId { get; } = workId;

        public Guid LeaseId { get; set; } = leaseId;

        public volatile bool InTransition;

        private volatile bool canceled;

        public bool IsCanceled => this.canceled;

        public void Cancel()
        {
            this.canceled = true;
            try
            {
                cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    internal sealed class EmbeddedPoolKernel : WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>
    {
        private static readonly object LocalSlotToken = new();
        private readonly EmbeddedWorkflowKernelService host;
        private readonly KernelGeneration generation;
        private readonly NpgsqlDataSource dataSource;
        private readonly string pool;
        private readonly string serviceSchema;
        private readonly TimeSpan stepLeaseDuration;
        private readonly WorkflowPendingLimits pendingLimits;
        private readonly AllocationLimits allocationLimits;
        private readonly EmbeddedPoolWorkerBridge workerPool;
        private readonly Lock wakeTimerGate = new();
        private ITimer? wakeTimer;
        private long armedWakeUtcTicks = long.MaxValue;
        private volatile bool reclaimAtWake;
        private bool timersDisposed;

        public EmbeddedPoolKernel(
            EmbeddedWorkflowKernelService host,
            KernelGeneration generation,
            NpgsqlDataSource dataSource,
            string pool,
            string serviceSchema,
            TimeSpan stepLeaseDuration,
            WorkflowPendingLimits pendingLimits,
            AllocationLimits allocationLimits,
            DirectPoolSlotTracker slotTracker)
        {
            this.host = host;
            this.generation = generation;
            this.dataSource = dataSource;
            this.pool = pool;
            this.serviceSchema = serviceSchema;
            this.stepLeaseDuration = stepLeaseDuration;
            this.pendingLimits = pendingLimits;
            this.allocationLimits = allocationLimits;
            this.SlotTracker = slotTracker;
            this.workerPool = new EmbeddedPoolWorkerBridge(this, host, slotTracker, LocalSlotToken);
            this.QueueDeniedStarts = true;
        }

        internal string PoolName => this.pool;

        /// <summary>Gets the generation of the host that made this kernel. Its callbacks act only while it runs.</summary>
        internal KernelGeneration Generation => this.generation;

        protected override CancellationToken LifetimeToken => this.generation.Token;

        internal DirectPoolSlotTracker SlotTracker { get; }

        internal WorkflowPendingLimits ConfiguredPendingLimits => this.pendingLimits;

        internal AllocationLimits ConfiguredAllocationLimits => this.allocationLimits;

        protected override NpgsqlDataSource DataSource => this.dataSource;

        protected override void TrackDetached(Task task) => this.generation.Track(task);

        protected override string DefaultPool => this.pool;

        protected override TimeSpan StepLeaseDuration => this.stepLeaseDuration;

        protected override string ServiceSchema => this.serviceSchema;

        protected override string VirtualPolicy => this.allocationLimits.OrderingIdentity;

        protected override bool PrefixGenerationScope => false;

        protected override int InProcessStartTargetWaitMicroseconds => 400;

        protected override IKernelWorkerPool WorkerPool => this.workerPool;

        protected override WorkflowPendingLimits PendingLimits => this.pendingLimits;

        protected override AllocationLimits AllocationLimits => this.allocationLimits;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => string.Empty;

        protected override void CacheResidentGrantPayload(Guid invocationId, EmbeddedKernelStepPayload payload)
        {
        }

        protected override void RememberStart(string tenant, string workflowName, int workflowVersion, string scope, bool started)
        {
        }

        protected override void PulseAttachWaiters(string tenant, string workflowName, int workflowVersion, string scope)
        {
        }

        protected override ValueTask<EmbeddedKernelStartOutcome?> QueryWorkflowStateAsync(
            string tenant,
            string workflowName,
            int workflowVersion,
            string scope,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult<EmbeddedKernelStartOutcome?>(EmbeddedKernelStartOutcome.DuplicateOrConflict);

        protected override ValueTask<EmbeddedKernelStartOutcome?> DrainBufferedSignalsAsync(
            string tenant,
            string workflowName,
            int workflowVersion,
            string scope,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult<EmbeddedKernelStartOutcome?>(null);

        protected override EmbeddedKernelStepPayload? TryHydrateQueuedStepPayload(RecoveredStep step) =>
            this.host.TryReconstructRecoveredStepPayload(step);

        protected override object? HydrateQueuedGrant(RecoveredStep step) => this.host.HydrateQueuedGrant(step);

        protected override void OnTimedWaitScheduled(string pool, DateTimeOffset wakeAtUtc)
        {
            _ = pool;
            this.ArmLocalWakeTimer(wakeAtUtc, notifyPeers: true);
        }

        /// <summary>
        /// Gets or sets a value indicating whether the last timed read of the pool saw a lease of another host. The sweep
        /// that the pool timer starts then also takes back the leases that expired (DR-15: no new poll).
        /// </summary>
        internal bool ReclaimAtWake
        {
            get => this.reclaimAtWake;
            set => this.reclaimAtWake = value;
        }

        internal void ArmLocalWakeTimer(DateTimeOffset wakeAtUtc, bool notifyPeers)
        {
            if (notifyPeers)
            {
                PostgresWakeNotifier.SharedFor(this.dataSource).ScheduleNotify(this.pool);
            }

            long targetTicks = wakeAtUtc.UtcTicks;
            lock (this.wakeTimerGate)
            {
                if (this.timersDisposed)
                {
                    return;
                }

                if (this.wakeTimer is not null && targetTicks >= this.armedWakeUtcTicks)
                {
                    return;
                }

                DateTimeOffset now = this.host.Clock.GetUtcNow();
                TimeSpan due = wakeAtUtc > now ? wakeAtUtc - now : TimeSpan.Zero;
                if (due > TimeSpan.FromDays(1))
                {
                    due = TimeSpan.FromDays(1);
                }

                this.armedWakeUtcTicks = targetTicks;
                if (this.wakeTimer is null)
                {
                    this.wakeTimer = this.host.Clock.CreateTimer(
                        static s => ((EmbeddedPoolKernel)s!).OnWakeTimerFired(),
                        this,
                        due,
                        Timeout.InfiniteTimeSpan);
                }
                else
                {
                    this.wakeTimer.Change(due, Timeout.InfiniteTimeSpan);
                }
            }
        }

        internal async ValueTask DisposeTimersAsync()
        {
            ITimer? timer;
            lock (this.wakeTimerGate)
            {
                this.timersDisposed = true;
                this.armedWakeUtcTicks = long.MaxValue;
                timer = this.wakeTimer;
                this.wakeTimer = null;
            }

            if (timer is not null)
            {
                await timer.DisposeAsync();
            }
        }

        private void OnWakeTimerFired()
        {
            lock (this.wakeTimerGate)
            {
                this.armedWakeUtcTicks = long.MaxValue;
                if (this.timersDisposed)
                {
                    return;
                }
            }

            _ = this.host.TriggerTimedPoolSweep(this.pool, this.generation);
        }

        protected override async ValueTask<(NpgsqlConnection Connection, bool Rented)> OpenWorkflowBatchConnectionAsync()
        {
            var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
            return (conn, false);
        }

        protected override ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted) =>
            connection.DisposeAsync();

        internal bool TryDispatchClaimedStep(AllocatedWorkGrant grant)
        {
            if (this.SlotTracker.TryReserve(1) != 1)
            {
                return false;
            }

            return this.DispatchWithAlreadyReservedSlot(grant);
        }

        internal bool DispatchWithAlreadyReservedSlot(AllocatedWorkGrant grant) =>
            this.workerPool.TryDispatchReservedDirectGrant(LocalSlotToken, grant);
    }

    private sealed class EmbeddedPoolWorkerBridge(
        EmbeddedPoolKernel kernel,
        EmbeddedWorkflowKernelService host,
        DirectPoolSlotTracker slotTracker,
        object slotToken) : IKernelWorkerPool
    {
        private long completedCount;

        public int AvailableDirectSlots => slotTracker.AvailableSlots;

        public bool HasOverflowPendingWork => false;

        public long CompletedCount => Interlocked.Read(ref this.completedCount);

        public Task WaitForDirectSlotReleaseAsync(TimeSpan timeout, CancellationToken cancellationToken) =>
            slotTracker.WaitForReleaseAsync(timeout, cancellationToken);

        public int TryReserveDirectSlots(int requestedCount, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken)
        {
            int reserved = host.drain is { IsAccepting: false } ? 0 : slotTracker.TryReserve(requestedCount);
            if (reserved > 0)
            {
                runToken = slotToken;
                return reserved;
            }

            runToken = null;
            return 0;
        }

        public void ReleaseReservedDirectSlots(object runToken, int count) =>
            slotTracker.Release(count);

        public bool TryAcquireAlreadyLeasedDirectSlot([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken)
        {
            if (slotTracker.TryReserve(1) != 1)
            {
                slotTracker.ForceAcquireOne();
            }

            runToken = slotToken;
            return true;
        }

        public void RecordDirectCompletionTransferringSlot(object runToken) =>
            Interlocked.Increment(ref this.completedCount);

        public void RecordInlineDispatcherCompletion(object? directRunToken, bool fromDispatcherWorker)
        {
            if (directRunToken is not null || fromDispatcherWorker)
            {
                slotTracker.Release(1);
                Interlocked.Increment(ref this.completedCount);
            }
        }

        public void RecordFusedCompletions(long count) =>
            Interlocked.Add(ref this.completedCount, count);

        public bool TryDispatchReservedDirectGrant(object runToken, AllocatedWorkGrant grant)
        {
            grant.DirectSingleSlotRunToken = runToken;
            host.SpawnKernelGrant(kernel, grant);
            return true;
        }

        public Task StartAndClaimOverflowAsync(
            IReadOnlyList<AllocationRequest> dispatches,
            WorkflowPendingLimits pendingLimits,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("Embedded workflow kernel queues denied starts in bifrost_server.workflow_queue.");
    }

    [LoggerMessage(EventId = 1220, Level = LogLevel.Warning, Message = "Embedded workflow kernel sweep for pool {Pool} failed.")]
    private static partial void LogKernelSweepFailure(ILogger logger, string pool, Exception error);

    [LoggerMessage(EventId = 1221, Level = LogLevel.Error, Message = "Embedded workflow kernel step execution failed for work {WorkId}.")]
    private static partial void LogKernelStepExecutionFailure(ILogger logger, Guid workId, Exception error);

    [LoggerMessage(EventId = 1222, Level = LogLevel.Warning, Message = "Embedded workflow kernel batched lease renewal failed.")]
    private static partial void LogKernelLeaseRenewalFailure(ILogger logger, Exception error);

    [LoggerMessage(EventId = 1223, Level = LogLevel.Debug, Message = "Embedded workflow kernel lease expiry on shutdown failed for work {WorkId}.")]
    private static partial void LogKernelShutdownLeaseExpiryFailure(ILogger logger, Guid workId, Exception error);

    [LoggerMessage(EventId = 1224, Level = LogLevel.Warning, Message = "Skipping embedded workflow kernel on pool {Pool} because an active incompatible pool configuration is pinned in PostgreSQL.")]
    private static partial void LogIncompatiblePoolConfig(ILogger logger, string pool);

    /// <summary>
    /// One run of the host, from its start to its stop. It owns the detached work of that run: the timed pool sweeps, the
    /// wake timers of its pool kernels, the lane drains and the busy retries. A stop cancels it and waits for that work,
    /// so no callback of a stopped run acts on the run that replaces it (task 3.6, lifecycle clause).
    /// </summary>
    internal sealed class KernelGeneration : IDisposable
    {
        private readonly ConcurrentDictionary<Task, byte> detached = new();

        internal KernelGeneration() => this.Token = this.Cancellation.Token;

        /// <summary>Gets the source that the stop of this generation cancels.</summary>
        internal CancellationTokenSource Cancellation { get; } = new();

        /// <summary>Gets the token of this generation. It stays readable after the generation is disposed.</summary>
        internal CancellationToken Token { get; }

        /// <summary>Gets the number of detached tasks that still run.</summary>
        internal int DetachedCount => this.detached.Count;

        /// <summary>Tells whether this generation runs and is the generation of <paramref name="host"/>.</summary>
        internal bool IsCurrentOf(EmbeddedWorkflowKernelService host) =>
            !this.Token.IsCancellationRequested && ReferenceEquals(host.CurrentGeneration, this);

        /// <summary>Starts <paramref name="work"/> as a detached task of this generation.</summary>
        /// <returns>False, and nothing starts, when this generation is stopped.</returns>
        internal bool Run(Func<Task> work)
        {
            if (this.Token.IsCancellationRequested)
            {
                return false;
            }

            this.Track(Task.Run(work, CancellationToken.None));
            return true;
        }

        /// <summary>Keeps <paramref name="task"/> until it ends, so the stop waits for it.</summary>
        internal void Track(Task task)
        {
            if (task.IsCompleted)
            {
                return;
            }

            this.detached.TryAdd(task, 0);
            _ = task.ContinueWith(
                static (done, state) => ((ConcurrentDictionary<Task, byte>)state!).TryRemove(done, out _),
                this.detached,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        /// <summary>Waits for every detached task of this generation. A task that failed or was cancelled is not an error here.</summary>
        internal async Task DrainAsync()
        {
            while (!this.detached.IsEmpty)
            {
                try
                {
                    await Task.WhenAll(this.detached.Keys);
                }
                catch (Exception error) when (error is OperationCanceledException or AggregateException or InvalidOperationException or NpgsqlException)
                {
                }
            }
        }

        public void Dispose() => this.Cancellation.Dispose();
    }
}
