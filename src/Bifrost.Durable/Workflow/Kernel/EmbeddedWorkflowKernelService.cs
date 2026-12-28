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
    bool UsesCarrier = false,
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
    private sealed record CarriedGrantAddress(DispatchAddress Address, AllocatedWorkGrant OwnerGrant);

    private readonly ConcurrentDictionary<Guid, ActiveKernelLease> activeLeases = new();
    private readonly ConcurrentDictionary<Guid, CarriedGrantAddress> carriedAddresses = new();
    private readonly ConcurrentDictionary<long, Task> runningTasks = new();
    private readonly ConcurrentDictionary<string, (bool Timed, bool Reclaim)> pendingResweepPools = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim sweepGate = new(1, 1);
    private readonly SemaphoreSlim initGate = new(1, 1);
    private DatabaseClockSample? databaseClock;
    private bool planOnHostClock;
    private long nextExecutionId;
    private long carriedOutcomesSettled;
    private long carriedOutcomesNotApplied;
    private string? controlPoolName;

    private NpgsqlDataSource? dataSource;
    private KernelRecoveryFence? recoveryFence;
    private VisitAndResultStore? documentStore;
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
    private volatile bool deferredStartup;

    internal bool IsReady => this.isReady && this.drain is not { IsAccepting: false };

    internal NpgsqlDataSource? WorkloadDataSource => this.dataSource;

    internal Hosting.WorkflowWakePool[] WakePools() =>
        [.. this.poolKernels.Values.OrderBy(static pool => pool.PoolName, StringComparer.Ordinal)
            .Select(static pool => Hosting.WorkflowWakePool.From(pool.PoolName, pool.ConfiguredAllocationLimits))];

    internal bool Quiescent() =>
        this.isReady && this.startupSweepDone.Task.IsCompletedSuccessfully &&
        this.sweepGate.CurrentCount == 1 && this.pendingResweepPools.IsEmpty &&
        this.runningTasks.IsEmpty && this.activeLeases.IsEmpty;

    internal TimeProvider Clock => clock;

    internal string? FallbackPoolName => this.controlPoolName ?? this.poolKernels.Values
        .Where(static kernel => !kernel.NeedsCarrier)
        .MinBy(static kernel => kernel.PoolName, StringComparer.Ordinal)?.PoolName;

    internal static string QueuedCarrierWakeKey(string pool) => "__queued_carrier:" + pool;

    internal static void NotifyRemoteQueuedCarrierStart(NpgsqlDataSource dataSource, string pool)
    {
        if (string.IsNullOrEmpty(pool))
        {
            return;
        }

        var notifier = PostgresWakeNotifier.SharedFor(dataSource);
        notifier.ScheduleNotify(QueuedCarrierWakeKey(pool));
        notifier.ScheduleNotify(pool);
    }

    internal static void WakeQueuedCarrierPool(
        EmbeddedWorkflowKernelService? kernelService,
        NpgsqlDataSource dataSource,
        string pool)
    {
        if (string.IsNullOrEmpty(pool))
        {
            return;
        }

        if (kernelService is { IsReady: true } &&
            kernelService.TryGetPoolKernel(pool, out var poolKernel))
        {
            if (poolKernel.Supervised || poolKernel.NeedsCarrier)
            {
                poolKernel.MarkQueuedCarrierStarts();
            }
            else
            {
                poolKernel.RecordQueuedWaiterAdded();
            }

            kernelService.TriggerTimedPoolSweep(pool);
        }

        NotifyRemoteQueuedCarrierStart(dataSource, pool);
    }

    internal async Task DrainSupervisedPoolsIfDueAsync(string[] pools, CancellationToken cancellationToken)
    {
        for (int i = 0; i < pools.Length; i++)
        {
            if (this.poolKernels.TryGetValue(pools[i], out var poolKernel) &&
                poolKernel.Supervised &&
                (poolKernel.ConsumeQueuedCarrierWake() || poolKernel.HasQueuedCarrierStarts))
            {
                await this.SweepPoolAsync(pools[i], reclaimExpired: false, cancellationToken, checkTimedHorizon: false);
            }
        }
    }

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
    /// <returns>
    /// The transition to commit, which is a move to review when the projection failed, and the relay wake with the end
    /// node, or null when the transition emits nothing.
    /// </returns>
    private async Task<(DurableCoordinator.EmbeddedKernelTransition Transition, KernelStagedTerminalMessage? Message)> StageKernelTerminalMessageAsync(
        DurableCoordinator.EmbeddedKernelTransition ending,
        string originJson,
        WorkflowKernel.DecisionInputKind inputKind,
        Guid observeInvocationId,
        CancellationToken cancellationToken)
    {
        var (transition, projected) = EmbeddedWorkflowKernelStore.ProjectKernelTerminalMessageOrReview(
            rootServices.GetService<DurableTerminalMessages>(),
            this.activations!,
            ending,
            originJson,
            ending.ExpectedRunRevision,
            inputKind,
            observeInvocationId.ToString("D"),
            this.DatabaseNow);
        if (projected is not { } message || transition.TerminalEndNode is not { } end)
        {
            return (transition, null);
        }

        transition.Carry([message.Record]);
        string invocationHex = observeInvocationId.ToString("N");
        if (rootServices.GetService<ITransactionObserver>() is { } observer)
        {
            await observer.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeBegin, invocationHex), cancellationToken);
            await observer.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, invocationHex), cancellationToken);
        }

        return (transition, new KernelStagedTerminalMessage(end, message.Wake, invocationHex));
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
            await staged.Wake.FlushAsync(CancellationToken.None);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            LogKernelSweepFailure(logger, "outbox-flush", error);
        }
    }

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

    /// <summary>
    /// Gets the recorded instant for a plan: the newest <c>clock_timestamp()</c> sample that a kernel call returned,
    /// plus the monotonic time since the host received it (U-16). A host clock that is wrong therefore moves no
    /// deadline that the planner derives from the recorded instant, and no admission decision of a step.
    /// </summary>
    /// <exception cref="InvalidOperationException">The host has not started, so it has no sample yet.</exception>
    /// <remarks>
    /// A host whose services hold <see cref="HostClockPlanInstant"/> plans on its own clock instead. Only a test registers
    /// it: it is the broken control of the clock-skew case of U-16.
    /// </remarks>
    internal DateTimeOffset DatabaseNow => this.planOnHostClock
        ? clock.GetUtcNow()
        : Volatile.Read(ref this.databaseClock) is { } sample
            ? sample.At + clock.GetElapsedTime(sample.Timestamp)
            : throw new InvalidOperationException("The embedded workflow host has no database clock sample before it starts.");

    /// <summary>Keeps <paramref name="at"/>, a clock sample of the database, as the newest sample of the host.</summary>
    internal void ObserveDatabaseTime(DateTimeOffset at) =>
        Volatile.Write(ref this.databaseClock, new DatabaseClockSample(at, clock.GetTimestamp()));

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

    public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        if (rootServices.GetService<RecoveryRuntimeSession>() is { Gate: ManagedRecoveryRuntimeGate { CurrentEpoch: null } })
        {
            this.deferredStartup = true;
            await base.StartAsync(cancellationToken);
            return;
        }

        await this.InitializeKernelAsync(cancellationToken);
        await base.StartAsync(cancellationToken);
    }

    internal async ValueTask EnsureReadyAsync(CancellationToken cancellationToken)
    {
        if (this.isReady || !this.deferredStartup)
        {
            return;
        }

        await this.initGate.WaitAsync(cancellationToken);
        try
        {
            if (this.isReady || !this.deferredStartup)
            {
                return;
            }

            if (rootServices.GetService<RecoveryRuntimeSession>() is { Gate: ManagedRecoveryRuntimeGate { CurrentEpoch: null } })
            {
                return;
            }

            await this.InitializeKernelAsync(cancellationToken);
            this.deferredStartup = false;
        }
        finally
        {
            this.initGate.Release();
        }
    }

    internal static bool HasWorkflows(WorkflowActivationCatalog? catalog) =>
        catalog?.Activations.Any(activation => !activation.Coordinator.Workflows.IsEmpty) == true;

    /// <remarks>A polling supervisor without a local executor owns every pool, as in SupervisorPollingService.</remarks>
    private async Task InitializeKernelAsync(CancellationToken cancellationToken)
    {
        bool onDemand = rootServices.GetService<IServiceProviderIsService>()?.IsService(typeof(Hosting.IWorkflowHostController)) == true;
        var session = rootServices.GetService<RecoveryRuntimeSession>();
        if ((this.dispatcherRoles.Length == 0 && this.coordinatorRoles.Length == 0) ||
            (session is not null && !KernelRecoveryFence.Supports(session)) ||
            rootServices.GetService<WorkflowActivationCatalog>() is not { } resolvedActivations ||
            (this.coordinatorRoles.Length == 0 && !HasWorkflows(resolvedActivations)) ||
            rootServices.GetService<VisitAndResultStore>() is not { Options: not null, TestOverride: null } resolvedDocuments)
        {
            if (onDemand)
            {
                throw new InvalidOperationException(
                    "On-demand hosting requires an active PostgreSQL workflow kernel, a workflow role and a supported recovery fence.");
            }

            return;
        }

        var resolvedExecutor = rootServices.GetService<IStepExecutor>();
        var resolvedReader = rootServices.GetService<IDurableResultReader>();
        var resolvedRoutes = rootServices.GetService<DurableDispatchRoutes>();
        var directHub = rootServices.GetService<DirectStepExecutionHub>();

        var explicitOptions = rootServices.GetService<StepExecutionOptions>();
        var pollingPolicy = rootServices.GetService<SupervisorPollingPolicy>();
        bool manualSupervision = explicitOptions is null && pollingPolicy is null && rootServices.GetService<ManualSupervisionMarker>() is not null;
        bool supervisorOnly = manualSupervision || (pollingPolicy is not null && resolvedExecutor is null);

        var customLaunchers = rootServices.GetService<IsolatedWorkerLaunchers>();
        bool hasCustomReconciler = await DurableDispatchRoutes.HasCustomWorkerEffectReconcilerAsync(rootServices);
        string[] directPools = [];
        string[] supervisedPools = [];
        if (this.dispatcherRoles.Length > 0 &&
            resolvedRoutes is not null)
        {
            var graphs = this.dispatcherRoles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
            if (!manualSupervision &&
                resolvedExecutor is not null &&
                resolvedReader is not null &&
                directHub is not null)
            {
                directPools = resolvedRoutes.DirectPoolsFor(
                    graphs,
                    customLaunchers,
                    recoveryEnabled: false,
                    resolvedActivations,
                    hasCustomReconciler,
                    kernelTimedRetries: true);
            }

            if ((pollingPolicy is not null || manualSupervision) &&
                (session is null || (onDemand && pollingPolicy is not null && session.Gate is ManagedRecoveryRuntimeGate)))
            {
                supervisedPools = supervisorOnly
                    ? resolvedRoutes.PoolsFor(graphs).ToArray()
                    : resolvedRoutes.SupervisedPoolsFor(
                        graphs,
                        customLaunchers,
                        recoveryEnabled: false,
                        resolvedActivations,
                        hasCustomReconciler,
                        kernelTimedRetries: true);
            }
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

        this.planOnHostClock = rootServices.GetService<HostClockPlanInstant>() is not null;
        var resolvedDataSource = DurableWorkflowRegistration.DataSource(rootServices);
        this.dataSource = resolvedDataSource;
        if (session is not null)
        {
            this.recoveryFence = KernelRecoveryFence.Create(session);
            KernelRecoveryFence.Enroll(resolvedDataSource, this.recoveryFence);
        }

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
        this.ObserveDatabaseTime(await EmbeddedWorkflowKernelStore.ReadDatabaseTimeAsync(conn, cancellationToken));
        foreach (var activation in resolvedActivations.Activations)
        {
            await EmbeddedWorkflowKernelStore.EnsureKernelActivationRecordedAsync(
                resolvedDataSource,
                conn,
                null,
                serviceSchema,
                activation.Manifest,
                cancellationToken);
        }

        foreach (string pool in directPools)
        {
            if (resolvedRoutes!.GetBatchLimits(pool) is not { } allocLimits ||
                resolvedRoutes.GetUniformPendingLimits(pool) is not { } pendingLimits)
            {
                continue;
            }

            bool needsCarrier = NeedsCarrier(allocLimits, pendingLimits);
            if (needsCarrier
                ? !await EmbeddedWorkflowKernelStore.TryConfigureCarrierPoolAsync(resolvedDataSource, pool, pendingLimits, allocLimits, cancellationToken)
                : !await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(resolvedDataSource, conn, pool, pendingLimits, allocLimits, cancellationToken))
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
                slotTracker,
                needsCarrier ? Math.Max(1, Math.Max(allocLimits.Pool, resolvedRoutes.GetPoolCeiling(pool) ?? allocLimits.Pool)) : 0);
            poolKernel.RegisterPool(pool, pendingLimits, allocLimits);
            await poolKernel.TryHydrateLaneStateAsync(conn, cancellationToken);
            this.poolKernels[pool] = poolKernel;
        }

        foreach (string pool in supervisedPools)
        {
            (WorkflowPendingLimits Pending, AllocationLimits Limits)? supervisedLimits =
                resolvedRoutes!.SupervisedKernelPoolLimits(pool);
            if (supervisedLimits is null &&
                manualSupervision &&
                resolvedRoutes.GetUniformPendingLimits(pool) is { } manualPending &&
                resolvedRoutes.GetBatchLimits(pool) is { } manualAlloc)
            {
                supervisedLimits = (manualPending, manualAlloc);
            }

            if (supervisedLimits is not { } resolvedSupervised ||
                !await EmbeddedWorkflowKernelStore.TryConfigureCarrierPoolAsync(resolvedDataSource, pool, resolvedSupervised.Pending, resolvedSupervised.Limits, cancellationToken))
            {
                continue;
            }

            var supervisedKernel = new EmbeddedPoolKernel(
                this,
                started,
                resolvedDataSource,
                pool,
                serviceSchema,
                this.leaseDuration,
                resolvedSupervised.Pending,
                resolvedSupervised.Limits,
                new DirectPoolSlotTracker(1),
                Math.Max(1, Math.Max(resolvedSupervised.Limits.Pool, resolvedRoutes.GetPoolCeiling(pool) ?? resolvedSupervised.Limits.Pool)),
                supervised: true);
            supervisedKernel.RegisterPool(pool, resolvedSupervised.Pending, resolvedSupervised.Limits);
            this.poolKernels[pool] = supervisedKernel;
        }

        if (this.coordinatorRoles.Length > 0 && resolvedRoutes is not null)
        {
            var coordGraphs = this.coordinatorRoles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
            foreach (string pool in resolvedRoutes.PoolsFor(coordGraphs))
            {
                if (this.poolKernels.ContainsKey(pool))
                {
                    continue;
                }

                bool supervised = supervisorOnly || resolvedRoutes.PoolRequiresSupervision(
                    pool,
                    customLaunchers,
                    recoveryEnabled: false,
                    resolvedActivations,
                    hasCustomReconciler,
                    kernelTimedRetries: true);
                AllocationLimits? resolvedAlloc = resolvedRoutes.GetBatchLimits(pool);
                WorkflowPendingLimits? resolvedPending = resolvedRoutes.GetUniformPendingLimits(pool);
                if ((resolvedAlloc is null || resolvedPending is null) &&
                    supervised &&
                    resolvedRoutes.SupervisedKernelPoolLimits(pool) is { } supervisedLimits)
                {
                    resolvedAlloc = supervisedLimits.Limits;
                    resolvedPending = supervisedLimits.Pending;
                }

                if (resolvedAlloc is not { } allocLimits || resolvedPending is not { } pendingLimits)
                {
                    continue;
                }

                bool needsCarrier = supervised || NeedsCarrier(allocLimits, pendingLimits);
                if (needsCarrier
                    ? !await EmbeddedWorkflowKernelStore.TryConfigureCarrierPoolAsync(resolvedDataSource, pool, pendingLimits, allocLimits, cancellationToken)
                    : !await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(resolvedDataSource, conn, pool, pendingLimits, allocLimits, cancellationToken))
                {
                    LogIncompatiblePoolConfig(logger, pool);
                    continue;
                }

                int poolCeiling = needsCarrier
                    ? Math.Max(1, Math.Max(allocLimits.Pool, resolvedRoutes.GetPoolCeiling(pool) ?? allocLimits.Pool))
                    : 0;
                var submitKernel = new EmbeddedPoolKernel(
                    this,
                    started,
                    resolvedDataSource,
                    pool,
                    serviceSchema,
                    this.leaseDuration,
                    pendingLimits,
                    allocLimits,
                    new DirectPoolSlotTracker(1),
                    poolCeiling,
                    supervised: supervised,
                    submitOnly: true);
                submitKernel.RegisterPool(pool, pendingLimits, allocLimits);
                this.poolKernels[pool] = submitKernel;
            }
        }

        if (this.coordinatorRoles.Length > 0 || !this.poolKernels.IsEmpty)
        {
            string ctrlPool = $"__kernel_ctrl:{serviceSchema}";
            int ctrlCap = Math.Max(128, configuredMaxInFlight);
            var ctrlPending = new WorkflowPendingLimits { Pool = 65_536, PerTenant = 65_536 };
            var ctrlLimits = new AllocationLimits { Pool = ctrlCap, PerTenant = ctrlCap };
            if (await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(resolvedDataSource, conn, ctrlPool, ctrlPending, ctrlLimits, cancellationToken))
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

        if (onDemand)
        {
            this.RequireWakeOwners(resolvedActivations, resolvedRoutes, pollingPolicy);
        }

        await this.PrepareCarrierOwnershipAsync(conn, serviceSchema, cancellationToken);
        this.isReady = !this.poolKernels.IsEmpty;
    }

    // A shared pool can have an owner that cannot serve the activation of
    // a parked run. Include every retained executable and apply the same
    // dispatch predicate as GrantSupervisedStepAsync before accepting work.
    private void RequireWakeOwners(
        WorkflowActivationCatalog catalog, DurableDispatchRoutes? routes, SupervisorPollingPolicy? polling)
    {
        if (this.controlPoolName is null)
        {
            throw new InvalidOperationException("On-demand hosting requires the workflow control pool.");
        }

        var graphs = this.coordinatorRoles.Concat(this.dispatcherRoles)
            .Select(static role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        foreach (string pool in routes?.PoolsFor(graphs) ?? [])
        {
            RequireDispatcher(pool);
        }

        foreach (var activation in catalog.Activations)
        {
            var pin = activation.Manifest;
            foreach (var worker in pin.Workers)
            {
                if (routes?.Find(pin.GraphDigest, worker.Job) is not { } route)
                {
                    throw new InvalidOperationException(
                        $"On-demand hosting requires a route for job '{worker.Job}' in activation '{pin.Identity}'.");
                }

                if (RequireDispatcher(route.Pool).Supervised && !ServesRun(this.dispatcherRoles, pin.Identity, pin.GraphDigest))
                {
                    throw new InvalidOperationException(
                        $"No dispatcher serves activation '{pin.Identity}' of graph '{pin.GraphDigest}' on supervised pool '{route.Pool}'.");
                }
            }
        }

        EmbeddedPoolKernel RequireDispatcher(string pool)
        {
            if (!this.poolKernels.TryGetValue(pool, out var kernel) || kernel.SubmitOnly)
            {
                throw new InvalidOperationException(
                    $"On-demand hosting requires a local dispatcher for pool '{pool}'. A submitting host alone cannot drain it.");
            }

            if (kernel.Supervised && polling is null)
            {
                throw new InvalidOperationException(
                    $"On-demand hosting requires supervisor polling for pool '{pool}'. Manual claims cannot resume from zero.");
            }

            return kernel;
        }
    }

    // Check once on cold start, before any carrier can compete for a previous owner's slot.
    // A reconfigured pool can keep the same pending policy while its execution mode changes.
    private async Task PrepareCarrierOwnershipAsync(NpgsqlConnection connection, string service, CancellationToken cancellationToken)
    {
        string[] pools = [.. this.poolKernels.Values
            .Where(static kernel => !kernel.SubmitOnly && (kernel.Supervised || kernel.NeedsCarrier))
            .Select(static kernel => kernel.PoolName)];
        if (pools.Length == 0)
        {
            return;
        }

        var orphaned = await WorkflowKernel.CheckCarrierSlotsAsync(connection, pools, service, cancellationToken);
        foreach (string pool in orphaned)
        {
            await this.poolKernels[pool].ReleaseOrphanedSlotsAsync(connection, cancellationToken);
        }
    }

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <remarks>
    /// Drain any sweep already claiming leases before cancelling the handlers. Cancellation expires their leases,
    /// and an unfinished sweep could reclaim them and consume another attempt during shutdown.
    /// </remarks>
    public async Task StoppingAsync(CancellationToken cancellationToken)
    {
        this.isReady = false;
        if (this.drain is { } retiring)
        {
            retiring.BeginDrain();
            while (!this.runningTasks.IsEmpty && !retiring.Cutoff.IsCancellationRequested)
                await Task.Delay(10, cancellationToken);
        }

        try
        {
            await this.sweepGate.WaitAsync(cancellationToken);
            this.sweepGate.Release();
        }
        finally
        {
            if (this.executionCts is { } cts)
            {
                await cts.CancelAsync();
            }
        }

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
        if (this.dataSource is { } enrolled && Interlocked.Exchange(ref this.recoveryFence, null) is { } fence)
        {
            KernelRecoveryFence.Withdraw(enrolled, fence);
        }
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

    /// <summary>
    /// Tells whether a direct pool needs a carrier (DR-8): its dispatch policy is FIFO, fairness, virtual or share, quota,
    /// relaxed or an admission window, so the allocator orders and grants its steps.
    /// </summary>
    /// <param name="limits">The limits of the pool.</param>
    /// <returns>True when the pool needs a carrier.</returns>
    internal static bool NeedsCarrier(AllocationLimits limits, WorkflowPendingLimits? pending = null) =>
        limits.Capacity is not null || limits.FirstInFirstOut ||
        limits.RelaxedPriority is not null ||
        limits.FairnessKey is not null ||
        limits.VirtualPriority is not null ||
        limits.MaximumAdmissionWindow is not null ||
        pending is { ClassWatermarks: not null } or { TenantClassWatermarks: not null } or { RoutePerTenant: not null };

    /// <summary>
    /// Tells whether the kernel can carry the special bindings of a job in <paramref name="poolKernel"/>: a job with none,
    /// in a pool without fairness keys, or a job whose only special binding is a fairness selector, in a fairness pool. A
    /// fairness pool needs the selector, because each intent names its key. A submission binding is not a special
    /// binding here (task 4.1 step (v-e)): a step of a workflow never selects a submission. A supervised pool does not use
    /// this check: its dependency and external-work selectors are pinned on the intent (<see cref="CarriesSupervisedStep"/>).
    /// </summary>
    private static bool CarriesBindings(DurableDispatchRoutes routes, string graphDigest, VersionedKey job, EmbeddedPoolKernel poolKernel) =>
        poolKernel.ConfiguredAllocationLimits.FairnessKey is null
            ? !routes.HasSpecialBindings(graphDigest, job)
            : poolKernel.NeedsCarrier && routes.HasOnlyFairnessBinding(graphDigest, job);

    /// <summary>
    /// Tells whether the kernel can carry a step that needs supervision (task 4.1 step (v-d)): its pool has a supervised
    /// pool kernel, which exists only when the supervisor can carry every route of the pool
    /// (<see cref="DurableDispatchRoutes.SupervisedKernelPoolLimits"/>), and the special bindings of the job are pinned on
    /// the intent: a dependency selector and an external-work selector always are, and a fairness selector is in a pool
    /// with fairness keys.
    /// </summary>
    private bool CarriesSupervisedStep(string graphDigest, VersionedKey job, DurableJobRoute route, EmbeddedPoolKernel poolKernel) =>
        poolKernel.Supervised &&
        this.routes!.SupervisedKernelCarries((graphDigest, job), route);

    /// <summary>
    /// Gets or sets a value indicating whether a carried step rests in its own pool, which needs a carrier, in place of the
    /// plain pool of its graph. Only a test sets it: it puts a wait in a pool that needs a carrier, so the case proves that
    /// such a pool kernel drains its due waits.
    /// </summary>
    internal bool CarriedRestsInStepPool { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the kernels of the pools that need a carrier drain no due wait, as before this
    /// piece of task 4.1. Only a test sets it: it is the broken control of the drain.
    /// </summary>
    internal bool CarrierPoolsDrainNoSleeps { get; set; }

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
            var cyclePool = this.poolKernels.Values
                .Where(static kernel => !kernel.NeedsCarrier)
                .MinBy(static kernel => kernel.PoolName, StringComparer.Ordinal);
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
            bool usesCarrier = false;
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

                    case NodeKind.Branch:
                    case NodeKind.Loop:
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

                        usesCarrier |= childElig.UsesCarrier;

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
                            node.Dispatch is not { } dispatch ||
                            this.routes.Find(graphDigest, dispatch.Job) is not { } route ||
                            !this.poolKernels.TryGetValue(route.Pool, out var routePoolKernel) ||
                            (!routePoolKernel.SubmitOnly &&
                                (this.resultReader is null ||
                                    (routePoolKernel.Supervised
                                        ? !this.CarriesSupervisedStep(graphDigest, dispatch.Job, route, routePoolKernel)
                                        : this.stepExecutor is null ||
                                            this.routes.RequiresSupervision((graphDigest, dispatch.Job), route, customLaunchers, this.activations, this.customEffectReconciler, kernelTimedRetries: true) ||
                                            !CarriesBindings(this.routes, graphDigest, dispatch.Job, routePoolKernel)))))
                        {
                            return ineligible;
                        }

                        usesCarrier |= routePoolKernel.NeedsCarrier;

                        if (node.Compensation is { } compDef)
                        {
                            hasCompensations = true;
                            if (compDef.Dispatch is { } compDisp)
                            {
                                usesCarrier |= this.routes.Find(graphDigest, compDisp.Job) is { } carriedComp &&
                                    this.poolKernels.TryGetValue(carriedComp.Pool, out var carriedCompPool) &&
                                    carriedCompPool.NeedsCarrier;
                                if (this.routes.HasSpecialBindings(graphDigest, compDisp.Job) ||
                                    this.routes.Find(graphDigest, compDisp.Job) is not { } compRoute ||
                                    !this.poolKernels.TryGetValue(compRoute.Pool, out var compPoolKernel) ||
                                    (!compPoolKernel.SubmitOnly &&
                                        this.routes.RequiresSupervision((graphDigest, compDisp.Job), compRoute, customLaunchers, this.activations, this.customEffectReconciler, kernelTimedRetries: true)))
                                {
                                    return ineligible;
                                }
                            }
                        }

                        if (primaryPool is null && !routePoolKernel.NeedsCarrier)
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
                    return new KernelGraphEligibility(true, ctrlKernel.PoolName, ctrlKernel.ConfiguredPendingLimits, ctrlKernel.ConfiguredAllocationLimits, hasCompensations, usesCarrier, hasEmittingTerminalEnd);
                }

                var firstKernel = this.poolKernels.Values
                    .Where(static kernel => !kernel.NeedsCarrier)
                    .MinBy(static kernel => kernel.PoolName, StringComparer.Ordinal);
                return firstKernel is null
                    ? ineligible
                    : new KernelGraphEligibility(true, firstKernel.PoolName, firstKernel.ConfiguredPendingLimits, firstKernel.ConfiguredAllocationLimits, hasCompensations, usesCarrier, hasEmittingTerminalEnd);
            }

            return new KernelGraphEligibility(true, primaryPool, primaryPending, primaryLimits!.Value, hasCompensations, usesCarrier, hasEmittingTerminalEnd);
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
        if (!this.poolKernels.TryGetValue(pool, out var poolKernel) || poolKernel.SubmitOnly)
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

                if (!this.poolKernels.TryGetValue(entry.Key, out var pk) || pk.SubmitOnly)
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
                    if (poolKernel.SubmitOnly)
                    {
                        continue;
                    }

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
        using var sweep = this.drain is null ? null : await this.drain.BeginSweepAsync(cancellationToken);
        if (!this.isReady || (this.drain is not null && sweep is null))
        {
            return;
        }

        if (poolKernel.Supervised || poolKernel.NeedsCarrier)
        {
            if (!this.CarrierPoolsDrainNoSleeps && (reclaimExpired || refreshTimedHorizon || poolKernel.HasPotentialTimedWaits))
            {
                await this.DrainDueSleepsOnPoolAsync(poolKernel, cancellationToken);
                await this.RefreshCarrierPoolTimedWakeAsync(poolKernel, cancellationToken);
            }

            _ = poolKernel.ConsumeQueuedCarrierWake();
            if (poolKernel.HasQueuedCarrierStarts)
            {
                _ = await this.DrainQueuedCarrierStartsOnPoolAsync(poolKernel, cancellationToken);
            }

            if (!poolKernel.Supervised)
            {
                await this.TakeCarriedStepsAsync(poolKernel, refreshTimedHorizon, cancellationToken);
                _ = poolKernel.ConsumeQueuedCarrierWake();
                if (poolKernel.HasQueuedCarrierStarts &&
                    await this.DrainQueuedCarrierStartsOnPoolAsync(poolKernel, cancellationToken) > 0)
                {
                    await this.TakeCarriedStepsAsync(poolKernel, refreshTimedHorizon, cancellationToken);
                }
            }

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

    /// <summary>
    /// The intake of a pool that needs a carrier (DR-8, U-12): the pool kernel takes the intents of kernel runs from the
    /// allocator, in the order of the pool and within the free local places, and runs each step under its carrier lease.
    /// The step is rebuilt from the run row. A sweep that is not a wake (start, pool timer or peer wake) probes only while
    /// a hint of more work remains, so an idle pool sends no new poll. A wake leaves a hint until an intake can check it,
    /// even when the document pump temporarily holds the last slot. The pool timer is armed for the earliest
    /// end of a live carrier lease, so a lease that another host lost is found when it ends (DR-8 (f)). A step whose
    /// activation this host does not know keeps its carrier until the lease ends, so a host that knows it takes it back.
    /// </summary>
    /// <param name="poolKernel">The pool kernel of a pool that needs a carrier.</param>
    /// <param name="wake">True for a sweep at start, at the pool timer or at a peer wake.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when the taken steps are dispatched.</returns>
    private async Task TakeCarriedStepsAsync(EmbeddedPoolKernel poolKernel, bool wake, CancellationToken cancellationToken)
    {
        if (wake)
        {
            poolKernel.MarkCarrierHint();
        }
        else if (!poolKernel.CarrierHint)
        {
            return;
        }

        int available = poolKernel.SlotTracker.AvailableSlots;
        if (available <= 0 || this.drain is { IsAccepting: false })
        {
            return;
        }

        int reserved = poolKernel.SlotTracker.TryReserve(Math.Min(available, 32));
        if (reserved <= 0)
        {
            return;
        }

        int dispatched = 0;
        try
        {
            long hintSnapshot = poolKernel.ReadCarrierHintSequence();
            var intake = await poolKernel.ClaimCarriedStepsAsync(
                poolKernel.PoolName,
                poolKernel.ConfiguredAllocationLimits,
                poolKernel.CarrierPoolCeiling,
                this.leaseDuration,
                reserved,
                cancellationToken);
            poolKernel.RecordCarrierIntake();
            poolKernel.CompleteCarrierHintObservation(hintSnapshot, intake.Waiting || intake.Steps.Count > 0);
            if (intake.EarliestLiveExpiry is { } expiry)
            {
                poolKernel.MarkReclaimAtWake();
                poolKernel.ArmLocalWakeTimer(expiry, notifyPeers: false);
            }

            for (int i = 0; i < intake.Steps.Count; i++)
            {
                var carried = intake.Steps[i];
                var step = carried.Step;
                if (this.TryReconstructRecoveredStepPayload(step, out var hydrated) != PayloadReconstructionStatus.Success || hydrated is null)
                {
                    continue;
                }

                step.Grant.ResidentPayload = hydrated;
                var addressEntry = new CarriedGrantAddress(carried.Address, step.Grant);
                this.carriedAddresses[step.Grant.WorkId] = addressEntry;
                if (poolKernel.DispatchWithAlreadyReservedSlot(step.Grant))
                {
                    dispatched++;
                }
                else
                {
                    this.carriedAddresses.TryRemove(new KeyValuePair<Guid, CarriedGrantAddress>(step.Grant.WorkId, addressEntry));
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

    private async Task<int> DrainQueuedCarrierStartsOnPoolAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        _ = poolKernel.ConsumeQueuedCarrierWake();
        if (!poolKernel.HasQueuedCarrierStarts)
        {
            return 0;
        }

        poolKernel.ClearQueuedCarrierStarts();
        List<WorkflowKernel.RecoveredStep> candidates;
        try
        {
            candidates = await poolKernel.ReadQueuedCarrierStartsAsync(poolKernel.PoolName, 32, cancellationToken);
        }
        catch
        {
            poolKernel.MarkQueuedCarrierStarts();
            throw;
        }

        if (candidates.Count == 0)
        {
            return 0;
        }

        int admitted = 0;
        bool stillBlocked = false;
        bool anyRemaining = candidates.Count >= 32;
        try
        {
            for (int i = 0; i < candidates.Count; i++)
            {
                var candidate = candidates[i];
                if (this.TryReconstructRecoveredStepPayload(candidate, out var payload) != PayloadReconstructionStatus.Success ||
                    payload is null)
                {
                    anyRemaining = true;
                    continue;
                }

                EmbeddedKernelStagedDispatch? staged = string.IsNullOrWhiteSpace(candidate.StagedJson)
                    ? null
                    : JsonSerializer.Deserialize(candidate.StagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                var carrier = this.CarrierFor(
                    poolKernel,
                    candidate.Grant.Tenant,
                    candidate.Run,
                    payload.Intent,
                    staged?.InheritedEffectId,
                    continuation: candidate.QueueKind == 3,
                    workClass: payload.WorkClass);
                if (carrier is null)
                {
                    anyRemaining = true;
                    continue;
                }

                short code = await poolKernel.TryAdmitQueuedCarrierStartAsync(
                    poolKernel.PoolName,
                    candidate.Grant.Tenant,
                    candidate.Run,
                    candidate.Revision,
                    candidate.Grant.InvocationId,
                    carrier,
                    cancellationToken);
                if (code == 1)
                {
                    admitted++;
                }
                else if (code == 17)
                {
                    stillBlocked = true;
                }
                else if (code is 16)
                {
                    anyRemaining = true;
                }
            }
        }
        catch
        {
            poolKernel.MarkQueuedCarrierStarts();
            throw;
        }

        if (stillBlocked || anyRemaining)
        {
            poolKernel.MarkQueuedCarrierStarts();
        }

        if (stillBlocked)
        {
            poolKernel.ArmLocalWakeTimer(clock.GetUtcNow().AddMilliseconds(25), notifyPeers: false);
        }

        if (admitted > 0)
        {
            if (poolKernel.Supervised)
            {
                if (this.dataSource is { } ds)
                {
                    PostgresWakeNotifier.SharedFor(ds).PulseLocal(poolKernel.PoolName);
                }
            }
            else
            {
                poolKernel.MarkCarrierHint();
            }
        }

        return admitted;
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

            await EmbeddedWorkflowKernelStore.ApplyDueKernelWaitsAsync(
                this.CreateWaitHost(poolKernel),
                dueWaits,
                clock,
                error => LogKernelSweepFailure(logger, poolKernel.PoolName, error),
                cancellationToken);

            if (dueWaits.Count < 64)
            {
                break;
            }
        }
    }

    /// <summary>
    /// Arms the pool timer of a pool that needs a carrier for the earliest due wait of the pool (task 4.1). Such a pool has
    /// no kernel lease of its own, so the timed read sets no reclaim mark: the intake keeps its own mark for the carriers.
    /// </summary>
    private async Task RefreshCarrierPoolTimedWakeAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        var horizon = await poolKernel.ReadTimedHorizonAsync(poolKernel.PoolName, [], [], cancellationToken);
        if (horizon.DueAt is not { } dueAt)
        {
            poolKernel.ClearPotentialTimedWaits();
            return;
        }

        poolKernel.RecordTimedWaitParked();
        DateTimeOffset now = clock.GetUtcNow();
        poolKernel.ArmLocalWakeTimer(dueAt <= now ? now + TimeSpan.FromMilliseconds(15) : dueAt + TimeSpan.FromMilliseconds(15), notifyPeers: false);
    }

    private async Task RefreshPoolTimedWakeHorizonAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        var reclaimToken = poolKernel.ObserveReclaimAtWake();
        var activeSnapshot = this.activeLeases.Values.Where(static entry => !entry.IsCanceled).Select(static entry => (entry.WorkId, entry.LeaseId)).ToArray();
        var horizon = await poolKernel.ReadTimedHorizonAsync(
            poolKernel.PoolName,
            [.. activeSnapshot.Select(static item => item.WorkId)],
            [.. activeSnapshot.Select(static item => item.LeaseId)],
            cancellationToken);
        if (horizon.LeaseExpiresAt is not null)
        {
            poolKernel.MarkReclaimAtWake();
        }
        else
        {
            poolKernel.TryClearReclaimAtWake(reclaimToken);
        }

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
        CancellationToken cancellationToken,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null)
    {
        var started = await EmbeddedWorkflowKernelStore.StartKernelChildrenAsync(
            poolKernel,
            this.dataSource,
            this.documentStore!.Options.DatabaseSchemaName,
            poolKernel.PoolName,
            tenant,
            run,
            expectedRevision,
            carrierClaim is null ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(workId), WorkflowKernel.LeaseId.From(leaseId)) : null,
            children,
            callerTransaction: null,
            cancellationToken,
            carrierClaim: carrierClaim,
            carriers: this);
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
        DateTimeOffset now = this.DatabaseNow;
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

            await EmbeddedWorkflowKernelStore.ConsumeBufferedKernelSignalsAsync(
                waitHost, grant.Tenant, step.Run, identity, registered.Revision.Value, waitNode, transition.StateElement, transition.LoopIterations,
                step.RunOriginJson, registered.BufferedSignal, registered.Now, cancellationToken);
            return RestingEntry.Left;
        }

        (transition, var terminalMessage) = this.HasEmittingTerminalEnd(step.Run.DeploymentId, step.Run.WorkflowName, step.Run.WorkflowVersion, transition.TerminalEndNode)
            ? await this.StageKernelTerminalMessageAsync(
                transition, step.RunOriginJson ?? string.Empty, WorkflowKernel.DecisionInputKind.Position, grant.InvocationId, cancellationToken)
            : (transition, null);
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
            ? origin.ToActivationInputs()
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

    /// <remarks>A busy retry can observe shutdown before the generation cancels the linked lease token.
    /// In either order the stopping host must expire the lease for its successor.</remarks>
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
                            await this.ReleaseGrantAsync(poolKernel, currentGrant, currentLease);
                            break;
                        default:
                            throw new UnreachableException();
                    }

                    return;
                }

                var payload = currentGrant.ResidentPayload as EmbeddedKernelStepPayload;
                if (payload is null || payload.Intent.Executable is not { } executable)
                {
                    await this.ReleaseGrantAsync(poolKernel, currentGrant, currentLease);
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
                    (currentGrant.AdmittedAt >= payload.Intent.AdmissionDeadline || this.DatabaseNow >= payload.Intent.AdmissionDeadline))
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
                            AttemptNumber = Math.Max(1, payload.Attempt),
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
                            await this.ExpireOwnedLeaseAsync(poolKernel, trackedLease);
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

                        var carrierClaim = this.CarrierClaimOf(poolKernel, currentGrant, currentLease, kernelRun, payload.ExpectedRunRevision);
                        if (payload.Intent.AuthoredRetry?.Delay is { Ticks: > 0 } retryDelay)
                        {
                            trackedLease.InTransition = true;
                            bool parked;
                            if (carrierClaim is not null)
                            {
                                parked = await poolKernel.TryParkCarrierForRetryAsync(carrierClaim, retryDelay, stoppingToken) is not null;
                                if (parked)
                                {
                                    poolKernel.ArmLocalWakeTimer(clock.GetUtcNow() + retryDelay, notifyPeers: true);
                                }
                            }
                            else
                            {
                                parked = await poolKernel.TryParkRetryBackoffAsync(
                                    currentGrant,
                                    currentLease,
                                    kernelRun,
                                    payload.ExpectedRunRevision,
                                    poolKernel.PoolName,
                                    retryDelay,
                                    stoppingToken);
                            }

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
                        var rotatedLease = carrierClaim is not null
                            ? await poolKernel.TryRotateCarrierForRetryAsync(carrierClaim, stoppingToken)
                            : await poolKernel.TryRotateKernelLeaseForRetryAsync(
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
                    if (this.CarrierClaimOf(poolKernel, currentGrant, currentLease, kernelRun, payload.ExpectedRunRevision) is { } yieldClaim)
                    {
                        TimeSpan recheckAfter = recheckAt - clock.GetUtcNow();
                        if (await poolKernel.TryYieldCarrierAsync(yieldClaim, recheckAfter, stoppingToken) is not null)
                        {
                            poolKernel.ArmLocalWakeTimer(clock.GetUtcNow() + (recheckAfter > TimeSpan.Zero ? recheckAfter : TimeSpan.Zero), notifyPeers: true);
                        }

                        return;
                    }

                    _ = await poolKernel.TryYieldKernelLeaseAsync(currentGrant, currentLease, kernelRun, recheckAt, stoppingToken);
                    return;
                }

                if (!currentGrant.KernelLease && this.carriedAddresses.TryGetValue(currentGrant.WorkId, out var carriedEntry))
                {
                    var settleClaim = new WorkflowKernel.CarrierStepClaim(
                        kernelRun,
                        payload.ExpectedRunRevision,
                        carriedEntry.Address,
                        new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(currentGrant.WorkId), WorkflowKernel.LeaseId.From(currentLease.LeaseId)));
                    var settlement = await this.SettleCarriedOutcomeCoreAsync(
                        poolKernel,
                        settleClaim,
                        payload,
                        stepOutcome,
                        this.CarriedOutcomesDetached ? null : new CarriedGrantHolder(rootGrant, currentGrant, currentLease, trackedLease),
                        stoppingToken);
                    var (afterSettle, settledPool, settledNext) = settlement.Match<(CarriedNext, EmbeddedPoolKernel?, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant?)>(
                        ended: static () => (CarriedNext.Ended, null, null),
                        continued: static (pool, next) => (CarriedNext.Continued, pool, next),
                        handedOff: static (pool, _) => (CarriedNext.HandedOff, pool, null),
                        notApplied: static () => (CarriedNext.NotApplied, null, null),
                        unsettled: static _ => (CarriedNext.Unsettled, null, null));
                    switch (afterSettle)
                    {
                        case CarriedNext.Ended:
                            localSlotOwned = this.CarriedOutcomesDetached;
                            return;
                        case CarriedNext.Continued when ReferenceEquals(settledPool, poolKernel):
                            currentGrant = settledNext!.NextGrant;
                            currentLease = settledNext.NextLease;
                            trackedLease.LeaseId = currentLease.LeaseId;
                            trackedLease.InTransition = false;
                            currentGrant.ResidentPayload = settledNext.NextPayload;
                            continue;
                        case CarriedNext.Continued:
                            poolKernel.SlotTracker.Release(1);
                            this.TriggerTimedPoolSweep(poolKernel.PoolName);
                            poolKernel = settledPool!;
                            rootGrant = settledNext!.NextGrant;
                            currentGrant = settledNext.NextGrant;
                            currentLease = settledNext.NextLease;
                            currentGrant.ResidentPayload = settledNext.NextPayload;
                            continue;
                        case CarriedNext.HandedOff:
                            localSlotOwned = false;
                            poolKernel.SlotTracker.Release(1);
                            this.TriggerTimedPoolSweep(poolKernel.PoolName);
                            return;
                        case CarriedNext.NotApplied:
                            trackedLease.InTransition = false;
                            await this.HandleFencedKernelTransitionAsync(poolKernel, currentGrant, currentLease, kernelRun, stoppingToken);
                            return;
                        case CarriedNext.Unsettled:
                            await this.ReleaseGrantAsync(poolKernel, currentGrant, currentLease);
                            return;
                        default:
                            throw new UnreachableException();
                    }
                }

                var (finalOutcome, typedResult, invalidResult) = this.ValidateStepResult(payload, stepOutcome);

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
                        this.DatabaseNow,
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
                    this.DatabaseNow,
                    resultAlreadyCloned: stepExecutorAlreadyClonesResult);
                bool recordCompensation = jobSucceeded &&
                    runHasCompensations &&
                    currentRunActivation!.FindWorkflow(payload.RunIdentity.Workflow) is { } completedTable &&
                    completedTable.Nodes.TryGetValue(payload.Intent.Node, out var completedNodeDef) &&
                    completedNodeDef.Compensation is not null;
                if (transition is null)
                {
                    await this.ReleaseGrantAsync(poolKernel, currentGrant, currentLease);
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
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } pwc ? (int)pwc : null, ExecutionDeadline: payload.Inputs.ExecutionDeadline),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    EmbeddedWorkflowKernelStore.KernelCompositionPlan? composition;
                    try
                    {
                        composition = EmbeddedWorkflowKernelStore.PlanKernelComposition(
                            this.activations!, this.routes, rootServices.GetService<DurableTerminalMessages>(), poolKernel.PoolName,
                            transition.ExpectedRunRevision, originJson, transition, this.DatabaseNow);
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
                        await this.ReleaseGrantAsync(poolKernel, currentGrant, currentLease);
                        return;
                    }

                    transition = folded.Transition;
                }

                if (transition.HasDispatch && transition.NextNode is not null)
                {
                    string nextPoolName = transition.TargetPool ?? poolKernel.PoolName;
                    bool samePool = string.Equals(nextPoolName, poolKernel.PoolName, StringComparison.Ordinal);
                    if (this.TryGetPoolKernel(nextPoolName, out var targetPoolKernel) &&
                        (!samePool || (currentGrant.KernelLease && (executedAttempts > 1 || targetPoolKernel.NeedsCarrier))))
                    {
                        trackedLease.InTransition = true;
                        var (crossApplied, crossNext, crossCarried) = await this.TryTransferStepHandoffAsync(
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
                        if (crossNext is null)
                        {
                            localSlotOwned = false;
                            releasedPool.SlotTracker.Release(1);
                            this.TriggerTimedPoolSweep(releasedPool.PoolName);
                            if (crossCarried)
                            {
                                targetPoolKernel.WakeCarrierIntake();
                            }
                            else
                            {
                                targetPoolKernel.RecordQueuedWaiterAdded();
                                this.TriggerTimedPoolSweep(targetPoolKernel.PoolName);
                            }

                            return;
                        }

                        poolKernel = targetPoolKernel;
                        releasedPool.SlotTracker.Release(1);
                        this.TriggerTimedPoolSweep(releasedPool.PoolName);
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
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } rwc ? (int)rwc : null, ExecutionDeadline: payload.Inputs.ExecutionDeadline),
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
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } fwc ? (int)fwc : null, ExecutionDeadline: payload.Inputs.ExecutionDeadline),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    trackedLease.InTransition = true;
                    var rollback = await EmbeddedWorkflowKernelStore.TryStartUnhandledKernelFailureRollbackAsync(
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
                        transition.SideRecords,
                        this.activations!,
                        this.routes,
                        this.DatabaseNow,
                        stoppingToken);
                    if (rollback is EmbeddedWorkflowKernelStore.KernelFailureRollback.Started)
                    {
                        localSlotOwned = false;
                        poolKernel.SlotTracker.Release(1);
                        this.TriggerTimedPoolSweep(poolKernel.PoolName);
                        return;
                    }

                    trackedLease.InTransition = false;
                    if (rollback is EmbeddedWorkflowKernelStore.KernelFailureRollback.PlanFailed unplanned)
                    {
                        transition = ReviewFailedRollbackPlan(payload, transition, unplanned.Error);
                    }
                }

                (transition, var terminalMessage) = currentRunEligibility is { HasEmittingTerminalEnd: true } &&
                    this.HasEmittingTerminalEnd(
                        payload.RunIdentity.ActivationId,
                        payload.RunIdentity.Workflow.Name,
                        payload.RunIdentity.Workflow.Version,
                        transition.TerminalEndNode)
                    ? await this.StageKernelTerminalMessageAsync(
                        transition,
                        JsonSerializer.Serialize(
                            new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } ewc ? (int)ewc : null, ExecutionDeadline: payload.Inputs.ExecutionDeadline),
                            DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin),
                        WorkflowKernel.DecisionInputKind.Job,
                        payload.Intent.InvocationId,
                        stoppingToken)
                    : (transition, null);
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
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested || leaseCts.IsCancellationRequested)
        {
            if (stoppingToken.IsCancellationRequested && trackedLease is not null && this.dataSource is not null)
            {
                try
                {
                    await this.ExpireOwnedLeaseAsync(poolKernel, trackedLease);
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
                this.RemoveOwnedCarriedAddress(trackedLease.WorkId, initialRootGrant);
            }

            this.RemoveOwnedCarriedAddress(initialRootGrant.WorkId, initialRootGrant);

            if (localSlotOwned)
            {
                poolKernel.SlotTracker.Release(1);
            }

            this.runningTasks.TryRemove(executionId, out _);
        }
    }

    /// <summary>
    /// The outcome sink of a carried step of a kernel run (task 4.1 step (v-a), DR-8). A caller that holds the carrier
    /// claim of a step and its outcome gives both here: the in-process grant of this host, and later the supervisor, which
    /// runs the step in a worker process. The sink plans with no transaction open, at the recorded instant of the database
    /// clock (<see cref="DatabaseNow"/>), and then makes one fenced call under the claim: <c>finish_carriers_v2</c> for a
    /// terminal transition, <c>hand_off_v2</c> for a successor in the same pool that the in-process grant runs next, or
    /// <c>hand_off_cross_pool_v1</c> with a carrier source for any other successor. A stale claim writes nothing.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This overload is for a detached caller: one that cannot run the next step in this host. Its successor always goes
    /// through the cross-pool call, also in the same pool, so it never inherits a rotated carrier through
    /// <c>hand_off_v2</c>, and it never gets a reserved place, so the successor is carried or queued and never admitted.
    /// The caller owns no local place of the pool, so the sink gives none back.
    /// </para>
    /// <para>
    /// A run with compensations, a transition that waits or composes, and a compensation step have no carrier form yet, so
    /// the sink writes nothing for them and returns <see cref="CarriedOutcomeSettlement.Unsettled"/>. The eligibility of
    /// the kernel keeps such graphs off the carrier route.
    /// </para>
    /// </remarks>
    /// <param name="poolKernel">The pool kernel of the pool that carries the step.</param>
    /// <param name="claim">
    /// The expected claim: the run, its revision, the address of the carrier intent and the carrier lease. After a rotation
    /// through <c>hand_off_v2</c> the intent keeps the invocation of the step that it first carried, so the address names
    /// the carrier and not the step.
    /// </param>
    /// <param name="payload">The step, rebuilt from the run row.</param>
    /// <param name="outcome">The outcome of the step. A yield is not an outcome: the caller yields the carrier instead.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>What the sink committed.</returns>
    internal Task<CarriedOutcomeSettlement> SettleCarriedOutcomeAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.CarrierStepClaim claim,
        EmbeddedKernelStepPayload payload,
        StepExecutionOutcome outcome,
        CancellationToken cancellationToken) =>
        this.SettleCarriedOutcomeCoreAsync(poolKernel, claim, payload, outcome, holder: null, cancellationToken);

    /// <summary>
    /// Gets or sets a value indicating whether the in-process grant gives the outcome of a carried step to the sink as a
    /// detached caller, as the supervisor will. Only a test sets it, to run the detached form of the sink on a real host.
    /// </summary>
    internal bool CarriedOutcomesDetached { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the sink treats a detached caller as the in-process grant. Only a test sets
    /// it: it is the broken control of the detached form, so a successor in the same pool rotates the carrier through
    /// <c>hand_off_v2</c> and the case sees one intent where each step needs its own.
    /// </summary>
    internal bool CarrierSinkIgnoresDetachment { get; set; }

    /// <summary>Gets the number of outcomes that the sink committed. Only a test reads it.</summary>
    internal long CarriedOutcomesSettled => Interlocked.Read(ref this.carriedOutcomesSettled);

    /// <summary>Gets the number of outcomes that the sink did not apply: a stale claim or a refused successor. Only a test reads it.</summary>
    internal long CarriedOutcomesNotApplied => Interlocked.Read(ref this.carriedOutcomesNotApplied);

    /// <summary>What the in-process grant does after the sink committed the outcome of its carried step.</summary>
    private enum CarriedNext
    {
        Ended,
        Continued,
        HandedOff,
        NotApplied,
        Unsettled,
    }

    private async Task<CarriedOutcomeSettlement> SettleCarriedOutcomeCoreAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.CarrierStepClaim claim,
        EmbeddedKernelStepPayload payload,
        StepExecutionOutcome outcome,
        CarriedGrantHolder? holder,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(poolKernel);
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(payload);
        ArgumentNullException.ThrowIfNull(outcome);
        if (outcome.YieldRecheckAt is not null)
        {
            throw new ArgumentException("A yield is not an outcome. The caller yields the carrier.", nameof(outcome));
        }

        if (claim.Run.Generation != payload.RunIdentity.Generation ||
            claim.Run.Scope != payload.RunIdentity.Scope ||
            claim.ExpectedRevision != payload.ExpectedRunRevision)
        {
            throw new ArgumentException("The claim must name the run and the revision of the step.", nameof(claim));
        }

        Guid workId = claim.Claim.Work.Value;
        AllocatedWorkGrant grant;
        AllocationLease lease;
        if (holder is { } inProcess)
        {
            if (inProcess.Grant.KernelLease || inProcess.Grant.WorkId != workId || inProcess.Lease.LeaseId != claim.Claim.Lease.Value)
            {
                throw new ArgumentException("The grant of the host must hold the carrier lease of the claim.", nameof(claim));
            }

            grant = inProcess.Grant;
            lease = inProcess.Lease;
        }
        else
        {
            lease = new AllocationLease(workId, claim.Claim.Lease.Value, DateTimeOffset.MaxValue, CarrierIntent.KernelPayload(claim.Run));
            grant = new AllocatedWorkGrant(claim.Address.Tenant, claim.Address.InvocationId, workId, this.DatabaseNow, lease)
            {
                KernelLease = false,
            };
        }

        var run = claim.Run;
        string tenant = claim.Address.Tenant;
        var (finalOutcome, typedResult, invalidResult) = this.ValidateStepResult(payload, outcome);
        string restPool = this.RestPoolOf(payload) ?? poolKernel.PoolName;
        EmbeddedPoolKernel restKernel = this.TryGetPoolKernel(restPool, out var restPoolKernel) ? restPoolKernel : poolKernel;
        string originJson = JsonSerializer.Serialize(
            new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } ewc ? (int)ewc : null, ExecutionDeadline: payload.Inputs.ExecutionDeadline),
            DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        if (payload.CompensationStaged is { } compStaged)
        {
            holder?.Tracked.InTransition = true;
            bool compensated = await EmbeddedWorkflowKernelStore.CompleteKernelCompensationStepAsync(
                this,
                restKernel,
                this.dataSource!,
                restPool,
                tenant,
                run,
                payload.ExpectedRunRevision,
                workId,
                claim.Claim.Lease.Value,
                payload,
                compStaged,
                finalOutcome,
                typedResult,
                this.activations!,
                this.routes,
                this.DatabaseNow,
                cancellationToken,
                carrierClaim: claim.Claim);
            return compensated ? this.RestedSettlement(restKernel) : this.NotAppliedSettlement();
        }

        WorkflowActivation? activation = this.activations!.Find(payload.RunIdentity.ActivationId ?? string.Empty);
        bool runHasCompensations = activation is not null && this.EvaluateGraphEligibility(activation, payload.RunIdentity.Workflow).HasCompensations;
        (var transition, finalOutcome) = DurableCoordinator.PlanEmbeddedKernelContinuationOrReview(
            this.activations!,
            this.routes!,
            payload,
            workId,
            finalOutcome,
            typedResult,
            this.DatabaseNow,
            resultAlreadyCloned: this.stepExecutor is InProcessStepExecutor);
        if (transition is null)
        {
            return CarriedOutcomeSettlement.Unsettled(CarrierFormGap.NoTransition);
        }

        if (invalidResult is not null && transition.Failure is null)
        {
            transition.Carry([invalidResult.Match(
                review: static evidence => WorkflowKernel.KernelSideRecord.DecisionFailed(evidence),
                invalidResult: static evidence => WorkflowKernel.KernelSideRecord.DecisionFailed(evidence),
                noRun: static _ => throw new InvalidOperationException("A step has a run."))]);
        }

        if (finalOutcome.Kind == AllocationOutcomeKind.Succeeded &&
            runHasCompensations &&
            activation!.FindWorkflow(payload.RunIdentity.Workflow) is { } completedTable &&
            completedTable.Nodes.TryGetValue(payload.Intent.Node, out var completedNode) &&
            completedNode.Compensation is not null &&
            await EmbeddedWorkflowKernelStore.ReadKernelLedgerEntryAsync(
                this.dataSource!,
                new ScopedCompensationEvidenceProvider(rootServices),
                payload.RunIdentity,
                payload.Intent.Node,
                payload.Intent.InvocationId,
                workId,
                payload.EffectId,
                cancellationToken) is { } ledgerEntry)
        {
            transition.Carry([ledgerEntry]);
        }

        if (EmbeddedWorkflowKernelStore.EntersComposition(transition))
        {
            EmbeddedWorkflowKernelStore.KernelCompositionPlan? composition;
            try
            {
                composition = EmbeddedWorkflowKernelStore.PlanKernelComposition(
                    this.activations!, this.routes, rootServices.GetService<DurableTerminalMessages>(), restPool,
                    transition.ExpectedRunRevision, originJson, transition, this.DatabaseNow);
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
                holder?.Tracked.InTransition = true;
                return await this.TryStartKernelChildrenAsync(
                    restKernel, tenant, run, transition.ExpectedRunRevision, workId, claim.Claim.Lease.Value, children, cancellationToken, claim.Claim)
                    ? this.RestedSettlement(restKernel)
                    : this.NotAppliedSettlement();
            }

            if (composition is not EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded folded)
            {
                return CarriedOutcomeSettlement.Unsettled(CarrierFormGap.NoTransition);
            }

            transition = folded.Transition;
        }

        if (!transition.HasDispatch &&
            transition.WaitKind is KernelWaitKind.Sleep or KernelWaitKind.Signal or KernelWaitKind.Approval &&
            transition.NextNode is { } waitNode)
        {
            holder?.Tracked.InTransition = true;
            var registered = await EmbeddedWorkflowKernelStore.RegisterKernelWaitAsync(
                restKernel,
                restPool,
                tenant,
                run,
                transition.ExpectedRunRevision,
                claim: null,
                transition,
                callerTransaction: null,
                cancellationToken,
                claim.Claim);
            if (registered is null)
            {
                return this.NotAppliedSettlement();
            }

            var settled = this.RestedSettlement(restKernel);
            await EmbeddedWorkflowKernelStore.ConsumeBufferedKernelSignalsAsync(
                this.CreateWaitHost(restKernel),
                tenant,
                run,
                payload.RunIdentity,
                registered.Revision.Value,
                waitNode,
                transition.StateElement,
                transition.LoopIterations,
                originJson,
                registered.BufferedSignal,
                registered.Now,
                cancellationToken);
            return settled;
        }

        if (transition.IsSettled && transition.Status == "Failed" && runHasCompensations)
        {
            holder?.Tracked.InTransition = true;
            var rollback = await EmbeddedWorkflowKernelStore.TryStartUnhandledKernelFailureRollbackAsync(
                this,
                restKernel,
                this.dataSource!,
                restPool,
                tenant,
                run,
                transition.ExpectedRunRevision,
                workId,
                claim.Claim.Lease.Value,
                payload.RunIdentity,
                transition.StateElement,
                transition.LoopIterations,
                originJson,
                finalOutcome.Reason,
                transition.SideRecords,
                this.activations!,
                this.routes,
                this.DatabaseNow,
                cancellationToken,
                carrierClaim: claim.Claim);
            if (rollback is EmbeddedWorkflowKernelStore.KernelFailureRollback.Started)
            {
                return this.RestedSettlement(restKernel);
            }

            if (rollback is EmbeddedWorkflowKernelStore.KernelFailureRollback.PlanFailed unplanned)
            {
                transition = ReviewFailedRollbackPlan(payload, transition, unplanned.Error);
            }
        }

        bool detached = holder is null && !this.CarrierSinkIgnoresDetachment;
        if (transition.HasDispatch && transition.NextNode is not null)
        {
            string nextPoolName = transition.TargetPool ?? poolKernel.PoolName;
            bool samePool = string.Equals(nextPoolName, poolKernel.PoolName, StringComparison.Ordinal);
            bool fairnessKeyChanged = false;
            if (samePool &&
                poolKernel.ConfiguredAllocationLimits.FairnessKey is not null &&
                transition.NextIntent is { } nextIntent &&
                this.routes is not null)
            {
                string currentFairnessKey = (CarrierIntent.TryReadKernelSelection(lease.Payload, out var pinned) ? pinned.FairnessKey : null)
                    ?? this.routes.ProjectFairnessKey(run.GraphDigest, payload.Intent.Job, payload.Intent.InputBytes.AsSpan())
                    ?? string.Empty;
                string nextFairnessKey = this.routes.ProjectFairnessKey(run.GraphDigest, nextIntent.Job, nextIntent.InputBytes.AsSpan())
                    ?? string.Empty;
                fairnessKeyChanged = !string.Equals(currentFairnessKey, nextFairnessKey, StringComparison.Ordinal);
            }

            if (this.TryGetPoolKernel(nextPoolName, out var targetPoolKernel) && (!samePool || detached || fairnessKeyChanged))
            {
                holder?.Tracked.InTransition = true;
                var (crossApplied, crossNext, crossCarried) = await this.TryTransferStepHandoffAsync(
                    poolKernel,
                    targetPoolKernel,
                    holder?.RootGrant.DirectSingleSlotRunToken,
                    grant,
                    lease,
                    run,
                    transition,
                    cancellationToken,
                    mayReserve: holder is not null);
                if (!crossApplied)
                {
                    return this.NotAppliedSettlement();
                }

                Interlocked.Increment(ref this.carriedOutcomesSettled);
                if (crossNext is not null)
                {
                    return CarriedOutcomeSettlement.Continued(targetPoolKernel, crossNext);
                }

                if (crossCarried)
                {
                    targetPoolKernel.WakeCarrierIntake();
                }
                else
                {
                    targetPoolKernel.RecordQueuedWaiterAdded();
                    this.TriggerTimedPoolSweep(targetPoolKernel.PoolName);
                }

                return CarriedOutcomeSettlement.HandedOff(targetPoolKernel, crossCarried);
            }

            if (detached)
            {
                return CarriedOutcomeSettlement.Unsettled(CarrierFormGap.NoTargetPool);
            }

            holder?.Tracked.InTransition = true;
            var next = await poolKernel.EnqueueFusedStepHandoffAsync(grant, lease, run, transition, cancellationToken);
            if (next is null)
            {
                return this.NotAppliedSettlement();
            }

            Interlocked.Increment(ref this.carriedOutcomesSettled);
            return CarriedOutcomeSettlement.Continued(poolKernel, next);
        }

        (transition, var terminalMessage) = this.HasEmittingTerminalEnd(
            payload.RunIdentity.ActivationId,
            payload.RunIdentity.Workflow.Name,
            payload.RunIdentity.Workflow.Version,
            transition.TerminalEndNode)
            ? await this.StageKernelTerminalMessageAsync(
                transition, originJson, WorkflowKernel.DecisionInputKind.Job, payload.Intent.InvocationId, cancellationToken)
            : (transition, null);
        holder?.Tracked.InTransition = true;
        bool applied = await poolKernel.EnqueueFusedTerminalStepAsync(
            holder?.RootGrant ?? grant,
            grant,
            lease,
            run,
            previousResultReference: string.Empty,
            transition,
            fromDispatcherWorker: holder is not null,
            CancellationToken.None);
        if (!applied)
        {
            return this.NotAppliedSettlement();
        }

        Interlocked.Increment(ref this.carriedOutcomesSettled);
        if (terminalMessage is { } staged)
        {
            await this.CompleteKernelTerminalMessageAsync(poolKernel, transition, staged, CancellationToken.None);
        }

        if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(run.Scope))
        {
            this.HintParentWake();
        }

        return CarriedOutcomeSettlement.Ended;
    }

    /// <summary>
    /// Makes the move to review of a run whose step failed with no handler and whose rollback could not be planned, because
    /// a compensation function of the program failed (DR-5). The entries of the ledger stay pending. The review keeps the
    /// ledger entry of a step that applied, and drops the other records of <paramref name="failed"/>: a review does not end
    /// the run, so it settles no parent and sends no terminal message, and one revision holds one decision failure.
    /// </summary>
    /// <param name="payload">The step.</param>
    /// <param name="failed">The transition that ended the run as failed.</param>
    /// <param name="error">The failure of the compensation function.</param>
    /// <returns>The transition to review.</returns>
    private static DurableCoordinator.EmbeddedKernelTransition ReviewFailedRollbackPlan(
        EmbeddedKernelStepPayload payload, DurableCoordinator.EmbeddedKernelTransition failed, Exception error)
    {
        var review = DurableCoordinator.ReviewEmbeddedKernelStep(payload, WorkflowKernel.DecisionFailure.Of(
            error, WorkflowKernel.DecisionInputKind.Job, payload.Intent.Node, payload.Intent.InvocationId.ToString("D")));
        WorkflowKernel.KernelSideRecord[] applied = [.. (failed.SideRecords ?? []).Where(static record => record.IsLedgerEntry)];
        if (applied.Length > 0)
        {
            review.Carry(applied);
        }

        return review;
    }

    /// <summary>The allocator whose grant and claim the supervisor uses for an intent of a kernel run.</summary>
    private static readonly PostgresAllocator SupervisedGrantAllocator = new();

    /// <summary>Tells whether <paramref name="pool"/> is a supervised pool whose kernel runs carry their steps on this host.</summary>
    /// <param name="pool">The pool.</param>
    /// <returns>True for a supervised pool kernel.</returns>
    internal bool IsSupervisedKernelPool(string pool) =>
        this.isReady && this.poolKernels.TryGetValue(pool, out var poolKernel) && poolKernel.Supervised;

    /// <summary>
    /// Grants and claims, in <paramref name="transaction"/>, the next intent of a kernel run in the supervised pool
    /// <paramref name="pool"/> (task 4.1 step (v-d)). The allocator grants in the order of the pool. Only the intent of a
    /// kernel run whose pinned activation a dispatcher role of this host serves is authorized, with the pinned latest
    /// external admission, so an intent of a document run at the head of the pool is left to the document grant. The claim
    /// is a supervised lease. As in the intake of a direct carrier pool, an intent whose run is no longer carried is
    /// completed as superseded in the same transaction, and null is returned.
    /// </summary>
    /// <param name="transaction">The transaction of the grant.</param>
    /// <param name="pool">The supervised pool.</param>
    /// <param name="roles">The roles of the host.</param>
    /// <param name="duration">The duration of the lease.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The claim, the carried step and the expiry of the lease, or null.</returns>
    internal async Task<(SupervisedClaim Claim, KernelSupervisedStep Step, DateTimeOffset LeaseExpiresAt)?> GrantSupervisedStepAsync(
        NpgsqlTransaction transaction,
        string pool,
        IReadOnlyCollection<HostActivationCheck> roles,
        TimeSpan duration,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(roles);
        if (!this.isReady || !this.poolKernels.TryGetValue(pool, out var poolKernel) || !poolKernel.Supervised)
        {
            return null;
        }

        var limits = poolKernel.ConfiguredAllocationLimits;
        var (selected, result) = await SupervisedGrantAllocator.GrantAuthorizedWorkflowAsync(
            transaction,
            pool,
            limits,
            async (address, token) =>
            {
                string? payload = await WorkflowKernel.ReadIntentPayloadAsync(transaction, address, token);
                if (!CarrierIntent.TryReadKernelSelection(payload, out var pinned) ||
                    await WorkflowKernel.ReadKernelRunPinAsync(transaction, address.Tenant, payload, token) is not { } pin ||
                    !ServesRun(roles, pin.DeploymentId, pin.GraphDigest))
                {
                    return null;
                }

                return new WorkflowGrantAuthorization(limits, pinned.LatestExternalAdmission);
            },
            cancellationToken,
            poolKernel.CarrierPoolCeiling);
        if (selected is not { } granted || result.Receipt is not { } receipt)
        {
            return null;
        }

        var lease = await SupervisedGrantAllocator.ClaimSupervisedAsync(transaction, granted.Tenant, receipt.WorkId, duration, cancellationToken);
        if (lease is null ||
            await poolKernel.TakeSupervisedGrantAsync(transaction, granted, receipt.WorkId, receipt.AdmittedAt, lease, cancellationToken) is not { } carried ||
            this.ProjectSupervisedStep(new WorkflowKernel.SupervisedCarrier(carried.Step, carried.Selection, receipt.AdmittedAt), granted, receipt.WorkId) is not { } step)
        {
            return null;
        }

        return (new SupervisedClaim(granted, receipt.WorkId, lease.LeaseId), step, lease.ExpiresAt);
    }

    /// <summary>
    /// Reads, in the transaction of the supervisor, the step that a claim of a supervised pool carries (task 4.1 step
    /// (v-c)), and rebuilds its payload as the intake of a direct carrier pool does. With <paramref name="lockRun"/> the
    /// run row is read <c>FOR KEY SHARE</c>, so the caller keeps the lock order generation, run, intent.
    /// </summary>
    /// <param name="transaction">The transaction of the supervisor.</param>
    /// <param name="address">The address of the claim.</param>
    /// <param name="workId">The carrier work of the claim.</param>
    /// <param name="lockRun">True to read the run row <c>FOR KEY SHARE</c>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The carried step, or null when the claim carries no kernel run that is still carried.</returns>
    internal async Task<KernelSupervisedStep?> ReadSupervisedStepAsync(
        NpgsqlTransaction transaction,
        DispatchAddress address,
        Guid workId,
        bool lockRun,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (!this.isReady || this.routes is null)
        {
            return null;
        }

        var carrier = await WorkflowKernel.ReadSupervisedCarrierAsync(transaction.Connection!, transaction, address, workId, lockRun, cancellationToken);
        return carrier is null ? null : this.ProjectSupervisedStep(carrier, address, workId);
    }

    internal async Task<KernelSupervisedStep?> ReadSupervisedStepAsync(SupervisedClaim claim, CancellationToken cancellationToken)
    {
        if (!this.isReady || this.dataSource is null || this.routes is null)
        {
            return null;
        }

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        var carrier = await WorkflowKernel.ReadSupervisedCarrierAsync(connection, null, claim.Address, claim.WorkId, lockRun: false, cancellationToken);
        return carrier is null ? null : this.ProjectSupervisedStep(carrier, claim.Address, claim.WorkId);
    }

    /// <summary>
    /// Gives the outcome of a step that the attempt supervisor carried to the outcome sink (task 4.1 step (v-d)). It reads
    /// the step again on its own connection with no lock, because the sink is fenced by the claim and the revision: a run
    /// that moved on, or a carrier lease that another owner holds, writes nothing and gives
    /// <see cref="CarriedOutcomeSettlement.NotApplied"/>. The supervisor is a detached caller, so each successor gets its
    /// own intent.
    /// </summary>
    /// <param name="claim">The claim of the supervisor.</param>
    /// <param name="outcome">The outcome of the step.</param>
    /// <param name="result">The typed result of a step that succeeded, or null.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>What the sink committed.</returns>
    internal async Task<CarriedOutcomeSettlement> SettleSupervisedOutcomeAsync(
        SupervisedClaim claim,
        AllocationOutcome outcome,
        DurableTypedResult? result,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(outcome);
        if (!this.isReady || this.dataSource is null || this.routes is null)
        {
            return this.NotAppliedSettlement();
        }

        var step = await this.ReadSupervisedStepAsync(claim, cancellationToken);
        if (step is null || !this.poolKernels.TryGetValue(step.View.Route.Pool, out var poolKernel) || !poolKernel.Supervised)
        {
            return this.NotAppliedSettlement();
        }

        return await this.SettleCarriedOutcomeAsync(
            poolKernel,
            step.ClaimFor(claim),
            step.Payload,
            new StepExecutionOutcome { Outcome = outcome, Result = result },
            cancellationToken);
    }

    /// <summary>
    /// Rebuilds the payload of a carried step of a supervised pool from its run row, as the intake of a direct carrier pool
    /// does, and builds the view of its visit from the pinned choices. The intent of the step must be its own: the
    /// supervisor is a detached caller, so a carrier never rotates to a later step.
    /// </summary>
    private KernelSupervisedStep? ProjectSupervisedStep(WorkflowKernel.SupervisedCarrier carrier, DispatchAddress address, Guid workId)
    {
        if (this.routes is null ||
            this.TryReconstructRecoveredStepPayload(carrier.Step, out var payload) != PayloadReconstructionStatus.Success ||
            payload is null ||
            payload.CompensationStaged is not null ||
            payload.Intent.Address != address)
        {
            return null;
        }

        var view = this.routes.ProjectKernelVisit(
            payload.Intent,
            carrier.Selection,
            payload.WorkClass,
            new AllocationReceipt(address.InvocationId, workId, carrier.AdmittedAt)) with
        {
            InheritedEffectId = carrier.Selection.InheritedEffectId ?? payload.EffectId,
            EffectTransfer = payload.EffectTransfer,
        };
        bool evidence = this.activations?.Find(payload.RunIdentity.ActivationId ?? string.Empty) is { } activation &&
            InferenceCompletion.RequiresEvidence(activation.Manifest, payload.Intent.Job);
        return new KernelSupervisedStep(carrier.Step.Run, carrier.Step.Revision, payload, carrier.Selection, view, evidence);
    }

    /// <summary>Tells whether a dispatcher role of the host serves the run with the pinned activation and graph digest.</summary>
    private static bool ServesRun(IReadOnlyCollection<HostActivationCheck> roles, string deploymentId, string graphDigest)
    {
        foreach (var role in roles)
        {
            if (role.Role == ServiceRole.Dispatcher && role.GraphDigest == graphDigest &&
                (role.ActivationId is null || role.ActivationId == deploymentId))
            {
                return true;
            }
        }

        return false;
    }

    private CarriedOutcomeSettlement NotAppliedSettlement()
    {
        Interlocked.Increment(ref this.carriedOutcomesNotApplied);
        return CarriedOutcomeSettlement.NotApplied;
    }

    /// <summary>
    /// Gives the settlement of a carried step whose transition left the carrier for a resting position of the run: a wait,
    /// the start of children or a fork, or a rollback step (task 4.1). The run rests in <paramref name="restKernel"/>, the
    /// plain pool of its graph, and the next step, when there is one, is queued or carried there. The caller gives back
    /// its place, as after a hand-off.
    /// </summary>
    private CarriedOutcomeSettlement RestedSettlement(EmbeddedPoolKernel restKernel)
    {
        Interlocked.Increment(ref this.carriedOutcomesSettled);
        return CarriedOutcomeSettlement.HandedOff(restKernel, false);
    }

    /// <summary>
    /// Gives the pool in which a run of a carried step rests (task 4.1, DR-8): the plain pool of its graph that
    /// <see cref="EvaluateGraphEligibility"/> chose. A wait, the parent of children or arms, and the start rows of children
    /// that begin at a position that is not a dispatch are there, because that pool claims start rows and drains due waits
    /// under kernel leases, and a pool that needs a carrier takes only its intents.
    /// </summary>
    /// <param name="payload">The carried step.</param>
    /// <returns>The pool, or null when the graph is not eligible.</returns>
    private string? RestPoolOf(EmbeddedKernelStepPayload payload) =>
        !this.CarriedRestsInStepPool &&
        this.activations?.Find(payload.RunIdentity.ActivationId ?? string.Empty) is { } activation &&
        this.EvaluateGraphEligibility(activation, payload.RunIdentity.Workflow) is { Eligible: true } eligibility
            ? eligibility.Pool
            : null;

    /// <summary>
    /// Checks the result of a step that succeeded against the result contract of its job: the schema, the reader of the
    /// executable and the result reference. A result that fails becomes a failed outcome, <c>InvalidStepResult</c>, with
    /// the evidence of the decision failure that the transition carries.
    /// </summary>
    /// <param name="payload">The step.</param>
    /// <param name="stepOutcome">The outcome of the step.</param>
    /// <returns>The outcome to plan with, the typed result, and the evidence of an invalid result or null.</returns>
    private (AllocationOutcome Outcome, DurableTypedResult? Result, WorkflowKernel.DecisionFailureOutcome? Invalid) ValidateStepResult(
        EmbeddedKernelStepPayload payload,
        StepExecutionOutcome stepOutcome)
    {
        AllocationOutcome finalOutcome = stepOutcome.Outcome;
        DurableTypedResult? typedResult = stepOutcome.Result;
        if (finalOutcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            return (finalOutcome, typedResult, null);
        }

        bool validResult = false;
        if (typedResult is { } res &&
            payload.Intent.Executable is { } executable &&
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

        if (validResult)
        {
            return (finalOutcome, typedResult, null);
        }

        var invalid = WorkflowKernel.DecisionFailureOutcome.InvalidResult(WorkflowKernel.DecisionFailure.Of(
            "InvalidStepResult",
            WorkflowKernel.DecisionInputKind.Job,
            payload.Intent.Node,
            payload.Intent.InvocationId.ToString("D"),
            typedResult is { } unfit && unfit.Value.ValueKind != JsonValueKind.Undefined
                ? "{\"schema\":" + JsonSerializer.Serialize(unfit.Schema, DurableDefaultJsonContext.Default.String) + ",\"result\":" + unfit.Value.GetRawText() + "}"
                : null));
        return (new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "InvalidStepResult"), null, invalid);
    }

    /// <summary>The in-process grant that gives the outcome of its carried step to the sink and can run the next step.</summary>
    /// <param name="RootGrant">The first grant of this execution, which owns the local place of the pool.</param>
    /// <param name="Grant">The grant of the step, which holds the carrier lease.</param>
    /// <param name="Lease">The carrier lease.</param>
    /// <param name="Tracked">The lease that the renewal tick tracks; the sink marks it in transition before each commit.</param>
    private sealed record CarriedGrantHolder(AllocatedWorkGrant RootGrant, AllocatedWorkGrant Grant, AllocationLease Lease, ActiveKernelLease Tracked);

    /// <summary>The kind of transition that has no carrier form yet, so the sink writes nothing for it.</summary>
    internal enum CarrierFormGap
    {
        /// <summary>The planner gave no transition: the run or its activation is gone, or a composition could not be planned.</summary>
        NoTransition,

        /// <summary>A detached caller hands off to a pool that has no pool kernel on this host.</summary>
        NoTargetPool,
    }

    /// <summary>
    /// What the outcome sink committed for a carried step. The set is closed: a caller handles each case through
    /// <see cref="Match{TResult}"/>.
    /// </summary>
    [Bifrost.Conventions.ClosedOutcome]
    internal abstract class CarriedOutcomeSettlement
    {
        private CarriedOutcomeSettlement()
        {
        }

        /// <summary>Gets the case of a terminal transition that committed through <c>finish_carriers_v2</c>.</summary>
        internal static CarriedOutcomeSettlement Ended { get; } = new EndedOutcome();

        /// <summary>Gets the case of a stale claim or a refused successor intent. Nothing is written.</summary>
        internal static CarriedOutcomeSettlement NotApplied { get; } = new NotAppliedOutcome();

        /// <summary>The successor holds a lease that this host runs next: a rotated carrier, or an admitted place.</summary>
        /// <param name="pool">The pool kernel of the successor.</param>
        /// <param name="next">The grant, the lease and the payload of the successor.</param>
        /// <returns>The case.</returns>
        internal static CarriedOutcomeSettlement Continued(
            EmbeddedPoolKernel pool,
            WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant next) =>
            new ContinuedOutcome(pool, next);

        /// <summary>The successor waits in its pool: an allocator intent when carried, or a queue row. Its pool was woken.</summary>
        /// <param name="pool">The pool kernel of the successor.</param>
        /// <param name="carried">True when the successor has an allocator intent.</param>
        /// <returns>The case.</returns>
        internal static CarriedOutcomeSettlement HandedOff(EmbeddedPoolKernel pool, bool carried) => new HandedOffOutcome(pool, carried);

        /// <summary>The transition has no carrier form yet. Nothing is written, and the claim is still the caller's.</summary>
        /// <param name="gap">The kind of transition.</param>
        /// <returns>The case.</returns>
        internal static CarriedOutcomeSettlement Unsettled(CarrierFormGap gap) => new UnsettledOutcome(gap);

        internal abstract TResult Match<TResult>(
            Func<TResult> ended,
            Func<EmbeddedPoolKernel, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant, TResult> continued,
            Func<EmbeddedPoolKernel, bool, TResult> handedOff,
            Func<TResult> notApplied,
            Func<CarrierFormGap, TResult> unsettled);

        private sealed class EndedOutcome : CarriedOutcomeSettlement
        {
            internal override TResult Match<TResult>(
                Func<TResult> ended,
                Func<EmbeddedPoolKernel, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant, TResult> continued,
                Func<EmbeddedPoolKernel, bool, TResult> handedOff,
                Func<TResult> notApplied,
                Func<CarrierFormGap, TResult> unsettled) => ended();
        }

        private sealed class NotAppliedOutcome : CarriedOutcomeSettlement
        {
            internal override TResult Match<TResult>(
                Func<TResult> ended,
                Func<EmbeddedPoolKernel, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant, TResult> continued,
                Func<EmbeddedPoolKernel, bool, TResult> handedOff,
                Func<TResult> notApplied,
                Func<CarrierFormGap, TResult> unsettled) => notApplied();
        }

        private sealed class ContinuedOutcome(
            EmbeddedPoolKernel pool,
            WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant next) : CarriedOutcomeSettlement
        {
            internal override TResult Match<TResult>(
                Func<TResult> ended,
                Func<EmbeddedPoolKernel, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant, TResult> continued,
                Func<EmbeddedPoolKernel, bool, TResult> handedOff,
                Func<TResult> notApplied,
                Func<CarrierFormGap, TResult> unsettled) => continued(pool, next);
        }

        private sealed class HandedOffOutcome(EmbeddedPoolKernel pool, bool carried) : CarriedOutcomeSettlement
        {
            internal override TResult Match<TResult>(
                Func<TResult> ended,
                Func<EmbeddedPoolKernel, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant, TResult> continued,
                Func<EmbeddedPoolKernel, bool, TResult> handedOff,
                Func<TResult> notApplied,
                Func<CarrierFormGap, TResult> unsettled) => handedOff(pool, carried);
        }

        private sealed class UnsettledOutcome(CarrierFormGap gap) : CarriedOutcomeSettlement
        {
            internal override TResult Match<TResult>(
                Func<TResult> ended,
                Func<EmbeddedPoolKernel, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant, TResult> continued,
                Func<EmbeddedPoolKernel, bool, TResult> handedOff,
                Func<TResult> notApplied,
                Func<CarrierFormGap, TResult> unsettled) => unsettled(gap);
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
    /// when the successor was not admitted. A same-pool successor never reserves, so it always queues. A caller that cannot
    /// run an admitted successor in this host (a detached caller of the outcome sink) passes false for
    /// <c>mayReserve</c>, so its successor is never admitted.
    /// <para>
    /// The decision for each successor (DR-8): a successor whose pool needs a carrier gets
    /// <see cref="CrossPoolTarget.Carrier"/>, built by <see cref="CarrierFor"/> from its allocation request, and never a
    /// reserved place. Its intent commits with the step, and the caller wakes the intake of the target pool after the
    /// commit. A carried step whose successor is in its own carrier pool does not come here: the lane rotates its carrier
    /// through <c>hand_off_v2</c>.
    /// </para>
    /// </remarks>
    private async Task<(bool Applied, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant? Next, bool Carried)> TryTransferStepHandoffAsync(
        EmbeddedPoolKernel sourcePoolKernel,
        EmbeddedPoolKernel targetPoolKernel,
        object? directRunToken,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        WorkflowKernel.Run kernelRun,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken,
        bool mayReserve = true)
    {
        if (this.dataSource is null)
        {
            return (false, null, false);
        }

        var carrier = this.CarrierFor(targetPoolKernel, currentGrant.Tenant, kernelRun, transition, continuation: true);
        bool reservedTargetSlot = carrier is null && mayReserve &&
            !ReferenceEquals(sourcePoolKernel, targetPoolKernel) &&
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
                    reservedTargetSlot,
                    carrier),
                directRunToken,
                cancellationToken);
            var next = outcome.Match<(bool Applied, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant? Next, bool Carried)>(
                admitted: static grant => (true, grant, false),
                queued: static () => (true, null, false),
                carried: static _ => (true, null, true),
                refused: static _ => (false, null, false),
                notApplied: static () => (false, null, false));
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

    /// <summary>
    /// Starts a kernel run in <paramref name="poolKernel"/>. A first step in a pool that needs a carrier starts on the
    /// carrier route (DR-8): one call writes the run and the allocator intent of the step, and the intake of the pool is
    /// woken after the commit. Any other start goes through the slot lane of the pool as before.
    /// </summary>
    /// <param name="poolKernel">The pool kernel of the first step, or of the run when it starts at no dispatch.</param>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run key.</param>
    /// <param name="operationKey">The operation key of the start, or null.</param>
    /// <param name="transition">The first transition of the run.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The outcome of the start.</returns>
    internal async Task<EmbeddedKernelStartOutcome> StartKernelRunAsync(
        EmbeddedPoolKernel poolKernel,
        string tenant,
        WorkflowKernel.Run run,
        string? operationKey,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken)
    {
        if (this.CarrierFor(poolKernel, tenant, run, transition, continuation: false) is not { } carrier)
        {
            var plainOutcome = await poolKernel.EnqueueNewWorkflowRunCommitAsync(tenant, run, operationKey, transition, cancellationToken);
            if (plainOutcome.Inserted && poolKernel.SubmitOnly && this.dataSource is { } source)
            {
                PostgresWakeNotifier.SharedFor(source).ScheduleNotify(poolKernel.PoolName);
            }

            return plainOutcome;
        }

        var outcome = await poolKernel.StartCarriedRunAsync(tenant, run, operationKey, transition, carrier, cancellationToken);
        if (outcome.Inserted)
        {
            if (poolKernel.SubmitOnly)
            {
                if (this.dataSource is { } source)
                {
                    NotifyRemoteQueuedCarrierStart(source, poolKernel.PoolName);
                }
            }
            else
            {
                poolKernel.WakeCarrierIntake();
            }
        }

        return outcome;
    }

    /// <summary>
    /// Gets or sets a value indicating whether the host sends no carrier for a successor, as before task 4.1 step (iv).
    /// Only a test sets it: it is the broken control of the decision for each successor, so a successor in a pool that
    /// needs a carrier gets no allocator intent, and the case sees it.
    /// </summary>
    internal bool SuccessorCarrierDecisionOff { get; set; }

    /// <summary>
    /// Decides whether the next step of <paramref name="transition"/> needs a carrier, and builds its allocator intent
    /// when it does (DR-8). The step needs one when <paramref name="target"/> is a pool that needs a carrier. The intent
    /// is built from the allocation request of the step, as the allocator would record it: the generation scope and the
    /// generation of the run, the prepared invocation, the fairness key that the route projects from the input, the work
    /// class of the route, and a payload that names only the run (<see cref="CarrierIntent.KernelPayload"/>).
    /// </summary>
    /// <remarks>
    /// The admission window is the time from the recorded instant to the admission deadline of the step, and at most the
    /// window of the pool. When the deadline has already passed, the window is one lease, so the intake still grants the
    /// step and the step itself ends with <c>DeadlineElapsed</c>, as on a kernel lease. The window is a duration, and the
    /// function adds it to its own sample (U-16).
    /// </remarks>
    /// <param name="target">The pool kernel of the next step.</param>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run key.</param>
    /// <param name="transition">The transition whose next step is decided.</param>
    /// <param name="continuation">True for a successor of a step, false for the first step of a run.</param>
    /// <param name="firstGrantDelay">
    /// The least delay of the first grant, or null: the delay of a retried dispatch, which the carrier form takes in place of
    /// the not-before instant of a queue row (task 4.1).
    /// </param>
    /// <returns>The intent, or null when the next step needs no carrier.</returns>
    internal CarrierIntent? CarrierFor(
        EmbeddedPoolKernel target,
        string tenant,
        WorkflowKernel.Run run,
        DurableCoordinator.EmbeddedKernelTransition transition,
        bool continuation,
        TimeSpan? firstGrantDelay = null) =>
        transition.NextIntent is { } next
            ? this.CarrierFor(target, tenant, run, next, transition.StagedInheritedEffectId, continuation, firstGrantDelay, transition.WorkClass)
            : null;

    /// <summary>
    /// Decides whether the step <paramref name="next"/> of <paramref name="run"/> needs a carrier in <paramref name="target"/>,
    /// and builds its allocator intent when it does. This form serves a step that has no planned transition of its own: the
    /// first step of a child or a fork arm (task 4.1).
    /// </summary>
    /// <param name="target">The pool kernel of the step.</param>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run key.</param>
    /// <param name="next">The dispatch of the step.</param>
    /// <param name="inheritedEffectId">The worker effect identity that the step inherits, or null.</param>
    /// <param name="continuation">True for a successor of a step, false for the first step of a run.</param>
    /// <param name="firstGrantDelay">The least delay of the first grant, or null.</param>
    /// <param name="workClass">The class of the run. It takes precedence over the class of the route.</param>
    /// <returns>The intent, or null when the step needs no carrier.</returns>
    internal CarrierIntent? CarrierFor(
        EmbeddedPoolKernel target,
        string tenant,
        WorkflowKernel.Run run,
        DispatchIntent next,
        Guid? inheritedEffectId,
        bool continuation,
        TimeSpan? firstGrantDelay = null,
        WorkflowWorkClass? workClass = null)
    {
        ArgumentNullException.ThrowIfNull(next);
        if (!target.NeedsCarrier || this.routes is not { } dispatchRoutes ||
            (continuation && this.SuccessorCarrierDecisionOff))
        {
            return null;
        }

        var limits = target.ConfiguredAllocationLimits;
        TimeSpan window = next.AdmissionDeadline - this.DatabaseNow;
        if (window <= TimeSpan.Zero)
        {
            window = this.leaseDuration;
        }

        if (limits.MaximumAdmissionWindow is { } longest && longest < window)
        {
            window = longest;
        }

        var request = CarrierRequest(
            dispatchRoutes,
            tenant,
            run,
            next,
            target.PoolName,
            limits,
            continuation,
            dispatchRoutes.PinKernelSelection(next, inheritedEffectId),
            workClass);
        TimeSpan? pinnedDelay = request.FirstGrantAfter is { } firstGrant
            ? (firstGrant > this.DatabaseNow ? firstGrant - this.DatabaseNow : TimeSpan.Zero)
            : null;
        TimeSpan? grantDelay = firstGrantDelay is { Ticks: > 0 } least
            ? (pinnedDelay is { } pinned && pinned > least ? pinned : least)
            : pinnedDelay;
        var route = dispatchRoutes.Find(run.GraphDigest, next.Job);
        var effectivePending = route is { } foundRoute
            ? target.ConfiguredPendingLimits with
            {
                RoutePerTenant = foundRoute.Pending.RoutePerTenant ?? target.ConfiguredPendingLimits.RoutePerTenant,
                ClassWatermarks = foundRoute.Pending.ClassWatermarks ?? target.ConfiguredPendingLimits.ClassWatermarks,
                TenantClassWatermarks = foundRoute.Pending.TenantClassWatermarks ?? target.ConfiguredPendingLimits.TenantClassWatermarks,
            }
            : target.ConfiguredPendingLimits;
        return CarrierIntent.For(
            request,
            effectivePending,
            limits,
            window,
            grantDelay,
            route?.Priority ?? 0);
    }

    /// <summary>
    /// Builds the allocation request of a carried step of a kernel run, as <see cref="DurableDispatchRoutes.Request"/>
    /// builds it from a visit (task 4.1 step (v-b)). The payload names the run and holds the choices that the step pinned
    /// at its admission (<see cref="CarrierIntent.KernelPayload(WorkflowKernel.Run, PinnedSelection)"/>). The fairness key,
    /// the latest external admission and the first grant come from those choices, so the allocator admits the step as it
    /// admits the visit of the document path, and a later reader never selects again.
    /// </summary>
    /// <param name="routes">The dispatch routes of the host.</param>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run key.</param>
    /// <param name="next">The dispatch intent of the step.</param>
    /// <param name="pool">The pool of the step.</param>
    /// <param name="limits">The dispatch policy of the pool.</param>
    /// <param name="continuation">True for a successor of a step, false for the first step of a run.</param>
    /// <param name="selection">The choices that the step pinned at its admission.</param>
    /// <param name="workClass">The class requested by the caller for this run.</param>
    /// <returns>The allocation request.</returns>
    internal static AllocationRequest CarrierRequest(
        DurableDispatchRoutes routes,
        string tenant,
        WorkflowKernel.Run run,
        DispatchIntent next,
        string pool,
        AllocationLimits limits,
        bool continuation,
        PinnedSelection selection,
        WorkflowWorkClass? workClass = null)
    {
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(next);
        ArgumentNullException.ThrowIfNull(selection);
        var route = routes.Find(run.GraphDigest, next.Job);
        return new AllocationRequest(
            tenant,
            run.Scope,
            run.Generation,
            next.InvocationId,
            pool,
            next.OperationKey + ":" + next.InvocationId.ToString("N"),
            CarrierIntent.KernelPayload(run, selection),
            next.AdmissionDeadline)
        {
            FairnessKey = limits.FairnessKey is null ? null : selection.FairnessKey ?? string.Empty,
            LatestExternalAdmission = selection.LatestExternalAdmission,
            FirstGrantAfter = selection.FirstGrantAfter,
            WorkClass = DurableJobRoute.ToAllocationClass(workClass ?? route?.WorkClass),
            IsContinuation = continuation,
        };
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
            await this.ReleaseGrantAsync(poolKernel, currentGrant, currentLease);
            return;
        }

        if (!currentGrant.KernelLease)
        {
            await this.ReleaseGrantAsync(poolKernel, currentGrant, currentLease);
        }

        _ = poolKernel.Generation.Run(() => this.SweepPoolAsync(poolKernel.PoolName, reclaimExpired: true, stoppingToken));
    }

    /// <summary>
    /// The typed claim of a carried step for the carrier forms of its lease operations (U-10, U-13), or null for a step
    /// that holds a kernel lease. It is also null when a test set the broken control
    /// <see cref="WorkflowKernel.CarrierRetryOnRunRow"/>, so the step sends the forms of a kernel lease as before.
    /// </summary>
    private void RemoveOwnedCarriedAddress(Guid workId, AllocatedWorkGrant ownerGrant)
    {
        if (!this.carriedAddresses.IsEmpty &&
            this.carriedAddresses.TryGetValue(workId, out var current) &&
            ReferenceEquals(current.OwnerGrant, ownerGrant))
        {
            this.carriedAddresses.TryRemove(new KeyValuePair<Guid, CarriedGrantAddress>(workId, current));
        }
    }

    private WorkflowKernel.CarrierStepClaim? CarrierClaimOf(
        EmbeddedPoolKernel poolKernel,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        WorkflowKernel.Run run,
        int expectedRevision) =>
        !grant.KernelLease && !poolKernel.CarrierRetryOnRunRow && this.carriedAddresses.TryGetValue(grant.WorkId, out var carriedEntry)
            ? new WorkflowKernel.CarrierStepClaim(
                run,
                expectedRevision,
                carriedEntry.Address,
                new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId)))
            : null;

    /// <summary>
    /// Gives up the lease of a step that cannot go on. A kernel lease gives back its pool place (<c>release_slot_v2</c>).
    /// A carrier lapses under its claim (<c>release_carriers_v1</c>), so the next intake of the pool takes it back and
    /// settles it when the run moved on (U-12); the pool is told that carried work waits.
    /// </summary>
    private async ValueTask ReleaseGrantAsync(EmbeddedPoolKernel poolKernel, AllocatedWorkGrant grant, AllocationLease lease)
    {
        if (grant.KernelLease)
        {
            _ = await poolKernel.ReleaseKernelSlotAsync(grant.Tenant, grant.WorkId, lease.LeaseId);
            return;
        }

        if (this.carriedAddresses.TryGetValue(grant.WorkId, out var carriedEntry))
        {
            _ = await poolKernel.ReleaseCarriersAsync(
                [(carriedEntry.Address, new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId)))]);
            poolKernel.MarkCarrierHint();
        }
    }

    /// <summary>
    /// Lets the lease of a step lapse at drain or shutdown, as a lost host leaves it, so the next owner takes the step
    /// back. A kernel lease goes through the kernel store; a carrier goes through <c>release_carriers_v1</c> (U-10).
    /// </summary>
    private async Task ExpireOwnedLeaseAsync(EmbeddedPoolKernel poolKernel, ActiveKernelLease lease)
    {
        if (this.carriedAddresses.TryGetValue(lease.WorkId, out var carriedEntry))
        {
            _ = await poolKernel.ReleaseCarriersAsync(
                [(carriedEntry.Address, new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(lease.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId)))]);
            return;
        }

        await ExpireOwnedLeasesAsync(this.dataSource!, [lease]);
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
            List<SupervisedClaim>? carriers = null;
            for (int i = 0; i < count; i++)
            {
                if (this.carriedAddresses.TryGetValue(workIds[i], out var carriedEntry))
                {
                    (carriers ??= []).Add(new SupervisedClaim(carriedEntry.Address, workIds[i], leaseIds[i]));
                }
            }

            if (carriers is not null)
            {
                renewed.UnionWith(await PostgresAllocator.RenewLeaseBatchAsync(this.dataSource, carriers, this.leaseDuration, cancellationToken));
            }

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

    /// <summary>A clock sample of the database and the monotonic timestamp of the host when it received the sample.</summary>
    private sealed record DatabaseClockSample(DateTimeOffset At, long Timestamp);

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
        private readonly Bifrost.Conventions.Shared.MonotonicWakeSignal reclaimAtWakeSignal = new();
        private bool timersDisposed;
        private long carrierIntakes;
        private long carrierHintSequence = 1;
        private long observedCarrierHintSequence;
        private bool hasQueuedCarrierStarts;
        private long observedQueuedCarrierWakeEpoch;

        public EmbeddedPoolKernel(
            EmbeddedWorkflowKernelService host,
            KernelGeneration generation,
            NpgsqlDataSource dataSource,
            string pool,
            string serviceSchema,
            TimeSpan stepLeaseDuration,
            WorkflowPendingLimits pendingLimits,
            AllocationLimits allocationLimits,
            DirectPoolSlotTracker slotTracker,
            int poolCeiling = 0,
            bool supervised = false,
            bool submitOnly = false)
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
            this.CarrierPoolCeiling = poolCeiling;
            this.Supervised = supervised;
            this.SubmitOnly = submitOnly;
            this.hasQueuedCarrierStarts = !submitOnly && (poolCeiling > 0 || supervised);
            if (this.hasQueuedCarrierStarts)
            {
                this.observedQueuedCarrierWakeEpoch = PostgresWakeNotifier.SharedFor(dataSource).ReadEpoch(QueuedCarrierWakeKey(pool));
            }
        }

        internal string PoolName => this.pool;

        /// <summary>Gets a value indicating whether this pool kernel only submits runs without claiming or executing steps locally.</summary>
        internal bool SubmitOnly { get; }

        /// <summary>
        /// Gets a value indicating whether the pool needs a carrier (DR-8): a FIFO, fairness, virtual or share, quota,
        /// relaxed or admission-window pool. Such a kernel takes the intents of kernel runs from the allocator and never
        /// claims a queue row or a kernel lease. A graph whose dispatches run here is eligible when it has no wait, no
        /// composition and no compensation (task 4.1, step iv).
        /// </summary>
        internal bool NeedsCarrier => this.CarrierPoolCeiling > 0;

        /// <summary>Gets the admission ceiling of a pool that needs a carrier, or 0 for a plain kernel pool.</summary>
        internal int CarrierPoolCeiling { get; }

        /// <summary>
        /// Gets a value indicating whether the attempt supervisor grants the intents of this pool (task 4.1 step (v-d)): a
        /// supervised pool needs a carrier, and the pool kernel only writes its intents. It has no intake: the supervisor
        /// grants, claims and launches each step, and gives its outcome to <see cref="SettleSupervisedOutcomeAsync"/>.
        /// </summary>
        internal bool Supervised { get; }

        internal bool HasQueuedCarrierStarts => Volatile.Read(ref this.hasQueuedCarrierStarts);

        internal void MarkQueuedCarrierStarts() => Volatile.Write(ref this.hasQueuedCarrierStarts, true);

        internal void ClearQueuedCarrierStarts() => Volatile.Write(ref this.hasQueuedCarrierStarts, false);

        internal bool ConsumeQueuedCarrierWake()
        {
            if (!this.Supervised && !this.NeedsCarrier)
            {
                return false;
            }

            long current = PostgresWakeNotifier.SharedFor(this.dataSource).ReadEpoch(QueuedCarrierWakeKey(this.pool));
            long previous = Interlocked.Exchange(ref this.observedQueuedCarrierWakeEpoch, current);
            if (current == previous)
            {
                return false;
            }

            this.MarkQueuedCarrierStarts();
            return true;
        }

        /// <summary>
        /// Gets a value indicating whether an intake hint has been marked since the last intake that saw no remaining carried work.
        /// A sweep that is not a wake probes the pool only while it is set. It starts set.
        /// </summary>
        internal bool CarrierHint => Volatile.Read(ref this.observedCarrierHintSequence) < Volatile.Read(ref this.carrierHintSequence);

        internal long ReadCarrierHintSequence() => Volatile.Read(ref this.carrierHintSequence);

        internal void MarkCarrierHint() => Interlocked.Increment(ref this.carrierHintSequence);

        internal void CompleteCarrierHintObservation(long before, bool moreWork)
        {
            if (moreWork)
            {
                this.MarkCarrierHint();
                return;
            }

            while (true)
            {
                long observed = Volatile.Read(ref this.observedCarrierHintSequence);
                if (observed >= before ||
                    Interlocked.CompareExchange(ref this.observedCarrierHintSequence, before, observed) == observed)
                {
                    return;
                }
            }
        }

        /// <summary>Gets the number of intakes that this pool kernel finished, so a test can wait for an observed sweep.</summary>
        internal long CarrierIntakes => Interlocked.Read(ref this.carrierIntakes);

        /// <summary>Counts one finished intake.</summary>
        internal void RecordCarrierIntake() => Interlocked.Increment(ref this.carrierIntakes);

        /// <summary>
        /// Wakes the intake of this pool after a commit wrote an intent of a kernel run here: a carried start or a
        /// successor that needs a carrier. It sets the hint, arms the pool timer for now and wakes the peers of the pool,
        /// so the intake that takes the intent runs on a host that has a free place (DR-8, DR-15: no new poll). A
        /// supervised pool has no intake: the poll of the attempt supervisor grants its intents, so nothing is woken.
        /// </summary>
        internal void WakeCarrierIntake()
        {
            if (this.Supervised)
            {
                if (this.HasQueuedCarrierStarts)
                {
                    this.ArmLocalWakeTimer(this.host.Clock.GetUtcNow(), notifyPeers: true);
                }

                return;
            }

            this.MarkCarrierHint();
            this.ArmLocalWakeTimer(this.host.Clock.GetUtcNow(), notifyPeers: true);
        }

        /// <summary>Gets the generation of the host that made this kernel. Its callbacks act only while it runs.</summary>
        internal KernelGeneration Generation => this.generation;

        /// <summary>Gets the kernel service that made this kernel. It decides the carrier of a successor (DR-8).</summary>
        internal EmbeddedWorkflowKernelService Host => this.host;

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

        protected override void ObserveDatabaseTime(DateTimeOffset at) => this.host.ObserveDatabaseTime(at);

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
        internal bool ReclaimAtWake => this.reclaimAtWakeSignal.HasPendingWork;

        internal Bifrost.Conventions.Shared.MonotonicWakeSignal.WakeObservation ObserveReclaimAtWake() =>
            this.reclaimAtWakeSignal.Observe();

        internal void MarkReclaimAtWake() => this.reclaimAtWakeSignal.Publish();

        internal void TryClearReclaimAtWake(Bifrost.Conventions.Shared.MonotonicWakeSignal.WakeObservation observed) =>
            this.reclaimAtWakeSignal.TryCompleteDrain(observed);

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

        public int AvailableDirectSlots => kernel.SubmitOnly ? 0 : slotTracker.AvailableSlots;

        public bool HasOverflowPendingWork => false;

        public long CompletedCount => Interlocked.Read(ref this.completedCount);

        public Task WaitForDirectSlotReleaseAsync(TimeSpan timeout, CancellationToken cancellationToken) =>
            slotTracker.WaitForReleaseAsync(timeout, cancellationToken);

        public int TryReserveDirectSlots(int requestedCount, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken)
        {
            if (kernel.SubmitOnly)
            {
                runToken = null;
                return 0;
            }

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
            if (kernel.SubmitOnly)
            {
                runToken = null;
                return false;
            }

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
            if (kernel.SubmitOnly)
            {
                return false;
            }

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

/// <summary>
/// Makes the embedded host plan on its own clock instead of the database clock. The product never registers it: a test
/// registers it to run the broken control of the clock-skew case of U-16, which must fail.
/// </summary>
internal sealed class HostClockPlanInstant;
