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
using Bifrost.Buffers;
using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Dispatch;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Registry;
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
[Bifrost.Conventions.WorkflowVerb(
    "recover-in-flight",
    RequiredMember = nameof(SweepPoolAsync),
    TestBinding = "Bifrost.Durable.Tests.WorkflowCoordinatorTests")]
internal sealed partial class EmbeddedWorkflowKernelService(
    IServiceProvider rootServices,
    IEnumerable<HostActivationCheck> registrations,
    TimeProvider clock,
    ILogger<EmbeddedWorkflowKernelService> logger) : BackgroundService, IHostedLifecycleService
{
    private readonly Hosting.DurableWorkerDrain? drain = rootServices.GetService<Hosting.DurableWorkerDrain>();
    private readonly PoolGrantRegistry grantRegistry = rootServices.GetService<PoolGrantRegistry>() ?? new PoolGrantRegistry();
    private readonly HostActivationCheck[] dispatcherRoles = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly HostActivationCheck[] coordinatorRoles = registrations.Where(role => role.Role == ServiceRole.Coordinator).ToArray();
    private readonly ConcurrentDictionary<string, EmbeddedPoolKernel> poolKernels = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> exclusiveKernelPools = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string ActivationId, VersionedKey Workflow), KernelGraphEligibility> eligibilityCache = new();
    private readonly ConcurrentDictionary<VersionedKey, ScopeModeTracker> scopeModeTrackers = new();

    private sealed record CarriedGrantAddress(DispatchAddress Address, AllocatedWorkGrant OwnerGrant);

    private readonly ConcurrentDictionary<Guid, ActiveKernelLease> activeLeases = new();
    private readonly ConcurrentDictionary<Guid, CarriedGrantAddress> carriedAddresses = new();
    private readonly KeyedAsyncMutex<VersionedKey> scopeInitializers = new();
    private readonly ConcurrentDictionary<string, (bool Timed, bool Reclaim)> pendingResweepPools = new(StringComparer.Ordinal);
    private readonly KeyedAsyncMutex<string> sweepGates = new(StringComparer.Ordinal);
    private readonly AsyncMutex initGate = new();
    private DatabaseClockSample? databaseClock;
    private bool planOnHostClock;
    private long carriedOutcomesSettled;
    private long carriedOutcomesNotApplied;
    private string? controlPoolName;

    private NpgsqlDataSource? dataSource;
    private VisitAndResultStore? documentStore;
    private WorkflowActivationCatalog? activations;
    private DurableDispatchRoutes? routes;
    private IStepExecutor? stepExecutor;
    private IDurableResultReader? resultReader;
    private IWorkerEffectPlan? effectPlan;
    private bool customEffectReconciler;
    private KernelGeneration? generation;
    private TimeSpan leaseDuration = TimeSpan.FromSeconds(30);
    private TimeSpan executionTimeout = TimeSpan.FromMinutes(5);
    private volatile bool isReady;
    private volatile bool deferredStartup;

    internal bool IsReady => this.isReady && this.drain is not { IsAccepting: false };

    internal PoolGrantRegistry GrantRegistry => this.grantRegistry;

    internal NpgsqlDataSource? WorkloadDataSource => this.dataSource;

    internal Hosting.WorkflowWakePool[] WakePools() =>
        [.. this.poolKernels.Values.OrderBy(static pool => pool.PoolName, StringComparer.Ordinal)
            .Select(static pool => Hosting.WorkflowWakePool.From(pool.PoolName, pool.ConfiguredAllocationLimits))];

    internal bool Quiescent() =>
        this.isReady && this.startupSweepDone.Task.IsCompletedSuccessfully &&
        this.sweepGates.ActiveKeyCount == 0 && this.pendingResweepPools.IsEmpty &&
        this.CurrentGeneration is not { HasGrants: true } && this.activeLeases.IsEmpty;

    internal TimeProvider Clock => clock;

    internal string? FallbackPoolName => this.controlPoolName ??
        (this.TryGetFirstPlainPool(out var pool) ? pool.PoolName : null);

    internal static string QueuedCarrierWakeKey(string pool) => "__queued_carrier:" + pool;

    internal static void NotifyRemoteQueuedCarrierStart(NpgsqlDataSource dataSource, string pool)
    {
        if (string.IsNullOrEmpty(pool))
        {
            return;
        }

        var notifier = PostgresWakeNotifier.Shared(dataSource).Notifier;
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
            ReportWakeFailure = this.ReportOutboxFlushFailure,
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

        _ = this.CreateWaitHost(poolKernel);
        _ = checked(transition.ExpectedRunRevision + 1);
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
    internal DateTimeOffset DatabaseNow
    {
        get
        {
            if (this.planOnHostClock)
            {
                return clock.GetUtcNow();
            }

            if (Volatile.Read(ref this.databaseClock) is { } sample)
            {
                return sample.At + clock.GetElapsedTime(sample.Timestamp);
            }

            throw new InvalidOperationException("The embedded workflow host has no database clock sample before it starts.");
        }
    }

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

        bool reclaim = this.poolKernels.TryGetValue(pool, out var poolKernel) && poolKernel.ReclaimAtWake;
        return owner.Run((host: this, pool, reclaim), static (state, token) =>
            state.host.SweepPoolAsync(state.pool, state.reclaim, token, checkTimedHorizon: true));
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

        using var lease = await this.initGate.AcquireAsync(cancellationToken);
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
        var (directPools, supervisedPools) = this.ResolveDispatcherPoolSets(
            resolvedRoutes,
            resolvedActivations,
            resolvedExecutor,
            resolvedReader,
            directHub,
            pollingPolicy,
            session,
            customLaunchers,
            manualSupervision,
            supervisorOnly,
            hasCustomReconciler,
            onDemand);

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
        await using var startup = ResourceAcquisition.OwnAsync(new KernelGeneration(this.poolKernels));
        var started = startup.Value;
        if (session is not null)
        {
            started.Enroll(resolvedDataSource, KernelRecoveryFence.Create(session));
        }

        this.documentStore = resolvedDocuments;
        this.activations = resolvedActivations;
        this.routes = resolvedRoutes;
        this.stepExecutor = resolvedExecutor;
        this.resultReader = resolvedReader;
        this.effectPlan = rootServices.GetService<IWorkerEffectPlan>();
        this.customEffectReconciler = hasCustomReconciler;

        string serviceSchema = resolvedDocuments.Options.DatabaseSchemaName;
        await using var connScope = await WorkflowConnectionScope.OpenAsync(resolvedDataSource, cancellationToken);
        var conn = connScope.Connection;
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

        if (resolvedRoutes is not null)
        {
            await this.InitializeDirectPoolsAsync(
                directPools,
                resolvedRoutes,
                directHub,
                started,
                resolvedDataSource,
                conn,
                serviceSchema,
                configuredMaxInFlight,
                cancellationToken);
            await this.InitializeSupervisedPoolsAsync(
                supervisedPools,
                resolvedRoutes,
                started,
                resolvedDataSource,
                conn,
                serviceSchema,
                manualSupervision,
                cancellationToken);
            await this.InitializeCoordinatorSubmitPoolsAsync(
                resolvedRoutes,
                resolvedActivations,
                customLaunchers,
                started,
                resolvedDataSource,
                conn,
                serviceSchema,
                supervisorOnly,
                hasCustomReconciler,
                cancellationToken);
        }

        if (this.coordinatorRoles.Length > 0 || !this.poolKernels.IsEmpty)
        {
            await this.InitializeControlPoolAsync(
                directHub,
                started,
                resolvedDataSource,
                conn,
                serviceSchema,
                configuredMaxInFlight,
                cancellationToken);
        }

        if (onDemand)
        {
            this.RequireWakeOwners(resolvedActivations, resolvedRoutes, pollingPolicy);
        }

        await this.PrepareCarrierOwnershipAsync(conn, serviceSchema, cancellationToken);
        Volatile.Write(ref this.generation, startup.Transfer());
        this.isReady = !this.poolKernels.IsEmpty;
    }

    private (string[] DirectPools, string[] SupervisedPools) ResolveDispatcherPoolSets(
        DurableDispatchRoutes? resolvedRoutes,
        WorkflowActivationCatalog resolvedActivations,
        IStepExecutor? resolvedExecutor,
        IDurableResultReader? resolvedReader,
        DirectStepExecutionHub? directHub,
        SupervisorPollingPolicy? pollingPolicy,
        RecoveryRuntimeSession? session,
        IsolatedWorkerLaunchers? customLaunchers,
        bool manualSupervision,
        bool supervisorOnly,
        bool hasCustomReconciler,
        bool onDemand)
    {
        if (this.dispatcherRoles.Length == 0 || resolvedRoutes is null)
        {
            return ([], []);
        }

        var graphs = this.dispatcherRoles.Select(static role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        bool canRunDirect = !manualSupervision && resolvedExecutor is not null && resolvedReader is not null && directHub is not null;
        bool canSupervise = (pollingPolicy is not null || manualSupervision) &&
            (session is null || (onDemand && pollingPolicy is not null && session.Gate is ManagedRecoveryRuntimeGate));
        bool hasStandaloneJobs = rootServices.GetService<DurableProducerCatalog>() is not null;
        var owners = resolvedRoutes.ResolvePoolOwners(
            graphs,
            customLaunchers,
            recoveryEnabled: false,
            resolvedActivations,
            hasCustomReconciler,
            kernelTimedRetries: true,
            kernelEnabled: canRunDirect,
            hasStandaloneJobs: hasStandaloneJobs,
            supervisorOnly: supervisorOnly);
        var direct = new List<string>(owners.Count);
        var supervised = new List<string>(owners.Count);
        foreach (var (pool, owner) in owners)
        {
            int bucket = owner.Match(
                static () => 1,
                static () => 2,
                static () => 3,
                static () => 4);
            if (bucket is 1 or 2)
            {
                direct.Add(pool);
                this.exclusiveKernelPools[pool] = 1;
            }
            else if (bucket == 4 && canRunDirect)
            {
                direct.Add(pool);
            }
            else if (bucket == 3 && canSupervise)
            {
                supervised.Add(pool);
            }
        }

        return (direct.ToArray(), supervised.ToArray());
    }

    private async Task InitializeDirectPoolsAsync(
        string[] directPools,
        DurableDispatchRoutes resolvedRoutes,
        DirectStepExecutionHub? directHub,
        KernelGeneration started,
        NpgsqlDataSource resolvedDataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        int configuredMaxInFlight,
        CancellationToken cancellationToken)
    {
        foreach (string pool in directPools)
        {
            if (resolvedRoutes.GetBatchLimits(pool) is not { } allocLimits ||
                resolvedRoutes.GetUniformPendingLimits(pool) is not { } pendingLimits ||
                directHub is null)
            {
                continue;
            }

            bool needsCarrier = NeedsCarrier(allocLimits, pendingLimits);
            bool configured = needsCarrier
                ? await EmbeddedWorkflowKernelStore.TryConfigureCarrierPoolAsync(resolvedDataSource, conn, pool, pendingLimits, allocLimits, cancellationToken)
                : await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(resolvedDataSource, conn, pool, pendingLimits, allocLimits, cancellationToken);
            if (!configured)
            {
                LogIncompatiblePoolConfig(logger, pool);
                if (this.exclusiveKernelPools.ContainsKey(pool))
                {
                    throw new InvalidOperationException(
                        $"Pool '{pool}' is owned exclusively by the embedded workflow kernel, but its persisted PostgreSQL pool configuration is incompatible.");
                }

                continue;
            }

            int poolCeiling = resolvedRoutes.GetPoolCeiling(pool) ?? configuredMaxInFlight;
            int maxPoolInFlight = Math.Max(1, Math.Min(configuredMaxInFlight, poolCeiling));
            _ = directHub.RegisterPool(pool, this.leaseDuration);
            var slotTracker = directHub.GetOrCreateSlotTracker(pool, maxPoolInFlight);
            int carrierCeiling = needsCarrier ? Math.Max(1, Math.Max(allocLimits.Pool, poolCeiling)) : 0;
            await using var acquisition = ResourceAcquisition.OwnAsync(new EmbeddedPoolKernel(
                this,
                started,
                resolvedDataSource,
                pool,
                serviceSchema,
                this.leaseDuration,
                pendingLimits,
                allocLimits,
                slotTracker,
                carrierCeiling));
            var poolKernel = acquisition.Value;
            poolKernel.RegisterPool(pool, pendingLimits, allocLimits);
            started.Register(poolKernel);
            acquisition.CommitTo(started);
        }
    }

    private async Task InitializeSupervisedPoolsAsync(
        string[] supervisedPools,
        DurableDispatchRoutes resolvedRoutes,
        KernelGeneration started,
        NpgsqlDataSource resolvedDataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        bool manualSupervision,
        CancellationToken cancellationToken)
    {
        foreach (string pool in supervisedPools)
        {
            var supervisedLimits = ResolveSupervisedPoolLimits(resolvedRoutes, pool, manualSupervision);
            if (supervisedLimits is not { } resolvedSupervised ||
                !await EmbeddedWorkflowKernelStore.TryConfigureCarrierPoolAsync(resolvedDataSource, conn, pool, resolvedSupervised.Pending, resolvedSupervised.Limits, cancellationToken))
            {
                continue;
            }

            int ceiling = Math.Max(1, Math.Max(resolvedSupervised.Limits.Pool, resolvedRoutes.GetPoolCeiling(pool) ?? resolvedSupervised.Limits.Pool));
            await using var acquisition = ResourceAcquisition.OwnAsync(new EmbeddedPoolKernel(
                this,
                started,
                resolvedDataSource,
                pool,
                serviceSchema,
                this.leaseDuration,
                resolvedSupervised.Pending,
                resolvedSupervised.Limits,
                new DirectPoolSlotTracker(1),
                ceiling,
                supervised: true));
            var supervisedKernel = acquisition.Value;
            supervisedKernel.RegisterPool(pool, resolvedSupervised.Pending, resolvedSupervised.Limits);
            started.Register(supervisedKernel);
            acquisition.CommitTo(started);
        }
    }

    private static (WorkflowPendingLimits Pending, AllocationLimits Limits)? ResolveSupervisedPoolLimits(
        DurableDispatchRoutes resolvedRoutes,
        string pool,
        bool manualSupervision)
    {
        if (resolvedRoutes.SupervisedKernelPoolLimits(pool) is { } limits)
        {
            return limits;
        }

        if (manualSupervision &&
            resolvedRoutes.GetUniformPendingLimits(pool) is { } manualPending &&
            resolvedRoutes.GetBatchLimits(pool) is { } manualAlloc)
        {
            return (manualPending, manualAlloc);
        }

        return null;
    }

    private async Task InitializeCoordinatorSubmitPoolsAsync(
        DurableDispatchRoutes resolvedRoutes,
        WorkflowActivationCatalog resolvedActivations,
        IsolatedWorkerLaunchers? customLaunchers,
        KernelGeneration started,
        NpgsqlDataSource resolvedDataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        bool supervisorOnly,
        bool hasCustomReconciler,
        CancellationToken cancellationToken)
    {
        if (this.coordinatorRoles.Length == 0)
        {
            return;
        }

        var coordGraphs = this.coordinatorRoles.Select(static role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        foreach (string pool in resolvedRoutes.PoolsFor(coordGraphs))
        {
            if (this.poolKernels.ContainsKey(pool))
            {
                continue;
            }

            await this.TryInitializeSingleCoordinatorPoolAsync(
                pool,
                resolvedRoutes,
                resolvedActivations,
                customLaunchers,
                started,
                resolvedDataSource,
                conn,
                serviceSchema,
                supervisorOnly,
                hasCustomReconciler,
                cancellationToken);
        }
    }

    private async Task TryInitializeSingleCoordinatorPoolAsync(
        string pool,
        DurableDispatchRoutes resolvedRoutes,
        WorkflowActivationCatalog resolvedActivations,
        IsolatedWorkerLaunchers? customLaunchers,
        KernelGeneration started,
        NpgsqlDataSource resolvedDataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        bool supervisorOnly,
        bool hasCustomReconciler,
        CancellationToken cancellationToken)
    {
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
            return;
        }

        bool needsCarrier = supervised || NeedsCarrier(allocLimits, pendingLimits);
        bool configured = needsCarrier
            ? await EmbeddedWorkflowKernelStore.TryConfigureCarrierPoolAsync(resolvedDataSource, conn, pool, pendingLimits, allocLimits, cancellationToken)
            : await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(resolvedDataSource, conn, pool, pendingLimits, allocLimits, cancellationToken);
        if (!configured)
        {
            LogIncompatiblePoolConfig(logger, pool);
            return;
        }

        int poolCeiling = needsCarrier
            ? Math.Max(1, Math.Max(allocLimits.Pool, resolvedRoutes.GetPoolCeiling(pool) ?? allocLimits.Pool))
            : 0;
        await using var acquisition = ResourceAcquisition.OwnAsync(new EmbeddedPoolKernel(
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
            submitOnly: true));
        var submitKernel = acquisition.Value;
        submitKernel.RegisterPool(pool, pendingLimits, allocLimits);
        started.Register(submitKernel);
        acquisition.CommitTo(started);
    }

    private async Task InitializeControlPoolAsync(
        DirectStepExecutionHub? directHub,
        KernelGeneration started,
        NpgsqlDataSource resolvedDataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        int configuredMaxInFlight,
        CancellationToken cancellationToken)
    {
        string ctrlPool = $"__kernel_ctrl:{serviceSchema}";
        int ctrlCap = Math.Max(128, configuredMaxInFlight);
        var ctrlPending = new WorkflowPendingLimits { Pool = 65_536, PerTenant = 65_536 };
        var ctrlLimits = new AllocationLimits { Pool = ctrlCap, PerTenant = ctrlCap };
        if (!await EmbeddedWorkflowKernelStore.TrySeedKernelPoolAsync(resolvedDataSource, conn, ctrlPool, ctrlPending, ctrlLimits, cancellationToken))
        {
            return;
        }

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

        await using var acquisition = ResourceAcquisition.OwnAsync(new EmbeddedPoolKernel(
            this,
            started,
            resolvedDataSource,
            ctrlPool,
            serviceSchema,
            this.leaseDuration,
            ctrlPending,
            ctrlLimits,
            ctrlTracker));
        var ctrlKernel = acquisition.Value;
        ctrlKernel.RegisterPool(ctrlPool, ctrlPending, ctrlLimits);
        started.Register(ctrlKernel);
        acquisition.CommitTo(started);
        this.controlPoolName = ctrlPool;
    }

    /// <remarks>
    /// A shared pool can have an owner that cannot serve the activation of a parked run. Include every retained
    /// executable and apply the same dispatch predicate as <see cref="GrantSupervisedStepAsync"/> before accepting work.
    /// </remarks>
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
            _ = this.RequireWakeDispatcher(pool, polling);
        }

        foreach (var activation in catalog.Activations)
        {
            this.RequireActivationWakeOwners(activation.Manifest, routes, polling);
        }
    }

    private void RequireActivationWakeOwners(
        ActivationManifest pin,
        DurableDispatchRoutes? routes,
        SupervisorPollingPolicy? polling)
    {
        foreach (var worker in pin.Workers)
        {
            if (routes?.Find(pin.GraphDigest, worker.Job) is not { } route)
            {
                throw new InvalidOperationException(
                    $"On-demand hosting requires a route for job '{worker.Job}' in activation '{pin.Identity}'.");
            }

            if (this.RequireWakeDispatcher(route.Pool, polling) &&
                !ServesRun(this.dispatcherRoles, pin.Identity, pin.GraphDigest))
            {
                throw new InvalidOperationException(
                    $"No dispatcher serves activation '{pin.Identity}' of graph '{pin.GraphDigest}' on supervised pool '{route.Pool}'.");
            }
        }
    }

    /// <returns>True if the local dispatcher requires supervision.</returns>
    private bool RequireWakeDispatcher(string pool, SupervisorPollingPolicy? polling)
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

        return kernel.Supervised;
    }

    /// <remarks>
    /// Check once on cold start, before any carrier can compete for a previous owner's slot. A reconfigured pool can
    /// keep the same pending policy while its execution mode changes.
    /// </remarks>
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

    /// <summary>Cancels the active generation token source when exiting the shutdown sweep-drain barrier.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ExecutionCancelOnExitScope(CancellationTokenSource? cts) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            if (cts is not null)
            {
                await cts.CancelAsync();
            }
        }
    }

    /// <summary>Signals completion of the initial pool sweep when leaving the startup sweep scope.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct StartupSweepCompletionScope(TaskCompletionSource completion) : IDisposable
    {
        public void Dispose() => completion.TrySetResult();
    }

    private async ValueTask WaitForSweepGateAsync(CancellationToken cancellationToken)
    {
        foreach (string poolName in this.poolKernels.Keys)
        {
            using var lease = await this.sweepGates.AcquireAsync(poolName, cancellationToken);
        }
    }

    private async Task WaitForSweepDrainThenCancelExecutionAsync(CancellationToken cancellationToken)
    {
        await using var cancelScope = new ExecutionCancelOnExitScope(this.CurrentGeneration?.Cancellation);
        await this.WaitForSweepGateAsync(cancellationToken);
    }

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
            while (this.CurrentGeneration is { HasGrants: true } && !retiring.Cutoff.IsCancellationRequested)
            {
                await Task.Delay(10, cancellationToken);
            }
        }

        await this.WaitForSweepDrainThenCancelExecutionAsync(cancellationToken);

        if (this.CurrentGeneration is not { } stopping)
        {
            return;
        }

        await stopping.WaitForGrantsAsync();
        await stopping.DrainAsync();
    }

    public async Task StoppedAsync(CancellationToken cancellationToken)
    {
        if (this.CurrentGeneration is not { } run)
        {
            return;
        }

        await run.BeginStop();
        Interlocked.CompareExchange(ref this.generation, null, run);
    }

    public override void Dispose()
    {
        this.isReady = false;
        base.Dispose();
        var stopping = this.CurrentGeneration?.BeginStop() ?? Task.CompletedTask;
        var pending = this.ExecuteTask is { IsCompleted: false } executing ? Task.WhenAll(executing, stopping) : stopping;
        TrackedLoopOwner.DisposeAfter(pending, this.scopeInitializers);
        TrackedLoopOwner.DisposeAfter(pending, this.sweepGates);
        TrackedLoopOwner.DisposeAfter(pending, this.initGate);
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
            await this.WaitForSweepGateAsync(cancellationToken);

            if (this.CurrentGeneration is { HasGrants: true } active)
            {
                await active.WaitForGrantsAsync().WaitAsync(cancellationToken);
                continue;
            }

            if (this.CurrentGeneration is { DetachedCount: > 0 } current)
            {
                await current.DrainAsync().WaitAsync(cancellationToken);
                continue;
            }

            if (this.pendingResweepPools.IsEmpty && this.CurrentGeneration is not { HasGrants: true })
            {
                return;
            }
        }
    }

    private async Task RunStartupSweepAsync(CancellationToken stoppingToken)
    {
        using var completion = new StartupSweepCompletionScope(this.startupSweepDone);
        await this.SweepAllPoolsAsync(reclaimExpired: true, stoppingToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!this.isReady || this.dataSource is null)
        {
            this.startupSweepDone.TrySetResult();
            return;
        }

        await this.RunStartupSweepAsync(stoppingToken);

        var wakePools = this.CollectExclusiveWakePools();
        if (wakePools.Count == 0)
        {
            await this.RunLeaseRenewalLoopAsync(stoppingToken);
            return;
        }

        var wakeNotifier = rootServices.GetService<IPoolWakeNotifier>() ?? PostgresWakeNotifier.Shared(this.dataSource).Notifier;
        await using var listenerScope = wakeNotifier.AcquireScope();
        var tasks = new List<Task>(wakePools.Count + 1)
        {
            this.RunLeaseRenewalLoopAsync(stoppingToken),
        };
        for (int i = 0; i < wakePools.Count; i++)
        {
            tasks.Add(this.RunKernelPoolWakeLoopAsync(wakePools[i], wakeNotifier, stoppingToken));
        }

        await Task.WhenAll(tasks);
    }

    private List<string> CollectExclusiveWakePools()
    {
        var result = new List<string>(this.exclusiveKernelPools.Count + 1);
        foreach (string pool in this.exclusiveKernelPools.Keys)
        {
            if (this.poolKernels.TryGetValue(pool, out var kernel) && !kernel.SubmitOnly && !kernel.Supervised)
            {
                result.Add(pool);
            }
        }

        if (this.controlPoolName is { } ctrlPool &&
            this.poolKernels.TryGetValue(ctrlPool, out var ctrlKernel) &&
            !ctrlKernel.SubmitOnly &&
            !this.exclusiveKernelPools.ContainsKey(ctrlPool))
        {
            result.Add(ctrlPool);
        }

        return result;
    }

    private async Task RunLeaseRenewalLoopAsync(CancellationToken stoppingToken)
    {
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

    private async Task RunKernelPoolWakeLoopAsync(
        string pool,
        IPoolWakeNotifier wakeNotifier,
        CancellationToken stoppingToken)
    {
        TimeSpan reclaimInterval = TimeSpan.FromSeconds(Math.Clamp(this.leaseDuration.TotalSeconds * 0.25, 0.05, 2.0));
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                long epoch = wakeNotifier.ReadEpoch(pool);
                bool woken = await wakeNotifier.WaitForWakeAsync(pool, epoch, reclaimInterval, stoppingToken);
                await this.SweepPoolAsync(pool, reclaimExpired: !woken, stoppingToken, checkTimedHorizon: true);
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

    /// <summary>Borrow the first local pool in ordinal order. The generation retains its timers.</summary>
    private bool TryGetFirstPlainPool([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out EmbeddedPoolKernel? best)
    {
        best = null;
        foreach (var kernel in this.poolKernels.Values)
        {
            if (!kernel.NeedsCarrier &&
                (best is null || StringComparer.Ordinal.Compare(kernel.PoolName, best.PoolName) < 0))
            {
                best = kernel;
            }
        }

        return best is not null;
    }

    private struct GraphEligibilityAccumulator(string graphDigest, IsolatedWorkerLaunchers? customLaunchers)
    {
        public readonly string GraphDigest = graphDigest;
        public readonly IsolatedWorkerLaunchers? CustomLaunchers = customLaunchers;
        public string? PrimaryPool;
        public WorkflowPendingLimits PrimaryPending;
        public AllocationLimits? PrimaryLimits;
        public bool HasCompensations;
        public bool UsesCarrier;
        public bool HasEmittingTerminalEnd;
    }

    /// <summary>Pushes a workflow key onto the active recursion stack and removes it on scope exit.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ActiveWorkflowStackScope(HashSet<VersionedKey> stack, VersionedKey key) : IDisposable
    {
        public void Dispose() => stack.Remove(key);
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
            return this.TryGetFirstPlainPool(out var cyclePool)
                ? new KernelGraphEligibility(true, cyclePool.PoolName, cyclePool.ConfiguredPendingLimits, cyclePool.ConfiguredAllocationLimits)
                : ineligible;
        }

        using var stackScope = new ActiveWorkflowStackScope(activeWorkflowStack, workflowKey);
        if (table.Entry is null)
        {
            return ineligible;
        }

        var acc = new GraphEligibilityAccumulator(
            activation.Manifest.GraphDigest,
            rootServices.GetService<IsolatedWorkerLaunchers>());
        using var walk = BoundedGraphWalk<string>.Create(
            StringComparer.Ordinal,
            initialCapacity: Math.Max(8, table.Nodes.Count));
        walk.TryEnqueue(table.Entry);

        while (walk.TryDequeueBfs(out string? nodeKey))
        {
            if (!table.Nodes.TryGetValue(nodeKey, out var node))
            {
                return ineligible;
            }

            if (!this.TryInspectGraphNode(activation, node, walk, activeWorkflowStack, ref acc))
            {
                return ineligible;
            }
        }

        return this.ResolvePrimaryOrFallbackEligibility(in acc, ineligible);
    }

    private bool TryInspectGraphNode(
        WorkflowActivation activation,
        NodeDefinition node,
        BoundedGraphWalk<string> walk,
        HashSet<VersionedKey> activeWorkflowStack,
        ref GraphEligibilityAccumulator acc)
    {
        switch (node.Kind)
        {
            case NodeKind.End:
                if (node.Emit is not null)
                {
                    acc.HasEmittingTerminalEnd = true;
                }

                return true;

            case NodeKind.Step:
                if (node.Compensation is not null)
                {
                    acc.HasCompensations = true;
                }

                break;

            case NodeKind.Sleep:
            case NodeKind.Signal:
            case NodeKind.Approval:
            case NodeKind.Fork:
            case NodeKind.Join:
            case NodeKind.Branch:
            case NodeKind.Loop:
                break;

            case NodeKind.Subworkflow:
                if (!this.TryInspectSubworkflowNode(activation, node, activeWorkflowStack, ref acc))
                {
                    return false;
                }

                break;

            case NodeKind.Dispatch:
                if (!this.TryInspectDispatchNode(node, ref acc))
                {
                    return false;
                }

                break;

            default:
                return false;
        }

        walk.EnqueueTargets(node.Edges.AsSpan());
        return true;
    }

    private bool TryInspectSubworkflowNode(
        WorkflowActivation activation,
        NodeDefinition node,
        HashSet<VersionedKey> activeWorkflowStack,
        ref GraphEligibilityAccumulator acc)
    {
        if (node.Subworkflow is not { } subDef)
        {
            return false;
        }

        var childElig = this.ComputeGraphEligibility(activation, subDef.Workflow, activeWorkflowStack);
        if (!childElig.Eligible)
        {
            return false;
        }

        acc.UsesCarrier |= childElig.UsesCarrier;
        if (childElig.HasCompensations)
        {
            acc.HasCompensations = true;
        }

        return true;
    }

    private bool TryInspectDispatchNode(NodeDefinition node, ref GraphEligibilityAccumulator acc)
    {
        if (this.routes is null ||
            node.Dispatch is not { } dispatch ||
            this.routes.Find(acc.GraphDigest, dispatch.Job) is not { } route ||
            !this.poolKernels.TryGetValue(route.Pool, out var routePoolKernel) ||
            !this.CanRoutePoolCarryDispatch(acc.GraphDigest, dispatch.Job, route, routePoolKernel, acc.CustomLaunchers))
        {
            return false;
        }

        acc.UsesCarrier |= routePoolKernel.NeedsCarrier;
        if (node.Compensation is { } compDef)
        {
            acc.HasCompensations = true;
            if (!this.TryInspectDispatchCompensation(compDef, ref acc))
            {
                return false;
            }
        }

        if (acc.PrimaryPool is not null || routePoolKernel.NeedsCarrier)
        {
            return true;
        }

        acc.PrimaryPool = route.Pool;
        acc.PrimaryPending = routePoolKernel.ConfiguredPendingLimits;
        acc.PrimaryLimits = routePoolKernel.ConfiguredAllocationLimits;
        return true;
    }

    private bool CanRoutePoolCarryDispatch(
        string graphDigest,
        VersionedKey job,
        DurableJobRoute route,
        EmbeddedPoolKernel routePoolKernel,
        IsolatedWorkerLaunchers? customLaunchers)
    {
        if (routePoolKernel.SubmitOnly)
        {
            return true;
        }

        if (this.resultReader is null || this.routes is null || this.activations is null)
        {
            return false;
        }

        if (routePoolKernel.Supervised)
        {
            return this.CarriesSupervisedStep(graphDigest, job, route, routePoolKernel);
        }

        return this.stepExecutor is not null &&
            !this.routes.RequiresSupervision((graphDigest, job), route, customLaunchers, this.activations, this.customEffectReconciler, kernelTimedRetries: true) &&
            CarriesBindings(this.routes, graphDigest, job, routePoolKernel);
    }

    private bool TryInspectDispatchCompensation(CompensationDefinition compDef, ref GraphEligibilityAccumulator acc)
    {
        if (compDef.Dispatch is not { } compDisp)
        {
            return true;
        }

        if (this.routes is null || this.activations is null)
        {
            return false;
        }

        acc.UsesCarrier |= this.routes.Find(acc.GraphDigest, compDisp.Job) is { } carriedComp &&
            this.poolKernels.TryGetValue(carriedComp.Pool, out var carriedCompPool) &&
            carriedCompPool.NeedsCarrier;
        if (this.routes.HasSpecialBindings(acc.GraphDigest, compDisp.Job) ||
            this.routes.Find(acc.GraphDigest, compDisp.Job) is not { } compRoute ||
            !this.poolKernels.TryGetValue(compRoute.Pool, out var compPoolKernel))
        {
            return false;
        }

        return compPoolKernel.SubmitOnly ||
            !this.routes.RequiresSupervision((acc.GraphDigest, compDisp.Job), compRoute, acc.CustomLaunchers, this.activations, this.customEffectReconciler, kernelTimedRetries: true);
    }

    private KernelGraphEligibility ResolvePrimaryOrFallbackEligibility(
        in GraphEligibilityAccumulator acc,
        KernelGraphEligibility ineligible)
    {
        if (acc.PrimaryPool is { } primaryPool && acc.PrimaryLimits is { } primaryLimits)
        {
            return new KernelGraphEligibility(
                true,
                primaryPool,
                acc.PrimaryPending,
                primaryLimits,
                acc.HasCompensations,
                acc.UsesCarrier,
                acc.HasEmittingTerminalEnd);
        }

        if (this.controlPoolName is { } ctrlName && this.poolKernels.TryGetValue(ctrlName, out var ctrlKernel))
        {
            return new KernelGraphEligibility(
                true,
                ctrlKernel.PoolName,
                ctrlKernel.ConfiguredPendingLimits,
                ctrlKernel.ConfiguredAllocationLimits,
                acc.HasCompensations,
                acc.UsesCarrier,
                acc.HasEmittingTerminalEnd);
        }

        return this.TryGetFirstPlainPool(out var firstKernel)
            ? new KernelGraphEligibility(
                true,
                firstKernel.PoolName,
                firstKernel.ConfiguredPendingLimits,
                firstKernel.ConfiguredAllocationLimits,
                acc.HasCompensations,
                acc.UsesCarrier,
                acc.HasEmittingTerminalEnd)
            : ineligible;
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

        if (!this.isReady || this.CurrentGeneration is not { } owner)
        {
            return;
        }

        _ = owner.Run(this, static (host, token) => host.SweepAllPoolsAsync(reclaimExpired: false, token));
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

        using var lease = await this.scopeInitializers.AcquireAsync(workflow, cancellationToken);
        return await tracker.InitializeAndObserveAsync(
            source,
            store.Options.DatabaseSchemaName,
            workflow,
            currentMode,
            cancellationToken);
    }

    private sealed class ScopeModeTracker
    {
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
            static (_, request) => request,
            static (_, prior, request) => (prior.Timed || request.Timed, prior.Reclaim || request.Reclaim),
            (Timed: checkTimedHorizon, Reclaim: reclaimExpired));
        cancellationToken.ThrowIfCancellationRequested();
        if (!this.sweepGates.TryAcquire(pool, out var gateLease))
        {
            return;
        }

        while (true)
        {
            await this.RunPoolSweepPassAsync(pool, poolKernel, gateLease, cancellationToken);
            if (cancellationToken.IsCancellationRequested ||
                !this.pendingResweepPools.ContainsKey(pool) ||
                !this.sweepGates.TryAcquire(pool, out gateLease))
            {
                break;
            }
        }
    }

    private async Task RunPoolSweepPassAsync(
        string pool,
        EmbeddedPoolKernel poolKernel,
        KeyedAsyncMutex<string>.Lease gateLease,
        CancellationToken cancellationToken)
    {
        using var scope = gateLease;
        try
        {
            await this.DrainPendingSinglePoolResweepsAsync(pool, poolKernel, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            LogKernelSweepFailure(logger, pool, error);
            poolKernel.ArmLocalWakeTimer(WakeHorizonPolicy.RetryBackoffTarget(clock.GetUtcNow(), TimeSpan.FromSeconds(1)), notifyPeers: false);
        }
    }

    private async Task DrainPendingSinglePoolResweepsAsync(
        string pool,
        EmbeddedPoolKernel poolKernel,
        CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested &&
            this.pendingResweepPools.TryRemove(pool, out var pending))
        {
            if (!await this.SweepSinglePoolSafeAsync(poolKernel, pending.Reclaim, pending.Timed, cancellationToken))
            {
                return;
            }
        }
    }

    private async ValueTask<bool> SweepSinglePoolSafeAsync(
        EmbeddedPoolKernel poolKernel,
        bool reclaimExpired,
        bool refreshTimedHorizon,
        CancellationToken cancellationToken)
    {
        try
        {
            await this.SweepSinglePoolCoreAsync(poolKernel, reclaimExpired, cancellationToken, refreshTimedHorizon);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception error)
        {
            LogKernelSweepFailure(logger, poolKernel.PoolName, error);
            poolKernel.ArmLocalWakeTimer(WakeHorizonPolicy.RetryBackoffTarget(clock.GetUtcNow(), TimeSpan.FromSeconds(1)), notifyPeers: false);
            return true;
        }
    }

    private async Task SweepAllPoolsAsync(bool reclaimExpired, CancellationToken cancellationToken)
    {
        foreach (var poolKernel in this.poolKernels.Values)
        {
            if (poolKernel.SubmitOnly)
            {
                continue;
            }

            if (!await this.SweepPoolUnderGateAsync(poolKernel, reclaimExpired, cancellationToken))
            {
                return;
            }
        }
    }

    private async ValueTask<bool> SweepPoolUnderGateAsync(
        EmbeddedPoolKernel poolKernel,
        bool reclaimExpired,
        CancellationToken cancellationToken)
    {
        if (!await this.RunInitialPoolSweepPassAsync(poolKernel, reclaimExpired, cancellationToken))
        {
            return false;
        }

        string pool = poolKernel.PoolName;
        while (!cancellationToken.IsCancellationRequested &&
            this.pendingResweepPools.ContainsKey(pool) &&
            this.sweepGates.TryAcquire(pool, out var followupLease))
        {
            await this.RunPoolSweepPassAsync(pool, poolKernel, followupLease, cancellationToken);
        }

        return !cancellationToken.IsCancellationRequested;
    }

    private async ValueTask<bool> RunInitialPoolSweepPassAsync(
        EmbeddedPoolKernel poolKernel,
        bool reclaimExpired,
        CancellationToken cancellationToken)
    {
        try
        {
            using var gateLease = await this.sweepGates.AcquireAsync(poolKernel.PoolName, cancellationToken);
            this.pendingResweepPools.TryRemove(poolKernel.PoolName, out var pending);
            if (!await this.SweepSinglePoolSafeAsync(
                poolKernel,
                reclaimExpired || pending.Reclaim,
                refreshTimedHorizon: true,
                cancellationToken))
            {
                return false;
            }

            await this.DrainPendingSinglePoolResweepsAsync(poolKernel.PoolName, poolKernel, cancellationToken);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    private enum PayloadReconstructionStatus
    {
        Success,
        UnknownActivation,
        InvalidState,
        NoLocalSlot,
        RestingPosition,
        WorkflowCodeFailed,
    }

    /// <summary>
    /// The resident payload of a granted run that rests at a position that is not a dispatch: a child or a fork arm
    /// that was inserted at a wait, at a composition or before its entry, or a run whose host stopped before it left
    /// such a position. The host plans the position under the lease and commits it as the next transition of the run.
    /// </summary>
    /// <param name="Step">The claimed run with its state.</param>
    internal sealed record KernelRestingRun(WorkflowKernel.RecoveredStep Step);

    /// <summary>
    /// The resident payload of a granted run whose workflow code threw while reconstructing its dispatch payload.
    /// The lane immediately moves the run to <c>ReviewRequired</c> with evidence under its active step lease (U-12).
    /// </summary>
    /// <param name="Step">The claimed run.</param>
    /// <param name="Failure">The captured workflow-code failure.</param>
    internal sealed record KernelFailedReconstruction(WorkflowKernel.RecoveredStep Step, WorkflowCodeFailure Failure);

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

    /// <summary>Owns a batch of pre-reserved <see cref="DirectPoolSlotTracker"/> slots and releases any unconsumed slots on scope exit.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class ReservedPoolSlotsScope(DirectPoolSlotTracker tracker, int reserved) : IDisposable
    {
        private int remaining = reserved;

        public void ConsumeOne()
        {
            if (this.remaining > 0)
            {
                this.remaining--;
            }
        }

        public void Dispose()
        {
            int unused = this.remaining;
            this.remaining = 0;
            if (unused > 0)
            {
                tracker.Release(unused);
            }
        }
    }

    /// <summary>Collects undispatched expired-lease claims during a batch read and settles them on scope disposal.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class ExpiredClaimCleanupScope(
        EmbeddedWorkflowKernelService host,
        EmbeddedPoolKernel poolKernel,
        ReservedPoolSlotsScope slots) : IAsyncDisposable
    {
        private List<(WorkflowKernel.RecoveredStep Step, PayloadReconstructionStatus Status, WorkflowCodeFailure? Failure)>? deferred;

        public void HandleClaimedStep(WorkflowKernel.RecoveredStep step)
        {
            Guid newLeaseId = step.Grant.Lease?.LeaseId ?? Guid.Empty;
            if (host.activeLeases.TryGetValue(step.Grant.WorkId, out var staleLease) && staleLease.LeaseId != newLeaseId)
            {
                staleLease.Cancel();
            }

            var status = host.TryReconstructRecoveredStepPayload(step, out var hydrated, out var failure);
            if (status == PayloadReconstructionStatus.RestingPosition)
            {
                step.Grant.ResidentPayload = new KernelRestingRun(step);
                this.DispatchOrDefer(step);
                return;
            }

            if (status != PayloadReconstructionStatus.Success || hydrated is null)
            {
                this.Defer(step, status, failure);
                return;
            }

            step.Grant.ResidentPayload = hydrated;
            this.DispatchOrDefer(step);
        }

        private void DispatchOrDefer(WorkflowKernel.RecoveredStep step)
        {
            if (poolKernel.DispatchWithAlreadyReservedSlot(step.Grant))
            {
                slots.ConsumeOne();
                return;
            }

            this.Defer(step, PayloadReconstructionStatus.NoLocalSlot, null);
        }

        public async ValueTask DisposeAsync()
        {
            if (this.deferred is not { } items)
            {
                return;
            }

            for (int i = 0; i < items.Count; i++)
            {
                await host.SettleDeferredExpiredClaimAsync(poolKernel, items[i].Step, items[i].Status, items[i].Failure);
            }
        }

        private void Defer(WorkflowKernel.RecoveredStep step, PayloadReconstructionStatus status, WorkflowCodeFailure? failure) =>
            (this.deferred ??= []).Add((step, status, failure));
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
            await this.SweepCarrierOrSupervisedPoolAsync(poolKernel, reclaimExpired, refreshTimedHorizon, cancellationToken);
            return;
        }

        bool inspectTimed = reclaimExpired || refreshTimedHorizon || poolKernel.HasPotentialTimedWaits;
        WorkflowKernel.TimedHorizon? claimedHorizon = null;
        if (inspectTimed)
        {
            claimedHorizon = await this.DrainDueSleepsOnPoolAsync(poolKernel, includeOwnLeases: true, cancellationToken);
        }

        if (reclaimExpired)
        {
            await this.ReclaimExpiredPoolLeasesAsync(poolKernel, cancellationToken);
        }

        if (this.drain is not { IsAccepting: false })
        {
            await this.ClaimAndDispatchQueuedPoolLeasesAsync(poolKernel, cancellationToken);
        }

        if (inspectTimed)
        {
            await this.ApplyOrRefreshPoolTimedWakeHorizonAsync(poolKernel, claimedHorizon, cancellationToken);
        }
    }

    private async Task SweepCarrierOrSupervisedPoolAsync(
        EmbeddedPoolKernel poolKernel,
        bool reclaimExpired,
        bool refreshTimedHorizon,
        CancellationToken cancellationToken)
    {
        if (!this.CarrierPoolsDrainNoSleeps && (reclaimExpired || refreshTimedHorizon || poolKernel.HasPotentialTimedWaits))
        {
            var claimedHorizon = await this.DrainDueSleepsOnPoolAsync(poolKernel, includeOwnLeases: false, cancellationToken);
            await this.ApplyOrRefreshCarrierPoolTimedWakeAsync(poolKernel, claimedHorizon, cancellationToken);
        }

        _ = poolKernel.ConsumeQueuedCarrierWake();
        if (poolKernel.HasQueuedCarrierStarts)
        {
            _ = await this.DrainQueuedCarrierStartsOnPoolAsync(poolKernel, cancellationToken);
        }

        if (poolKernel.Supervised)
        {
            return;
        }

        await this.TakeCarriedStepsAsync(poolKernel, refreshTimedHorizon, cancellationToken);
        _ = poolKernel.ConsumeQueuedCarrierWake();
        if (poolKernel.HasQueuedCarrierStarts &&
            await this.DrainQueuedCarrierStartsOnPoolAsync(poolKernel, cancellationToken) > 0)
        {
            await this.TakeCarriedStepsAsync(poolKernel, refreshTimedHorizon, cancellationToken);
        }
    }

    private async Task ReclaimExpiredPoolLeasesAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        int available = poolKernel.SlotTracker.AvailableSlots;
        if (available <= 0)
        {
            return;
        }

        int reserved = poolKernel.SlotTracker.TryReserve(Math.Min(available, 64));
        if (reserved <= 0)
        {
            return;
        }

        using var slots = new ReservedPoolSlotsScope(poolKernel.SlotTracker, reserved);
        await using var cleanup = new ExpiredClaimCleanupScope(this, poolKernel, slots);
        _ = await poolKernel.ClaimExpiredLeasesAsync(
            cancellationToken,
            reserved,
            reserved,
            cleanup.HandleClaimedStep);
    }

    private async Task SettleDeferredExpiredClaimAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.RecoveredStep step,
        PayloadReconstructionStatus status,
        WorkflowCodeFailure? failure)
    {
        if (status == PayloadReconstructionStatus.WorkflowCodeFailed && failure is not null)
        {
            WorkflowKernel.StepLeaseClaim? claim = step.Grant.Lease is { } lease
                ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(step.Grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId))
                : null;
            if (await this.CommitFailedReconstructionToReviewAsync(poolKernel, step, failure, claim, carrierClaim: null, CancellationToken.None))
            {
                return;
            }
        }

        if (status is PayloadReconstructionStatus.UnknownActivation or PayloadReconstructionStatus.NoLocalSlot)
        {
            await this.ReexpireUndispatchedClaimAsync(step);
            return;
        }

        if (step.Grant.Lease is { } lostLease)
        {
            _ = await poolKernel.ReleaseKernelSlotAsync(step.Grant.Tenant, step.Grant.WorkId, lostLease.LeaseId);
        }
    }

    private async Task ClaimAndDispatchQueuedPoolLeasesAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        int available = poolKernel.SlotTracker.AvailableSlots;
        if (available <= 0)
        {
            return;
        }

        int reserved = poolKernel.SlotTracker.TryReserve(Math.Min(available, 128));
        if (reserved <= 0)
        {
            return;
        }

        using var slots = new ReservedPoolSlotsScope(poolKernel.SlotTracker, reserved);
        var queued = await poolKernel.ClaimQueuedLeasesAsync(
            poolKernel.ConfiguredPendingLimits,
            poolKernel.ConfiguredAllocationLimits,
            reserved,
            cancellationToken);
        poolKernel.RecordQueuedStartsClaimed(queued.Count);
        for (int i = 0; i < queued.Count; i++)
        {
            if (await this.DispatchOrSettleQueuedStepAsync(poolKernel, queued[i]))
            {
                slots.ConsumeOne();
            }
        }
    }

    private async ValueTask<bool> DispatchOrSettleQueuedStepAsync(EmbeddedPoolKernel poolKernel, WorkflowKernel.RecoveredStep qStep)
    {
        var status = this.TryReconstructRecoveredStepPayload(qStep, out var hydrated, out var failure);
        qStep.Grant.ResidentPayload = status == PayloadReconstructionStatus.RestingPosition ? new KernelRestingRun(qStep) : hydrated;
        if (status == PayloadReconstructionStatus.RestingPosition)
        {
            return poolKernel.DispatchWithAlreadyReservedSlot(qStep.Grant);
        }

        if (status == PayloadReconstructionStatus.Success && hydrated is not null)
        {
            return poolKernel.DispatchWithAlreadyReservedSlot(qStep.Grant);
        }

        if (status == PayloadReconstructionStatus.WorkflowCodeFailed && failure is not null)
        {
            WorkflowKernel.StepLeaseClaim? claim = qStep.Grant.Lease is { } lease
                ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(qStep.Grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId))
                : null;
            if (await this.CommitFailedReconstructionToReviewAsync(poolKernel, qStep, failure, claim, carrierClaim: null, CancellationToken.None))
            {
                return false;
            }
        }

        if (status == PayloadReconstructionStatus.UnknownActivation)
        {
            await this.ReexpireUndispatchedClaimAsync(qStep);
            return false;
        }

        if (qStep.Grant.Lease is { } badLease)
        {
            _ = await poolKernel.ReleaseKernelSlotAsync(qStep.Grant.Tenant, qStep.Grant.WorkId, badLease.LeaseId);
        }

        return false;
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

        using var slots = new ReservedPoolSlotsScope(poolKernel.SlotTracker, reserved);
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
            if (await this.TryDispatchCarriedStepAsync(poolKernel, intake.Steps[i], cancellationToken))
            {
                slots.ConsumeOne();
            }
        }
    }

    private async ValueTask<bool> TryDispatchCarriedStepAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.CarriedStep carried,
        CancellationToken cancellationToken)
    {
        var step = carried.Step;
        var status = this.TryReconstructRecoveredStepPayload(step, out var hydrated, out var failure);
        if (status == PayloadReconstructionStatus.WorkflowCodeFailed && failure is not null)
        {
            _ = await this.CommitFailedReconstructionToReviewAsync(
                poolKernel, step, failure, leaseClaim: null, carrierClaim: carried.Claim, cancellationToken);
            return false;
        }

        if (status != PayloadReconstructionStatus.Success || hydrated is null)
        {
            return false;
        }

        step.Grant.ResidentPayload = hydrated;
        var addressEntry = new CarriedGrantAddress(carried.Address, step.Grant);
        this.carriedAddresses[step.Grant.WorkId] = addressEntry;
        if (poolKernel.DispatchWithAlreadyReservedSlot(step.Grant))
        {
            return true;
        }

        this.carriedAddresses.TryRemove(new KeyValuePair<Guid, CarriedGrantAddress>(step.Grant.WorkId, addressEntry));
        return false;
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

        var (admitted, stillBlocked, anyRemaining) = await this.AdmitQueuedCarrierCandidatesAsync(poolKernel, candidates, cancellationToken);
        if (stillBlocked || anyRemaining)
        {
            poolKernel.MarkQueuedCarrierStarts();
        }

        if (stillBlocked)
        {
            poolKernel.ArmLocalWakeTimer(WakeHorizonPolicy.RetryBackoffTarget(clock.GetUtcNow(), TimeSpan.FromMilliseconds(25)), notifyPeers: false);
        }

        if (admitted > 0)
        {
            this.NotifyAdmittedQueuedCarrierStarts(poolKernel);
        }

        return admitted;
    }

    private async Task<(int Admitted, bool StillBlocked, bool AnyRemaining)> AdmitQueuedCarrierCandidatesAsync(
        EmbeddedPoolKernel poolKernel,
        List<WorkflowKernel.RecoveredStep> candidates,
        CancellationToken cancellationToken)
    {
        int admitted = 0;
        bool stillBlocked = false;
        bool anyRemaining = candidates.Count >= 32;
        try
        {
            for (int i = 0; i < candidates.Count; i++)
            {
                short code = await this.TryAdmitSingleQueuedCarrierCandidateAsync(poolKernel, candidates[i], cancellationToken);
                admitted += code == 1 ? 1 : 0;
                stillBlocked |= code == 17;
                anyRemaining |= code is 0 or 16;
            }
        }
        catch
        {
            poolKernel.MarkQueuedCarrierStarts();
            throw;
        }

        return (admitted, stillBlocked, anyRemaining);
    }

    private async ValueTask<short> TryAdmitSingleQueuedCarrierCandidateAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.RecoveredStep candidate,
        CancellationToken cancellationToken)
    {
        var status = this.TryReconstructRecoveredStepPayload(candidate, out var payload, out var failure);
        if (status == PayloadReconstructionStatus.WorkflowCodeFailed && failure is not null)
        {
            _ = await this.CommitFailedReconstructionToReviewAsync(poolKernel, candidate, failure, leaseClaim: null, carrierClaim: null, cancellationToken);
            return 0;
        }

        if (status != PayloadReconstructionStatus.Success || payload is null)
        {
            return 0;
        }

        EmbeddedKernelStagedDispatch? staged = string.IsNullOrWhiteSpace(candidate.StagedJson)
            ? null
            : JsonSerializer.Deserialize(candidate.StagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        var (carrier, carrierFailure) = this.TryCarrierFor(
            poolKernel,
            candidate.Grant.Tenant,
            candidate.Run,
            payload.Intent,
            staged?.InheritedEffectId,
            continuation: candidate.QueueKind == 3,
            workClass: payload.WorkClass).Match(
            static intent => (intent, (WorkflowCodeFailure?)null),
            static err => ((CarrierIntent?)null, (WorkflowCodeFailure?)err));
        if (carrierFailure is not null)
        {
            _ = await this.CommitFailedReconstructionToReviewAsync(poolKernel, candidate, carrierFailure, leaseClaim: null, carrierClaim: null, cancellationToken);
            return 0;
        }

        if (carrier is null)
        {
            return 0;
        }

        return await poolKernel.TryAdmitQueuedCarrierStartAsync(
            poolKernel.PoolName,
            candidate.Grant.Tenant,
            candidate.Run,
            candidate.Revision,
            candidate.Grant.InvocationId,
            carrier,
            cancellationToken);
    }

    private void NotifyAdmittedQueuedCarrierStarts(EmbeddedPoolKernel poolKernel)
    {
        if (!poolKernel.Supervised)
        {
            poolKernel.MarkCarrierHint();
            return;
        }

        if (this.dataSource is { } ds)
        {
            PostgresWakeNotifier.Shared(ds).Notifier.PulseLocal(poolKernel.PoolName);
        }
    }

    private async Task<WorkflowKernel.TimedHorizon?> DrainDueSleepsOnPoolAsync(
        EmbeddedPoolKernel poolKernel,
        bool includeOwnLeases,
        CancellationToken cancellationToken)
    {
        if (this.activations is null)
        {
            return null;
        }

        const int PageSize = 256;
        WorkflowKernel.TimedHorizon? lastHorizon = null;
        while (!cancellationToken.IsCancellationRequested)
        {
            var (ownWork, ownLeases) = includeOwnLeases ? this.SnapshotActiveLeases() : (Array.Empty<Guid>(), Array.Empty<Guid>());
            var page = await poolKernel.ClaimDueWaitsWithHorizonAsync(poolKernel.PoolName, PageSize, ownWork, ownLeases, cancellationToken);
            lastHorizon = page.Horizon;
            if (page.Items.Count == 0)
            {
                break;
            }

            await EmbeddedWorkflowKernelStore.ApplyDueKernelWaitsAsync(
                this.CreateWaitHost(poolKernel),
                page.Items,
                clock,
                poolKernel.ReportSweepFailure,
                cancellationToken);

            if (page.Items.Count < PageSize)
            {
                break;
            }
        }

        return lastHorizon;
    }

    private (Guid[] WorkIds, Guid[] LeaseIds) SnapshotActiveLeases()
    {
        if (this.activeLeases.IsEmpty)
        {
            return (Array.Empty<Guid>(), Array.Empty<Guid>());
        }

        var activeSnapshot = this.activeLeases.Values.Where(static entry => !entry.IsCanceled).ToArray();
        var workIds = new Guid[activeSnapshot.Length];
        var leaseIds = new Guid[activeSnapshot.Length];
        for (int i = 0; i < activeSnapshot.Length; i++)
        {
            workIds[i] = activeSnapshot[i].WorkId;
            leaseIds[i] = activeSnapshot[i].LeaseId;
        }

        return (workIds, leaseIds);
    }

    /// <summary>
    /// Arms the pool timer of a pool that needs a carrier for the earliest due wait of the pool (task 4.1). Such a pool has
    /// no kernel lease of its own, so the timed read sets no reclaim mark: the intake keeps its own mark for the carriers.
    /// </summary>
    private async Task ApplyOrRefreshCarrierPoolTimedWakeAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.TimedHorizon? claimedHorizon,
        CancellationToken cancellationToken)
    {
        var horizon = claimedHorizon ?? await poolKernel.ReadTimedHorizonAsync(poolKernel.PoolName, [], [], cancellationToken);
        if (horizon.DueAt is not { } dueAt)
        {
            poolKernel.ClearPotentialTimedWaits();
            return;
        }

        poolKernel.RecordTimedWaitParked();
        poolKernel.ArmLocalWakeTimer(WakeHorizonPolicy.ExactTarget(dueAt, clock.GetUtcNow()), notifyPeers: false);
    }

    private async Task ApplyOrRefreshPoolTimedWakeHorizonAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.TimedHorizon? claimedHorizon,
        CancellationToken cancellationToken)
    {
        var reclaimToken = poolKernel.ObserveReclaimAtWake();
        WorkflowKernel.TimedHorizon horizon;
        if (claimedHorizon is { } known)
        {
            horizon = known;
        }
        else
        {
            var (ownWork, ownLeases) = this.SnapshotActiveLeases();
            horizon = await poolKernel.ReadTimedHorizonAsync(poolKernel.PoolName, ownWork, ownLeases, cancellationToken);
        }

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
        poolKernel.ArmLocalWakeTimer(WakeHorizonPolicy.ExactTarget(dueAt, clock.GetUtcNow()), notifyPeers: false);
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
        this.TryReconstructRecoveredStepPayload(step, out var payload, out var failure) switch
        {
            PayloadReconstructionStatus.Success => payload,
            PayloadReconstructionStatus.RestingPosition => new KernelRestingRun(step),
            PayloadReconstructionStatus.WorkflowCodeFailed when failure is not null => new KernelFailedReconstruction(step, failure),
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

        var current = this.CurrentGeneration;
        DateTimeOffset now = clock.GetUtcNow();
        foreach (var pool in this.poolKernels.Values)
        {
            pool.RecordTimedWaitParked();
            pool.ArmLocalWakeTimer(now, notifyPeers: true);
            _ = this.TriggerTimedPoolSweep(pool.PoolName, current);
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

        await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(children.Wakes, this.ReportOutboxFlushFailure);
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
    private void ReportOutboxFlushFailure(Exception error) =>
        LogKernelSweepFailure(logger, "outbox-flush", error);

    private Task FlushFoldedWakesIfAnyAsync(IReadOnlyList<IOutboxFlushHandle>? foldedWakes) =>
        foldedWakes is { Count: > 0 }
            ? EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(foldedWakes, this.ReportOutboxFlushFailure)
            : Task.CompletedTask;

    private async Task<RestingEntry> EnterRestingKernelRunAsync(
        GrantExecutionState grantState,
        WorkflowKernel.RecoveredStep step,
        CancellationToken cancellationToken)
    {
        if (this.activations is null || this.dataSource is null || this.documentStore is null)
        {
            return RestingEntry.Stayed;
        }

        var poolKernel = grantState.PoolKernel;
        var grant = grantState.CurrentGrant;
        var lease = grantState.CurrentLease;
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

        JsonElement state = DetachedJson.ParseElement(step.StateJson);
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
                    "position:" + step.Revision.ToString(CultureInfo.InvariantCulture)),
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

            await this.FlushFoldedWakesIfAnyAsync(foldedWakes);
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

            await this.FlushFoldedWakesIfAnyAsync(foldedWakes);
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

        grantState.MarkLocalSlotReleased();
        await this.FlushFoldedWakesIfAnyAsync(foldedWakes);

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
        this.TryReconstructRecoveredStepPayload(step, out var payload, out _) == PayloadReconstructionStatus.Success
            ? payload
            : null;

    private PayloadReconstructionStatus TryReconstructRecoveredStepPayload(
        WorkflowKernel.RecoveredStep step,
        out EmbeddedKernelStepPayload? payload,
        out WorkflowCodeFailure? failure)
    {
        failure = null;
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

        JsonElement state = DetachedJson.ParseElement(step.StateJson);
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
            var (compPrepared, compFailure) = plan.Planner.TryPrepareCompensation(
                runIdentity,
                step.CurrentNode,
                cursorId,
                state,
                compCtx,
                compDeadline,
                compAttempt).Match(
                static intent => (intent, (WorkflowCodeFailure?)null),
                static err => ((DispatchIntent?)null, (WorkflowCodeFailure?)err));
            if (compFailure is not null || compPrepared is null)
            {
                payload = null;
                failure = compFailure;
                return PayloadReconstructionStatus.WorkflowCodeFailed;
            }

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

        var (prepared, prepareFailure) = plan.Planner.TryPrepare(runIdentity, step.CurrentNode, cursorId, state).Match(
            static intent => (intent, (WorkflowCodeFailure?)null),
            static err => ((DispatchIntent?)null, (WorkflowCodeFailure?)err));
        if (prepareFailure is not null || prepared is null)
        {
            payload = null;
            failure = prepareFailure;
            return PayloadReconstructionStatus.WorkflowCodeFailed;
        }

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

    private async ValueTask<bool> CommitFailedReconstructionToReviewAsync(
        EmbeddedPoolKernel poolKernel,
        WorkflowKernel.RecoveredStep step,
        WorkflowCodeFailure failure,
        WorkflowKernel.StepLeaseClaim? leaseClaim,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim,
        CancellationToken cancellationToken,
        NpgsqlTransaction? callerTransaction = null)
    {
        if (this.dataSource is null || this.documentStore is null)
        {
            return false;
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
        JsonElement state = DetachedJson.ParseElement(step.StateJson);
        var loops = string.IsNullOrWhiteSpace(step.LoopsJson) || step.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(step.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        var review = DurableCoordinator.ReviewEmbeddedKernelDecision(
            step.Revision,
            runIdentity,
            step.RunOriginJson,
            state,
            loops,
            DurableWorkflowCodeGateway.ToDecisionFailure(
                failure,
                WorkflowKernel.DecisionInputKind.Position,
                step.CurrentNode ?? string.Empty,
                "reconstruct:" + step.Revision.ToString(CultureInfo.InvariantCulture)),
            this.DatabaseNow);
        var committed = await EmbeddedWorkflowKernelStore.CommitKernelTransitionAsync(
            poolKernel,
            poolKernel.PoolName,
            step.Grant.Tenant,
            step.Run,
            step.Revision,
            leaseClaim,
            review,
            review.SideRecords ?? [],
            callerTransaction: callerTransaction,
            cancellationToken,
            carrierClaim: carrierClaim,
            carriers: this);
        if (committed.Applied && callerTransaction is null)
        {
            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(this, committed);
        }

        return committed.Applied;
    }

    /// <summary>Ends slot and carried-address ownership on every grant exit, including cancellation.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct GrantExecutionScope(EmbeddedWorkflowKernelService host, GrantExecutionState state) : IDisposable
    {
        public void Dispose() => host.CleanupFinishedGrantExecution(state);
    }

    /// <summary>Gets or sets the stored turns-without-progress fault limit before moving a run to <c>ReviewRequired</c>.</summary>
    internal int MaxNoProgressTurns { get; set; } = WorkflowHostFaultClassifier.DefaultMaxNoProgressTurns;

    /// <summary>Gets or sets an internal test probe invoked before executing a step grant under its lease.</summary>
    internal Action<WorkflowKernel.Run, int>? BeforeStepGrantExecutionProbe { get; set; }

    /// <summary>Gets or sets an internal test probe invoked before processing a due timer or parent wake item.</summary>
    internal Action<WorkflowKernel.DueSleepCursor>? BeforeDueWaitItemProbe { get; set; }

    /// <remarks>A busy retry can observe shutdown before the generation cancels the linked lease token.
    /// In either order the stopping host must expire the lease for its successor.</remarks>
    private async Task RunKernelGrantAsync(
        EmbeddedPoolKernel initialPoolKernel,
        AllocatedWorkGrant initialRootGrant,
        CancellationToken stoppingToken)
    {
        using var perLeaseCts = new CancellationTokenSource();
        using var leaseDeadline = DeadlineScope.Link(stoppingToken, perLeaseCts.Token);
        var state = new GrantExecutionState(initialPoolKernel, initialRootGrant, perLeaseCts);
        using var execution = new GrantExecutionScope(this, state);
        bool stepExecutorAlreadyClonesResult = this.stepExecutor is InProcessStepExecutor;

        try
        {
            await this.ExecuteKernelGrantLoopAsync(state, stepExecutorAlreadyClonesResult, leaseDeadline.Token, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested || perLeaseCts.IsCancellationRequested || leaseDeadline.Token.IsCancellationRequested)
        {
            await this.TryExpireLeaseOnShutdownAsync(state, stoppingToken);
        }
        catch (Exception error) when (!stoppingToken.IsCancellationRequested)
        {
            LogKernelStepExecutionFailure(logger, state.CurrentGrant.WorkId, error);
            await this.TryRecordStepNoProgressFaultAsync(state, error, stoppingToken);
        }
    }

    private async ValueTask TryRecordStepNoProgressFaultAsync(
        GrantExecutionState state,
        Exception error,
        CancellationToken stoppingToken)
    {
        if (!WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(error, stoppingToken))
        {
            return;
        }

        if (!TryExtractNoProgressStepTarget(state, out var target))
        {
            return;
        }

        try
        {
            _ = await state.PoolKernel.RecordNoProgressFaultAsync(
                state.CurrentGrant.Tenant,
                target.Run,
                target.Revision,
                target.ClaimKind,
                state.CurrentGrant.WorkId,
                state.CurrentLease.LeaseId,
                queueKind: null,
                WorkflowHostFaultClassifier.FormatError(error),
                target.NodeKey,
                target.InputId,
                this.MaxNoProgressTurns,
                CancellationToken.None);
        }
        catch (Exception recordError) when (recordError is not OperationCanceledException)
        {
            LogKernelStepExecutionFailure(logger, state.CurrentGrant.WorkId, recordError);
        }
    }

    private static bool TryExtractNoProgressStepTarget(
        GrantExecutionState state,
        out (WorkflowKernel.Run Run, int Revision, string NodeKey, string InputId, WorkflowKernel.NoProgressClaimKind ClaimKind) target)
    {
        var claimKind = state.CurrentGrant.KernelLease
            ? WorkflowKernel.NoProgressClaimKind.StepLease
            : WorkflowKernel.NoProgressClaimKind.CarrierLease;
        if (state.CurrentGrant.ResidentPayload is EmbeddedKernelStepPayload payload)
        {
            var run = state.EnsureKernelRun(payload.RunIdentity);
            target = (run, payload.ExpectedRunRevision, payload.Intent.Node, payload.Intent.InvocationId.ToString("D"), claimKind);
            return true;
        }

        if (state.CurrentGrant.ResidentPayload is KernelRestingRun resting)
        {
            target = (resting.Step.Run, resting.Step.Revision, resting.Step.CurrentNode ?? string.Empty, resting.Step.Grant.InvocationId.ToString("D"), claimKind);
            return true;
        }

        target = default;
        return false;
    }

    private async Task TryExpireLeaseOnShutdownAsync(GrantExecutionState state, CancellationToken stoppingToken)
    {
        if (!stoppingToken.IsCancellationRequested || state.TrackedLease is not { } tracked || this.dataSource is null)
        {
            return;
        }

        try
        {
            await this.ExpireOwnedLeaseAsync(state.PoolKernel, tracked);
        }
        catch (Exception error)
        {
            LogKernelShutdownLeaseExpiryFailure(logger, tracked.WorkId, error);
        }
    }

    private void CleanupFinishedGrantExecution(GrantExecutionState state)
    {
        if (state.TrackedLease is { } tracked)
        {
            this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveKernelLease>(tracked.WorkId, tracked));
            this.RemoveOwnedCarriedAddress(tracked.WorkId, state.InitialRootGrant);
        }

        this.RemoveOwnedCarriedAddress(state.InitialRootGrant.WorkId, state.InitialRootGrant);

        if (state.LocalSlotOwned)
        {
            state.PoolKernel.SlotTracker.Release(1);
        }
    }

    private async Task ExecuteKernelGrantLoopAsync(
        GrantExecutionState state,
        bool stepExecutorAlreadyClonesResult,
        CancellationToken leaseToken,
        CancellationToken stoppingToken)
    {
        while (await this.RunSingleGrantIterationAsync(state, stepExecutorAlreadyClonesResult, leaseToken, stoppingToken))
        {
        }
    }

    private async Task<bool> RunSingleGrantIterationAsync(
        GrantExecutionState state,
        bool stepExecutorAlreadyClonesResult,
        CancellationToken leaseToken,
        CancellationToken stoppingToken)
    {
        if (state.CurrentGrant.ResidentPayload is KernelRestingRun resting)
        {
            this.BeforeStepGrantExecutionProbe?.Invoke(resting.Step.Run, resting.Step.Revision);
            await this.HandleRestingGrantIterationAsync(state, resting.Step, stoppingToken);
            return false;
        }

        if (state.CurrentGrant.ResidentPayload is KernelFailedReconstruction failedReconstruction)
        {
            var claim = new WorkflowKernel.StepLeaseClaim(
                WorkflowKernel.WorkId.From(state.CurrentGrant.WorkId),
                WorkflowKernel.LeaseId.From(state.CurrentLease.LeaseId));
            if (!await this.CommitFailedReconstructionToReviewAsync(
                state.PoolKernel, failedReconstruction.Step, failedReconstruction.Failure, claim, carrierClaim: null, stoppingToken))
            {
                await this.ReleaseGrantAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease);
            }

            return false;
        }

        if (state.CurrentGrant.ResidentPayload is not EmbeddedKernelStepPayload payload ||
            payload.Intent.Executable is not { } executable)
        {
            await this.ReleaseGrantAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease);
            return false;
        }

        var kernelRun = state.EnsureKernelRun(payload.RunIdentity);
        var trackedLease = this.BindActiveGrantLease(state, kernelRun);
        this.BeforeStepGrantExecutionProbe?.Invoke(kernelRun, payload.ExpectedRunRevision);
        var execResult = await this.ResolveOrExecuteStepAttemptsAsync(
            state,
            payload,
            executable,
            kernelRun,
            trackedLease,
            leaseToken,
            stoppingToken);
        if (!execResult.ContinueToSettlement)
        {
            return false;
        }

        payload = execResult.Payload;
        var stepOutcome = execResult.Outcome;
        if (stepOutcome.YieldRecheckAt is { } recheckAt)
        {
            await this.YieldKernelStepLeaseAsync(state, payload, kernelRun, trackedLease, recheckAt, stoppingToken);
            return false;
        }

        if (!state.CurrentGrant.KernelLease && this.carriedAddresses.TryGetValue(state.CurrentGrant.WorkId, out var carriedEntry))
        {
            return await this.SettleInProcessCarriedStepAsync(
                state,
                payload,
                kernelRun,
                trackedLease,
                carriedEntry,
                stepOutcome,
                stoppingToken);
        }

        return await this.SettleKernelLeaseOutcomeAsync(
            state,
            payload,
            kernelRun,
            trackedLease,
            stepOutcome,
            execResult.ExecutedAttempts,
            stepExecutorAlreadyClonesResult,
            stoppingToken);
    }

    private async Task HandleRestingGrantIterationAsync(
        GrantExecutionState state,
        WorkflowKernel.RecoveredStep step,
        CancellationToken stoppingToken)
    {
        switch (await this.EnterRestingKernelRunAsync(state, step, stoppingToken))
        {
            case RestingEntry.Left:
                state.LocalSlotOwned = false;
                state.PoolKernel.SlotTracker.Release(1);
                this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
                return;
            case RestingEntry.EndedOnLane:
                state.LocalSlotOwned = false;
                return;
            case RestingEntry.Stayed:
                await this.ReleaseGrantAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease);
                return;
            default:
                throw new UnreachableException();
        }
    }

    private ActiveKernelLease BindActiveGrantLease(GrantExecutionState state, WorkflowKernel.Run kernelRun)
    {
        var existing = state.TrackedLease;
        if (existing is not null && existing.WorkId == state.CurrentGrant.WorkId)
        {
            existing.LeaseId = state.CurrentLease.LeaseId;
            existing.InTransition = false;
            return existing;
        }

        if (existing is not null)
        {
            this.activeLeases.TryRemove(new KeyValuePair<Guid, ActiveKernelLease>(existing.WorkId, existing));
        }

        var tracked = new ActiveKernelLease(
            state.CurrentGrant.Tenant,
            kernelRun.WorkflowName,
            kernelRun.WorkflowVersion,
            kernelRun.Scope,
            state.CurrentGrant.WorkId,
            state.CurrentLease.LeaseId,
            state.PerLeaseCts);
        this.activeLeases[state.CurrentGrant.WorkId] = tracked;
        state.TrackedLease = tracked;
        return tracked;
    }

    private readonly record struct StepAttemptResolution(
        bool ContinueToSettlement,
        EmbeddedKernelStepPayload Payload,
        StepExecutionOutcome Outcome,
        int ExecutedAttempts);

    private async Task<StepAttemptResolution> ResolveOrExecuteStepAttemptsAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        ActivatedJobExecutable executable,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        CancellationToken leaseToken,
        CancellationToken stoppingToken)
    {
        int maxAttempts = Math.Max(1, payload.Intent.AuthoredRetry?.MaxAttempts ?? 1);
        ReadOnlyMemory<byte> inputBytes = ImmutableCollectionsMarshal.AsArray(payload.Intent.InputBytes);
        var now = clock.GetUtcNow();
        if (maxAttempts > 1 && payload.Attempt > maxAttempts)
        {
            var deadline = now.Add(payload.Intent.ExecutionTimeout ?? this.executionTimeout);
            var exhaustedOutcome = new StepExecutionOutcome
            {
                Outcome = this.IsKernelStepEffectFree(payload, state.CurrentGrant.WorkId, inputBytes, deadline)
                    ? new AllocationOutcome(
                        AllocationOutcomeKind.Failed,
                        Reason: "Isolated worker stopped before producing a successful result.")
                    : new AllocationOutcome(
                        AllocationOutcomeKind.ReviewRequired,
                        Reason: "Isolated worker effect requires reconciliation."),
            };
            return new StepAttemptResolution(true, payload, exhaustedOutcome, maxAttempts);
        }

        if (state.CurrentGrant.RecoveredAttempt is null &&
            (state.CurrentGrant.AdmittedAt >= payload.Intent.AdmissionDeadline || this.DatabaseNow >= payload.Intent.AdmissionDeadline))
        {
            var elapsedOutcome = new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"),
            };
            return new StepAttemptResolution(true, payload, elapsedOutcome, 1);
        }

        if (payload.EffectTransfer is { } pinnedTransfer &&
            this.effectPlan is not null &&
            !this.customEffectReconciler &&
            !this.MatchesPinnedKernelEffectTransfer(
                payload,
                state.CurrentGrant.WorkId,
                inputBytes,
                now.Add(payload.Intent.ExecutionTimeout ?? this.executionTimeout),
                pinnedTransfer))
        {
            var mismatchOutcome = new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(
                    AllocationOutcomeKind.ReviewRequired,
                    Reason: "The replacement worker has lost the original pinned effect plan."),
            };
            return new StepAttemptResolution(true, payload, mismatchOutcome, 1);
        }

        return await this.ExecuteStepAttemptLoopAsync(
            state,
            payload,
            executable,
            inputBytes,
            maxAttempts,
            kernelRun,
            trackedLease,
            leaseToken,
            stoppingToken);
    }

    private async Task<StepAttemptResolution> ExecuteStepAttemptLoopAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        ActivatedJobExecutable executable,
        ReadOnlyMemory<byte> inputBytes,
        int maxAttempts,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        CancellationToken leaseToken,
        CancellationToken stoppingToken)
    {
        while (true)
        {
            var deadline = clock.GetUtcNow().Add(payload.Intent.ExecutionTimeout ?? this.executionTimeout);
            var attemptId = Guid.CreateVersion7();
            var request = new StepExecutionRequest
            {
                AttemptNumber = Math.Max(1, payload.Attempt),
                Address = payload.Intent.Address,
                WorkId = state.CurrentGrant.WorkId,
                LeaseId = state.CurrentLease.LeaseId,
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

            leaseToken.ThrowIfCancellationRequested();
            if (this.drain is { IsAccepting: false })
            {
                await this.ExpireOwnedLeaseAsync(state.PoolKernel, trackedLease);
                return new StepAttemptResolution(false, payload, default!, 1);
            }

            var (dispatched, scopedOutcome) = await this.ExecuteScopedKernelStepAsync(
                request,
                PoolGrantRegistry.DeriveRunId(payload.RunIdentity),
                payload.ExpectedRunRevision,
                Math.Max(1, payload.Attempt),
                leaseToken);
            if (!dispatched || scopedOutcome is null)
            {
                return new StepAttemptResolution(false, payload, default!, 1);
            }

            var stepOutcome = scopedOutcome;
            int executedAttempts = maxAttempts > 1 ? payload.Attempt : Math.Max(1, payload.Attempt);
            if (stepOutcome.YieldRecheckAt is not null)
            {
                return new StepAttemptResolution(true, payload, stepOutcome, executedAttempts);
            }

            if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.Failed &&
                !this.IsKernelStepEffectFree(payload, state.CurrentGrant.WorkId, inputBytes, deadline, attemptId))
            {
                var reviewOutcome = new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(
                        AllocationOutcomeKind.ReviewRequired,
                        Reason: "Isolated worker effect requires reconciliation."),
                };
                return new StepAttemptResolution(true, payload, reviewOutcome, executedAttempts);
            }

            if (stepOutcome.Outcome.Kind != AllocationOutcomeKind.Failed ||
                stepOutcome.IsFinalFailure ||
                payload.Attempt >= maxAttempts)
            {
                return new StepAttemptResolution(true, payload, stepOutcome, executedAttempts);
            }

            var (rotated, nextPayload) = await this.TryAdvanceFailedAttemptRetryAsync(
                state,
                payload,
                kernelRun,
                trackedLease,
                stoppingToken);
            if (!rotated)
            {
                return new StepAttemptResolution(false, payload, stepOutcome, executedAttempts);
            }

            payload = nextPayload;
        }
    }

    private async ValueTask<(bool Dispatched, StepExecutionOutcome? Outcome)> ExecuteScopedKernelStepAsync(
        StepExecutionRequest request,
        Guid runId,
        int revision,
        int attempt,
        CancellationToken leaseToken)
    {
        if (this.stepExecutor is not { } executor)
        {
            return (false, null);
        }

        await this.grantRegistry.WaitForSupersededActiveAsync(runId, revision, attempt, request.LeaseId, leaseToken);
        using var dispatchToken = this.grantRegistry.TryActivate(runId, revision, attempt, request.LeaseId);
        if (!dispatchToken.IsValid)
        {
            return (false, null);
        }

        var outcome = await this.grantRegistry.ExecuteAsync(executor, request, in dispatchToken, leaseToken);
        if (outcome.YieldRecheckAt is not null)
        {
            dispatchToken.MarkYielded();
        }

        return (true, outcome);
    }

    [Bifrost.Conventions.HotExecutionPath]
    private async Task<(bool RotatedForImmediateRetry, EmbeddedKernelStepPayload NextPayload)> TryAdvanceFailedAttemptRetryAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        CancellationToken stoppingToken)
    {
        var carrierClaim = this.CarrierClaimOf(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, payload.ExpectedRunRevision);
        if (payload.Intent.AuthoredRetry?.Delay is { Ticks: > 0 } retryDelay)
        {
            await this.ParkStepForRetryDelayAsync(state, payload, kernelRun, trackedLease, carrierClaim, retryDelay, stoppingToken);
            return (false, payload);
        }

        trackedLease.InTransition = true;
        var rotatedLease = carrierClaim is not null
            ? await state.PoolKernel.TryRotateCarrierForRetryAsync(carrierClaim, stoppingToken)
            : await state.PoolKernel.TryRotateKernelLeaseForRetryAsync(
                state.CurrentGrant,
                state.CurrentLease,
                kernelRun,
                stoppingToken);
        if (rotatedLease is null)
        {
            trackedLease.InTransition = false;
            await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
            return (false, payload);
        }

        state.CurrentLease = rotatedLease;
        trackedLease.LeaseId = rotatedLease.LeaseId;
        trackedLease.InTransition = false;
        var nextPayload = payload with { Attempt = payload.Attempt + 1 };
        state.CurrentGrant.ResidentPayload = nextPayload;
        return (true, nextPayload);
    }

    private async Task ParkStepForRetryDelayAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        WorkflowKernel.CarrierStepClaim? carrierClaim,
        TimeSpan retryDelay,
        CancellationToken stoppingToken)
    {
        trackedLease.InTransition = true;
        bool parked = await this.TryParkCarrierOrKernelRetryAsync(state, payload, kernelRun, carrierClaim, retryDelay, stoppingToken);
        if (parked)
        {
            state.LocalSlotOwned = false;
            state.PoolKernel.SlotTracker.Release(1);
            this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
            return;
        }

        trackedLease.InTransition = false;
        await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
    }

    private async Task<bool> TryParkCarrierOrKernelRetryAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        WorkflowKernel.CarrierStepClaim? carrierClaim,
        TimeSpan retryDelay,
        CancellationToken stoppingToken)
    {
        if (carrierClaim is not null)
        {
            bool carrierParked = await state.PoolKernel.TryParkCarrierForRetryAsync(carrierClaim, retryDelay, stoppingToken) is not null;
            if (carrierParked)
            {
                state.PoolKernel.ArmLocalWakeTimer(clock.GetUtcNow() + retryDelay, notifyPeers: true);
            }

            return carrierParked;
        }

        return await state.PoolKernel.TryParkRetryBackoffAsync(
            state.CurrentGrant,
            state.CurrentLease,
            kernelRun,
            payload.ExpectedRunRevision,
            state.PoolKernel.PoolName,
            retryDelay,
            stoppingToken);
    }

    private async Task YieldKernelStepLeaseAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        DateTimeOffset recheckAt,
        CancellationToken stoppingToken)
    {
        trackedLease.InTransition = true;
        if (this.CarrierClaimOf(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, payload.ExpectedRunRevision) is { } yieldClaim)
        {
            TimeSpan recheckAfter = recheckAt - clock.GetUtcNow();
            if (await state.PoolKernel.TryYieldCarrierAsync(yieldClaim, recheckAfter, stoppingToken) is not null)
            {
                state.PoolKernel.ArmLocalWakeTimer(clock.GetUtcNow() + (recheckAfter > TimeSpan.Zero ? recheckAfter : TimeSpan.Zero), notifyPeers: true);
            }

            return;
        }

        _ = await state.PoolKernel.TryYieldKernelLeaseAsync(state.CurrentGrant, state.CurrentLease, kernelRun, recheckAt, stoppingToken);
    }

    private async Task<bool> SettleInProcessCarriedStepAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        CarriedGrantAddress carriedEntry,
        StepExecutionOutcome stepOutcome,
        CancellationToken stoppingToken)
    {
        var settleClaim = new WorkflowKernel.CarrierStepClaim(
            kernelRun,
            payload.ExpectedRunRevision,
            carriedEntry.Address,
            new WorkflowKernel.CarrierLeaseClaim(
                WorkflowKernel.CarrierWorkId.From(state.CurrentGrant.WorkId),
                WorkflowKernel.LeaseId.From(state.CurrentLease.LeaseId)));
        var holder = this.CarriedOutcomesDetached
            ? null
            : new CarriedGrantHolder(state.RootGrant, state.CurrentGrant, state.CurrentLease, trackedLease);
        var settlement = await this.SettleCarriedOutcomeCoreAsync(
            state.PoolKernel,
            settleClaim,
            payload,
            stepOutcome,
            holder,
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
                state.LocalSlotOwned = this.CarriedOutcomesDetached;
                return false;
            case CarriedNext.Continued when ReferenceEquals(settledPool, state.PoolKernel):
                state.CurrentGrant = settledNext!.NextGrant;
                state.CurrentLease = settledNext.NextLease;
                trackedLease.LeaseId = state.CurrentLease.LeaseId;
                trackedLease.InTransition = false;
                state.CurrentGrant.ResidentPayload = settledNext.NextPayload;
                return true;
            case CarriedNext.Continued:
                state.PoolKernel.SlotTracker.Release(1);
                this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
                state.PoolKernel = settledPool!;
                state.RootGrant = settledNext!.NextGrant;
                state.CurrentGrant = settledNext.NextGrant;
                state.CurrentLease = settledNext.NextLease;
                state.CurrentGrant.ResidentPayload = settledNext.NextPayload;
                return true;
            case CarriedNext.HandedOff:
                state.LocalSlotOwned = false;
                state.PoolKernel.SlotTracker.Release(1);
                this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
                return false;
            case CarriedNext.NotApplied:
                trackedLease.InTransition = false;
                await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
                return false;
            case CarriedNext.Unsettled:
                await this.ReleaseGrantAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease);
                return false;
            default:
                throw new UnreachableException();
        }
    }

    private async Task<bool> SettleKernelLeaseOutcomeAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        StepExecutionOutcome stepOutcome,
        int executedAttempts,
        bool stepExecutorAlreadyClonesResult,
        CancellationToken stoppingToken)
    {
        var (finalOutcome, typedResult, invalidResult) = this.ValidateStepResult(payload, stepOutcome);
        if (payload.CompensationStaged is { } compStaged)
        {
            await this.CompleteKernelLeaseCompensationAsync(state, payload, compStaged, kernelRun, trackedLease, finalOutcome, typedResult, stoppingToken);
            return false;
        }

        WorkflowActivation? currentRunActivation = state.CachedRunActivation ??= this.activations!.Find(payload.RunIdentity.ActivationId ?? string.Empty);
        KernelGraphEligibility? currentRunEligibility = currentRunActivation is not null
            ? (state.CachedRunEligibility ??= this.EvaluateGraphEligibility(currentRunActivation, payload.RunIdentity.Workflow))
            : null;
        bool runHasCompensations = currentRunEligibility is { HasCompensations: true };
        bool jobSucceeded = finalOutcome.Kind == AllocationOutcomeKind.Succeeded;

        (var transition, finalOutcome) = DurableCoordinator.PlanEmbeddedKernelContinuationOrReview(
            this.activations!,
            this.routes!,
            payload,
            state.CurrentGrant.WorkId,
            finalOutcome,
            typedResult,
            this.DatabaseNow,
            resultAlreadyCloned: stepExecutorAlreadyClonesResult);
        if (transition is null)
        {
            await this.ReleaseGrantAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease);
            return false;
        }

        CarryInvalidResultIfNeeded(transition, invalidResult);
        bool recordCompensation = jobSucceeded &&
            runHasCompensations &&
            currentRunActivation!.FindWorkflow(payload.RunIdentity.Workflow) is { } completedTable &&
            completedTable.Nodes.TryGetValue(payload.Intent.Node, out var completedNodeDef) &&
            completedNodeDef.Compensation is not null;
        if (recordCompensation &&
            await EmbeddedWorkflowKernelStore.ReadKernelLedgerEntryAsync(
                this.dataSource!,
                new ScopedCompensationEvidenceProvider(rootServices),
                payload.RunIdentity,
                payload.Intent.Node,
                payload.Intent.InvocationId,
                state.CurrentGrant.WorkId,
                payload.EffectId,
                stoppingToken) is { } ledgerEntry)
        {
            transition.Carry([ledgerEntry]);
        }

        if (EmbeddedWorkflowKernelStore.EntersComposition(transition))
        {
            var (handled, foldedTransition) = await this.TrySettleKernelLeaseCompositionAsync(
                state,
                payload,
                kernelRun,
                trackedLease,
                transition,
                stoppingToken);
            if (handled || foldedTransition is null)
            {
                return false;
            }

            transition = foldedTransition;
        }

        if (!transition.HasDispatch
            && transition.WaitKind == KernelWaitKind.Signal
            && transition.NextNode is { } earlySignalWaitNode)
        {
            transition = await this.TryFoldBufferedSignalTransitionAsync(
                state.PoolKernel,
                state.CurrentGrant.Tenant,
                kernelRun,
                payload,
                transition,
                earlySignalWaitNode,
                stoppingToken);
        }

        if (transition.HasDispatch && transition.NextNode is not null)
        {
            return await this.DispatchKernelLeaseSuccessorAsync(
                state,
                kernelRun,
                trackedLease,
                transition,
                executedAttempts,
                stoppingToken);
        }

        if (!transition.HasDispatch &&
            transition.WaitKind is KernelWaitKind.Sleep or KernelWaitKind.Signal or KernelWaitKind.Approval &&
            transition.NextNode is { } waitNode)
        {
            await this.RegisterKernelLeaseWaitAsync(state, payload, kernelRun, trackedLease, transition, waitNode, stoppingToken);
            return false;
        }

        if (transition.IsSettled && transition.Status == "Failed" && runHasCompensations)
        {
            var (startedRollback, adjustedTransition) = await this.TryStartKernelLeaseFailureRollbackAsync(
                state,
                payload,
                kernelRun,
                trackedLease,
                transition,
                finalOutcome.Reason,
                stoppingToken);
            if (startedRollback)
            {
                return false;
            }

            transition = adjustedTransition;
        }

        return await this.FinishKernelLeaseTerminalStepAsync(
            state,
            payload,
            kernelRun,
            trackedLease,
            currentRunEligibility,
            transition,
            executedAttempts,
            stoppingToken);
    }

    private async Task CompleteKernelLeaseCompensationAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        AllocationOutcome finalOutcome,
        DurableTypedResult? typedResult,
        CancellationToken stoppingToken)
    {
        trackedLease.InTransition = true;
        bool compApplied = await EmbeddedWorkflowKernelStore.CompleteKernelCompensationStepAsync(
            this,
            state.PoolKernel,
            this.dataSource!,
            state.PoolKernel.PoolName,
            state.CurrentGrant.Tenant,
            kernelRun,
            payload.ExpectedRunRevision,
            state.CurrentGrant.WorkId,
            state.CurrentLease.LeaseId,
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
            state.LocalSlotOwned = false;
            state.PoolKernel.SlotTracker.Release(1);
            this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
            return;
        }

        trackedLease.InTransition = false;
        await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
    }

    private async Task<(bool Handled, DurableCoordinator.EmbeddedKernelTransition? FoldedTransition)> TrySettleKernelLeaseCompositionAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken stoppingToken)
    {
        string originJson = SerializePayloadOriginJson(payload);
        var composition = this.PlanKernelCompositionOrReviewStep(payload, state.PoolKernel.PoolName, originJson, transition);
        if (composition is EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children)
        {
            trackedLease.InTransition = true;
            bool started = await this.TryStartKernelChildrenAsync(
                state.PoolKernel,
                state.CurrentGrant.Tenant,
                kernelRun,
                transition.ExpectedRunRevision,
                state.CurrentGrant.WorkId,
                state.CurrentLease.LeaseId,
                children,
                stoppingToken);
            if (started)
            {
                state.LocalSlotOwned = false;
                state.PoolKernel.SlotTracker.Release(1);
                this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
                return (true, null);
            }

            trackedLease.InTransition = false;
            await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
            return (true, null);
        }

        if (composition is not EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded folded)
        {
            await this.ReleaseGrantAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease);
            return (true, null);
        }

        return (false, folded.Transition);
    }

    private async Task<bool> DispatchKernelLeaseSuccessorAsync(
        GrantExecutionState state,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        DurableCoordinator.EmbeddedKernelTransition transition,
        int executedAttempts,
        CancellationToken stoppingToken)
    {
        string nextPoolName = transition.TargetPool ?? state.PoolKernel.PoolName;
        bool samePool = string.Equals(nextPoolName, state.PoolKernel.PoolName, StringComparison.Ordinal);
        if (this.TryGetPoolKernel(nextPoolName, out var targetPoolKernel) &&
            (!samePool || (state.CurrentGrant.KernelLease && (executedAttempts > 1 || targetPoolKernel.NeedsCarrier))))
        {
            return await this.TransferKernelLeaseSuccessorAsync(
                state,
                targetPoolKernel,
                kernelRun,
                trackedLease,
                transition,
                stoppingToken);
        }

        trackedLease.InTransition = true;
        var next = await state.PoolKernel.EnqueueFusedStepHandoffAsync(
            state.CurrentGrant,
            state.CurrentLease,
            kernelRun,
            transition,
            stoppingToken);
        if (next is null)
        {
            trackedLease.InTransition = false;
            await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
            return false;
        }

        state.CurrentGrant = next.NextGrant;
        state.CurrentLease = next.NextLease;
        trackedLease.LeaseId = state.CurrentLease.LeaseId;
        trackedLease.InTransition = false;
        state.CurrentGrant.ResidentPayload = next.NextPayload;
        return true;
    }

    private async Task<bool> TransferKernelLeaseSuccessorAsync(
        GrantExecutionState state,
        EmbeddedPoolKernel targetPoolKernel,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken stoppingToken)
    {
        trackedLease.InTransition = true;
        var (crossApplied, crossNext, crossCarried) = await this.TryTransferStepHandoffAsync(
            state.PoolKernel,
            targetPoolKernel,
            state.RootGrant.DirectSingleSlotRunToken,
            state.CurrentGrant,
            state.CurrentLease,
            kernelRun,
            transition,
            stoppingToken);
        if (!crossApplied)
        {
            trackedLease.InTransition = false;
            await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
            return false;
        }

        var releasedPool = state.PoolKernel;
        if (crossNext is not null)
        {
            state.PoolKernel = targetPoolKernel;
            releasedPool.SlotTracker.Release(1);
            this.TriggerTimedPoolSweep(releasedPool.PoolName);
            state.RootGrant = crossNext.NextGrant;
            state.CurrentGrant = crossNext.NextGrant;
            state.CurrentLease = crossNext.NextLease;
            state.CurrentGrant.ResidentPayload = crossNext.NextPayload;
            return true;
        }

        state.LocalSlotOwned = false;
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

        return false;
    }

    private async ValueTask<DurableCoordinator.EmbeddedKernelTransition> TryFoldBufferedSignalTransitionAsync(
        EmbeddedPoolKernel poolKernel,
        string tenant,
        WorkflowKernel.Run kernelRun,
        EmbeddedKernelStepPayload payload,
        DurableCoordinator.EmbeddedKernelTransition waitTransition,
        string waitNode,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(waitTransition.SignalName) || this.activations is null)
        {
            return waitTransition;
        }

        var key = WorkflowKernel.RunKey.From(tenant, kernelRun.WorkflowName, kernelRun.WorkflowVersion, kernelRun.Scope);
        WorkflowKernel.BufferedSignal? buffered = await poolKernel.TryReadNextBufferedSignalAsync(
            key,
            kernelRun.Generation,
            waitTransition.SignalName,
            waitTransition.SignalPayloadSchema,
            cancellationToken);
        if (buffered is null
            || !Registry.EmbeddedSignalAdmission.IsFitForFold(this.activations, payload.RunIdentity, waitNode, buffered))
        {
            return waitTransition;
        }

        string originJson = SerializePayloadOriginJson(payload);
        JsonElement signalPayload = Bifrost.Buffers.DetachedJson.ParseElement(buffered.PayloadJson);
        DurableCoordinator.EmbeddedKernelTransition? folded = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
            this.activations,
            this.routes,
            payload.RunIdentity,
            waitTransition.ExpectedRunRevision,
            waitNode,
            waitTransition.StateElement,
            waitTransition.LoopIterations,
            originJson,
            signalPayload,
            this.DatabaseNow,
            buffered.Delivery.Value);
        if (folded is null
            || folded.Failure is not null
            || (!folded.HasDispatch && !folded.IsSettled)
            || EmbeddedWorkflowKernelStore.EntersComposition(folded))
        {
            return waitTransition;
        }

        if (waitTransition.SideRecords is { Count: > 0 } priorRecords)
        {
            folded.Carry(priorRecords);
        }

        folded.Carry([WorkflowKernel.KernelSideRecord.ConsumedBufferedSignal(
            waitTransition.SignalName,
            buffered.Delivery.Value,
            waitNode,
            waitTransition.StateJson,
            waitTransition.LoopsJson)]);
        return folded;
    }

    private async Task RegisterKernelLeaseWaitAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string waitNode,
        CancellationToken stoppingToken)
    {
        string originJson = SerializePayloadOriginJson(payload);
        trackedLease.InTransition = true;
        var waitHost = this.CreateWaitHost(state.PoolKernel);
        var registered = await EmbeddedWorkflowKernelStore.RegisterKernelWaitAsync(
            state.PoolKernel,
            state.PoolKernel.PoolName,
            state.CurrentGrant.Tenant,
            kernelRun,
            transition.ExpectedRunRevision,
            new WorkflowKernel.StepLeaseClaim(
                WorkflowKernel.WorkId.From(state.CurrentGrant.WorkId),
                WorkflowKernel.LeaseId.From(state.CurrentLease.LeaseId)),
            transition,
            callerTransaction: null,
            stoppingToken);
        if (registered is null)
        {
            trackedLease.InTransition = false;
            await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
            return;
        }

        state.LocalSlotOwned = false;
        state.PoolKernel.SlotTracker.Release(1);
        this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
        await EmbeddedWorkflowKernelStore.ConsumeBufferedKernelSignalsAsync(
            waitHost,
            state.CurrentGrant.Tenant,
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
    }

    private async Task<(bool StartedRollback, DurableCoordinator.EmbeddedKernelTransition Transition)> TryStartKernelLeaseFailureRollbackAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string? failureReason,
        CancellationToken stoppingToken)
    {
        string originJson = SerializePayloadOriginJson(payload);
        trackedLease.InTransition = true;
        var rollback = await EmbeddedWorkflowKernelStore.TryStartUnhandledKernelFailureRollbackAsync(
            this,
            state.PoolKernel,
            this.dataSource!,
            state.PoolKernel.PoolName,
            state.CurrentGrant.Tenant,
            kernelRun,
            transition.ExpectedRunRevision,
            state.CurrentGrant.WorkId,
            state.CurrentLease.LeaseId,
            payload.RunIdentity,
            transition.StateElement,
            transition.LoopIterations,
            originJson,
            failureReason,
            transition.SideRecords,
            this.activations!,
            this.routes,
            this.DatabaseNow,
            stoppingToken);
        if (rollback is EmbeddedWorkflowKernelStore.KernelFailureRollback.Started)
        {
            state.LocalSlotOwned = false;
            state.PoolKernel.SlotTracker.Release(1);
            this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
            return (true, transition);
        }

        trackedLease.InTransition = false;
        if (rollback is EmbeddedWorkflowKernelStore.KernelFailureRollback.PlanFailed unplanned)
        {
            transition = ReviewFailedRollbackPlan(payload, transition, unplanned.Error);
        }

        return (false, transition);
    }

    private async Task<bool> FinishKernelLeaseTerminalStepAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        KernelGraphEligibility? currentRunEligibility,
        DurableCoordinator.EmbeddedKernelTransition transition,
        int executedAttempts,
        CancellationToken stoppingToken)
    {
        bool emitsTerminal = currentRunEligibility is { HasEmittingTerminalEnd: true } &&
            this.HasEmittingTerminalEnd(
                payload.RunIdentity.ActivationId,
                payload.RunIdentity.Workflow.Name,
                payload.RunIdentity.Workflow.Version,
                transition.TerminalEndNode);
        if (state.CurrentGrant.KernelLease &&
            !emitsTerminal &&
            transition.Failure is null &&
            HasOnlyArmSettlement(transition.SideRecords) &&
            EmbeddedWorkflowKernelStore.TryParseForkArmScope(kernelRun.Scope, out _, out Guid barrierId, out int armIndex))
        {
            return await this.TryFoldEmbeddedForkArmAsync(
                state,
                payload,
                kernelRun,
                trackedLease,
                currentRunEligibility,
                transition,
                barrierId,
                armIndex,
                stoppingToken);
        }

        (transition, var terminalMessage) = emitsTerminal
            ? await this.StageKernelTerminalMessageAsync(
                transition,
                SerializePayloadOriginJson(payload),
                WorkflowKernel.DecisionInputKind.Job,
                payload.Intent.InvocationId,
                stoppingToken)
            : (transition, null);
        trackedLease.InTransition = true;
        bool applied = await state.PoolKernel.EnqueueFusedTerminalStepAsync(
            state.RootGrant,
            state.CurrentGrant,
            state.CurrentLease,
            kernelRun,
            previousResultReference: string.Empty,
            transition,
            fromDispatcherWorker: true,
            CancellationToken.None,
            settledAttempt: Math.Max(0, executedAttempts - 1));
        if (!applied)
        {
            trackedLease.InTransition = false;
            await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
            return false;
        }

        state.LocalSlotOwned = false;
        if (terminalMessage is { } staged)
        {
            await this.CompleteKernelTerminalMessageAsync(state.PoolKernel, transition, staged, CancellationToken.None);
        }

        if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(kernelRun.Scope))
        {
            this.HintParentWake();
        }

        return false;
    }

    private static bool HasOnlyArmSettlement(IReadOnlyList<WorkflowKernel.KernelSideRecord>? records) =>
        records is null || records.Count == 0 || (records.Count == 1 && records[0].IsSettlement);

    private async Task<bool> TryFoldEmbeddedForkArmAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload payload,
        WorkflowKernel.Run kernelRun,
        ActiveKernelLease trackedLease,
        KernelGraphEligibility? currentRunEligibility,
        DurableCoordinator.EmbeddedKernelTransition transition,
        Guid barrierId,
        int armIndex,
        CancellationToken stoppingToken)
    {
        Guid parentWorkId = Guid.CreateVersion7();
        Guid parentLeaseId = Guid.CreateVersion7();
        trackedLease.InTransition = true;
        var folded = await state.PoolKernel.FinishParallelArmAndFoldJoinAsync(
            new WorkflowKernel.FinishParallelArmRequest(
                state.PoolKernel.PoolName,
                WorkflowKernel.RunKey.From(state.CurrentGrant.Tenant, kernelRun.WorkflowName, kernelRun.WorkflowVersion, kernelRun.Scope),
                kernelRun.Generation,
                transition.ExpectedRunRevision,
                state.CurrentGrant.WorkId,
                state.CurrentLease.LeaseId,
                transition.Status,
                transition.StateJson,
                transition.LoopsJson,
                barrierId,
                armIndex,
                parentWorkId,
                parentLeaseId),
            CancellationToken.None);
        if (!folded.ArmApplied)
        {
            trackedLease.InTransition = false;
            await this.HandleFencedKernelTransitionAsync(state.PoolKernel, state.CurrentGrant, state.CurrentLease, kernelRun, stoppingToken);
            return false;
        }

        if (!folded.JoinFolded)
        {
            state.LocalSlotOwned = false;
            state.PoolKernel.SlotTracker.Release(1);
            this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
            this.HintParentWake();
            return false;
        }

        return await this.ContinueFoldedEmbeddedParentJoinAsync(
            state,
            payload,
            kernelRun,
            currentRunEligibility,
            barrierId,
            parentWorkId,
            parentLeaseId,
            folded,
            stoppingToken);
    }

    private async Task<bool> ContinueFoldedEmbeddedParentJoinAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload armPayload,
        WorkflowKernel.Run armRun,
        KernelGraphEligibility? currentRunEligibility,
        Guid barrierId,
        Guid parentWorkId,
        Guid parentLeaseId,
        WorkflowKernel.FoldedParallelArmResult folded,
        CancellationToken stoppingToken)
    {
        string tenant = folded.ParentTenant ?? state.CurrentGrant.Tenant;
        string wfName = folded.ParentWorkflowName ?? armRun.WorkflowName;
        int wfVer = folded.ParentWorkflowVersion ?? armRun.WorkflowVersion;
        string parentScope = folded.ParentScope!;
        long parentGen = folded.ParentGeneration ?? armRun.Generation;
        int parentRev = folded.ParentRevision ?? 1;
        if (folded.ParentNode is not { } forkNode || folded.ParentStateJson is not { } parentStateJson || this.activations is null)
        {
            return await this.ReleaseFoldedEmbeddedJoinFallbackAsync(
                state, tenant, wfName, wfVer, parentScope, barrierId, parentWorkId, parentLeaseId);
        }

        var parentRun = new WorkflowKernel.Run(wfName, wfVer, parentScope, armRun.DeploymentId, armRun.GraphDigest, parentGen);
        var parentIdentity = armPayload.RunIdentity with
        {
            Tenant = tenant,
            Workflow = new VersionedKey(wfName, wfVer),
            Scope = parentScope,
            Generation = parentGen,
        };
        var syntheticView = BuildFoldedEmbeddedJoinSnapshot(
            parentRun,
            parentRev,
            forkNode,
            parentStateJson,
            folded.ParentLoopsJson,
            SerializePayloadOriginJson(armPayload),
            barrierId,
            folded.ArmOutcomes,
            this.DatabaseNow);
        var wake = EmbeddedWorkflowKernelStore.PlanKernelParentWakeOrReview(
            this.CreateWaitHost(state.PoolKernel),
            parentIdentity,
            syntheticView);
        bool runHasCompensations = currentRunEligibility is { HasCompensations: true };
        if (wake is not EmbeddedWorkflowKernelStore.KernelParentWake.Input input ||
            EmbeddedWorkflowKernelStore.EntersComposition(input.Transition) ||
            (input.Transition.IsSettled && input.Transition.Status == "Failed" && runHasCompensations))
        {
            return await this.ReleaseFoldedEmbeddedJoinFallbackAsync(
                state, tenant, wfName, wfVer, parentScope, barrierId, parentWorkId, parentLeaseId);
        }

        return await this.CommitFoldedEmbeddedJoinTransitionAsync(
            state,
            armPayload,
            parentRun,
            parentIdentity,
            currentRunEligibility,
            input.Transition,
            tenant,
            parentGen,
            parentRev,
            barrierId,
            parentWorkId,
            parentLeaseId,
            folded.ParentLeaseExpiresAt,
            stoppingToken);
    }

    private async Task<bool> CommitFoldedEmbeddedJoinTransitionAsync(
        GrantExecutionState state,
        EmbeddedKernelStepPayload armPayload,
        WorkflowKernel.Run parentRun,
        WorkflowRunIdentity parentIdentity,
        KernelGraphEligibility? currentRunEligibility,
        DurableCoordinator.EmbeddedKernelTransition postJoin,
        string tenant,
        long parentGen,
        int parentRev,
        Guid barrierId,
        Guid parentWorkId,
        Guid parentLeaseId,
        DateTimeOffset? parentLeaseExpiresAt,
        CancellationToken stoppingToken)
    {
        postJoin.Carry([WorkflowKernel.KernelSideRecord.FoldedJoinBarrier(WorkflowKernel.VisitId.From(barrierId))]);
        var parentPayload = armPayload with { RunIdentity = parentIdentity, ExpectedRunRevision = parentRev };
        if (!postJoin.HasDispatch &&
            postJoin.WaitKind == KernelWaitKind.Signal &&
            postJoin.NextNode is { } earlySignalWaitNode)
        {
            postJoin = await this.TryFoldBufferedSignalTransitionAsync(
                state.PoolKernel,
                tenant,
                parentRun,
                parentPayload,
                postJoin,
                earlySignalWaitNode,
                stoppingToken);
        }

        var now = this.DatabaseNow;
        var parentLease = new AllocationLease(
            parentWorkId,
            parentLeaseId,
            parentLeaseExpiresAt ?? now.Add(this.leaseDuration),
            string.Empty);
        var parentGrant = new AllocatedWorkGrant(tenant, barrierId, parentWorkId, now, parentLease)
        {
            KernelLease = true,
            DirectSingleSlotRunToken = state.RootGrant.DirectSingleSlotRunToken,
        };
        state.CachedKernelRun = parentRun;
        state.RootGrant = parentGrant;
        state.CurrentGrant = parentGrant;
        state.CurrentLease = parentLease;
        var parentTrackedLease = this.BindActiveGrantLease(state, parentRun);
        if (postJoin.HasDispatch && postJoin.NextNode is not null)
        {
            return await this.DispatchKernelLeaseSuccessorAsync(
                state,
                parentRun,
                parentTrackedLease,
                postJoin,
                executedAttempts: 1,
                stoppingToken);
        }

        if (!postJoin.HasDispatch &&
            postJoin.WaitKind is KernelWaitKind.Sleep or KernelWaitKind.Signal or KernelWaitKind.Approval &&
            postJoin.NextNode is { } waitNode)
        {
            await this.RegisterKernelLeaseWaitAsync(
                state,
                parentPayload,
                parentRun,
                parentTrackedLease,
                postJoin,
                waitNode,
                stoppingToken);
            return false;
        }

        return await this.FinishKernelLeaseTerminalStepAsync(
            state,
            parentPayload,
            parentRun,
            parentTrackedLease,
            currentRunEligibility,
            postJoin,
            executedAttempts: 1,
            stoppingToken);
    }

    private async Task<bool> ReleaseFoldedEmbeddedJoinFallbackAsync(
        GrantExecutionState state,
        string tenant,
        string wfName,
        int wfVer,
        string parentScope,
        Guid barrierId,
        Guid parentWorkId,
        Guid parentLeaseId)
    {
        if (this.dataSource is { } source)
        {
            await EmbeddedWorkflowKernelStore.ReleaseUnfoldedParentJoinLeaseAsync(
                source,
                state.PoolKernel.PoolName,
                tenant,
                wfName,
                wfVer,
                parentScope,
                barrierId,
                parentWorkId,
                parentLeaseId,
                CancellationToken.None);
        }

        state.LocalSlotOwned = false;
        state.PoolKernel.SlotTracker.Release(1);
        this.TriggerTimedPoolSweep(state.PoolKernel.PoolName);
        this.HintParentWake();
        return false;
    }

    private static WorkflowKernel.RunSnapshot BuildFoldedEmbeddedJoinSnapshot(
        WorkflowKernel.Run parentRun,
        int parentRevision,
        string forkNode,
        string parentStateJson,
        string? parentLoopsJson,
        string? originJson,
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
            originJson,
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

    private sealed class GrantExecutionState(
        EmbeddedPoolKernel initialPoolKernel,
        AllocatedWorkGrant initialRootGrant,
        CancellationTokenSource perLeaseCts)
    {
        public AllocatedWorkGrant InitialRootGrant { get; } = initialRootGrant;

        public CancellationTokenSource PerLeaseCts { get; } = perLeaseCts;

        public EmbeddedPoolKernel PoolKernel { get; set; } = initialPoolKernel;

        public AllocatedWorkGrant RootGrant { get; set; } = initialRootGrant;

        public AllocatedWorkGrant CurrentGrant { get; set; } = initialRootGrant;

        public AllocationLease CurrentLease { get; set; } = initialRootGrant.Lease!;

        public bool LocalSlotOwned { get; set; } = true;

        public ActiveKernelLease? TrackedLease { get; set; }

        public WorkflowKernel.Run? CachedKernelRun { get; set; }

        public WorkflowActivation? CachedRunActivation { get; set; }

        public KernelGraphEligibility? CachedRunEligibility { get; set; }

        public void MarkLocalSlotReleased() => this.LocalSlotOwned = false;

        public WorkflowKernel.Run EnsureKernelRun(WorkflowRunIdentity identity) =>
            this.CachedKernelRun ??= new WorkflowKernel.Run(
                identity.Workflow.Name,
                identity.Workflow.Version,
                identity.Scope,
                identity.ActivationId!,
                identity.GraphDigest,
                identity.Generation);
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
        var (grant, lease) = this.ResolveCarriedSettlementGrantAndLease(claim, holder, workId);
        var run = claim.Run;
        string tenant = claim.Address.Tenant;
        var (finalOutcome, typedResult, invalidResult) = this.ValidateStepResult(payload, outcome);
        string restPool = this.RestPoolOf(payload) ?? poolKernel.PoolName;
        EmbeddedPoolKernel restKernel = this.TryGetPoolKernel(restPool, out var restPoolKernel) ? restPoolKernel : poolKernel;
        string originJson = SerializePayloadOriginJson(payload);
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

        CarryInvalidResultIfNeeded(transition, invalidResult);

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
            var composition = this.PlanKernelCompositionOrReviewStep(payload, restPool, originJson, transition);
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
            return await this.SettleCarriedDispatchHandoffAsync(
                poolKernel,
                payload,
                holder,
                grant,
                lease,
                run,
                transition,
                detached,
                cancellationToken);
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

    private (AllocatedWorkGrant Grant, AllocationLease Lease) ResolveCarriedSettlementGrantAndLease(
        WorkflowKernel.CarrierStepClaim claim,
        CarriedGrantHolder? holder,
        Guid workId)
    {
        if (holder is { } inProcess)
        {
            if (inProcess.Grant.KernelLease || inProcess.Grant.WorkId != workId || inProcess.Lease.LeaseId != claim.Claim.Lease.Value)
            {
                throw new ArgumentException("The grant of the host must hold the carrier lease of the claim.", nameof(claim));
            }

            return (inProcess.Grant, inProcess.Lease);
        }

        var lease = new AllocationLease(workId, claim.Claim.Lease.Value, DateTimeOffset.MaxValue, CarrierIntent.KernelPayload(claim.Run));
        var grant = new AllocatedWorkGrant(claim.Address.Tenant, claim.Address.InvocationId, workId, this.DatabaseNow, lease)
        {
            KernelLease = false,
        };
        return (grant, lease);
    }

    private static string SerializePayloadOriginJson(EmbeddedKernelStepPayload payload)
    {
        int? workClass = payload.WorkClass is { } wc ? (int)wc : null;
        var origin = new EmbeddedKernelRunOrigin(
            payload.Inputs.CapturedAt,
            payload.Inputs.FactsJson,
            payload.IngressActor,
            workClass,
            ExecutionDeadline: payload.Inputs.ExecutionDeadline);
        return JsonSerializer.Serialize(origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
    }

    private static void CarryInvalidResultIfNeeded(
        DurableCoordinator.EmbeddedKernelTransition transition,
        WorkflowKernel.DecisionFailureOutcome? invalidResult)
    {
        if (invalidResult is null || transition.Failure is not null)
        {
            return;
        }

        var record = invalidResult.Match(
            review: static evidence => WorkflowKernel.KernelSideRecord.DecisionFailed(evidence),
            invalidResult: static evidence => WorkflowKernel.KernelSideRecord.DecisionFailed(evidence),
            noRun: static _ => throw new InvalidOperationException("A step has a run."));
        transition.Carry([record]);
    }

    private EmbeddedWorkflowKernelStore.KernelCompositionPlan? PlanKernelCompositionOrReviewStep(
        EmbeddedKernelStepPayload payload,
        string poolName,
        string originJson,
        DurableCoordinator.EmbeddedKernelTransition transition)
    {
        try
        {
            return EmbeddedWorkflowKernelStore.PlanKernelComposition(
                this.activations!,
                this.routes,
                rootServices.GetService<DurableTerminalMessages>(),
                poolName,
                transition.ExpectedRunRevision,
                originJson,
                transition,
                this.DatabaseNow);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            var failed = DurableCoordinator.ReviewEmbeddedKernelStep(
                payload,
                WorkflowKernel.DecisionFailure.Of(
                    error,
                    WorkflowKernel.DecisionInputKind.Job,
                    payload.Intent.Node,
                    payload.Intent.InvocationId.ToString("D")));
            if (transition.SideRecords is { Count: > 0 } priorRecords)
            {
                failed.Carry(priorRecords);
            }

            return new EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded(failed, []);
        }
    }

    private WorkflowCodeOutcome<bool> TryHasCarriedFairnessKeyChanged(
        EmbeddedPoolKernel poolKernel,
        AllocationLease lease,
        WorkflowKernel.Run run,
        EmbeddedKernelStepPayload payload,
        DurableCoordinator.EmbeddedKernelTransition transition,
        bool samePool)
    {
        if (!samePool ||
            poolKernel.ConfiguredAllocationLimits.FairnessKey is null ||
            transition.NextIntent is not { } nextIntent ||
            this.routes is null)
        {
            return WorkflowCodeOutcome<bool>.Succeeded(false);
        }

        string? currentFairnessKey = CarrierIntent.TryReadKernelSelection(lease.Payload, out var pinned) ? pinned.FairnessKey : null;
        if (currentFairnessKey is null)
        {
            var (projectedCurrent, currentFailure) = DurableWorkflowCodeGateway.ProjectFairnessKey(
                this.routes, run.GraphDigest, payload.Intent.Job, payload.Intent.InputBytes.AsSpan()).Match(
                static key => (key, (WorkflowCodeFailure?)null),
                static err => ((string?)null, (WorkflowCodeFailure?)err));
            if (currentFailure is not null)
            {
                return WorkflowCodeOutcome<bool>.Failed(currentFailure);
            }

            currentFairnessKey = projectedCurrent ?? string.Empty;
        }

        return DurableWorkflowCodeGateway.ProjectFairnessKey(
            this.routes, run.GraphDigest, nextIntent.Job, nextIntent.InputBytes.AsSpan()).Match(
            currentFairnessKey,
            static (current, next) => WorkflowCodeOutcome<bool>.Succeeded(!string.Equals(current, next ?? string.Empty, StringComparison.Ordinal)),
            static (_, failure) => WorkflowCodeOutcome<bool>.Failed(failure));
    }

    private async Task<CarriedOutcomeSettlement> SettleCarriedDispatchHandoffAsync(
        EmbeddedPoolKernel poolKernel,
        EmbeddedKernelStepPayload payload,
        CarriedGrantHolder? holder,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        WorkflowKernel.Run run,
        DurableCoordinator.EmbeddedKernelTransition transition,
        bool detached,
        CancellationToken cancellationToken)
    {
        string nextPoolName = transition.TargetPool ?? poolKernel.PoolName;
        bool samePool = string.Equals(nextPoolName, poolKernel.PoolName, StringComparison.Ordinal);
        var (fairnessKeyChanged, fairnessFailure) = this.TryHasCarriedFairnessKeyChanged(
            poolKernel, lease, run, payload, transition, samePool).Match(
            static changed => (changed, (WorkflowCodeFailure?)null),
            static err => (false, (WorkflowCodeFailure?)err));
        if (fairnessFailure is not null)
        {
            return await this.SettleCarriedFairnessFailureToReviewAsync(
                poolKernel, payload, holder, grant, lease, run, transition, fairnessFailure);
        }

        if (this.TryGetPoolKernel(nextPoolName, out var targetPoolKernel) && (!samePool || detached || fairnessKeyChanged))
        {
            return await this.SettleCrossPoolCarriedHandoffAsync(
                poolKernel,
                targetPoolKernel,
                holder,
                grant,
                lease,
                run,
                transition,
                cancellationToken);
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

    private async Task<CarriedOutcomeSettlement> SettleCarriedFairnessFailureToReviewAsync(
        EmbeddedPoolKernel poolKernel,
        EmbeddedKernelStepPayload payload,
        CarriedGrantHolder? holder,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        WorkflowKernel.Run run,
        DurableCoordinator.EmbeddedKernelTransition transition,
        WorkflowCodeFailure failure)
    {
        var review = DurableCoordinator.ReviewEmbeddedKernelStep(
            payload,
            DurableWorkflowCodeGateway.ToDecisionFailure(
                failure, WorkflowKernel.DecisionInputKind.Job, payload.Intent.Node, payload.Intent.InvocationId.ToString("D")));
        if (transition.SideRecords is { Count: > 0 } priorRecords)
        {
            review.Carry(priorRecords);
        }

        holder?.Tracked.InTransition = true;
        bool applied = await poolKernel.EnqueueFusedTerminalStepAsync(
            holder?.RootGrant ?? grant,
            grant,
            lease,
            run,
            previousResultReference: string.Empty,
            review,
            fromDispatcherWorker: holder is not null,
            CancellationToken.None);
        if (!applied)
        {
            return this.NotAppliedSettlement();
        }

        Interlocked.Increment(ref this.carriedOutcomesSettled);
        if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(run.Scope))
        {
            this.HintParentWake();
        }

        return CarriedOutcomeSettlement.Ended;
    }

    private async Task<CarriedOutcomeSettlement> SettleCrossPoolCarriedHandoffAsync(
        EmbeddedPoolKernel poolKernel,
        EmbeddedPoolKernel targetPoolKernel,
        CarriedGrantHolder? holder,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        WorkflowKernel.Run run,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken)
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
            (transaction, limits, roles),
            static async (state, address, token) =>
            {
                var (transaction, limits, roles) = state;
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
            await poolKernel.TakeSupervisedGrantAsync(transaction, granted, receipt.WorkId, receipt.AdmittedAt, lease, cancellationToken) is not { } carried)
        {
            return null;
        }

        var step = this.ProjectSupervisedStep(
            new WorkflowKernel.SupervisedCarrier(carried.Step, carried.Selection, receipt.AdmittedAt),
            granted,
            receipt.WorkId,
            out var reconstructionFailure);
        if (step is not null)
        {
            return (new SupervisedClaim(granted, receipt.WorkId, lease.LeaseId), step, lease.ExpiresAt);
        }

        if (reconstructionFailure is not null)
        {
            _ = await this.CommitFailedReconstructionToReviewAsync(
                poolKernel,
                carried.Step,
                reconstructionFailure,
                leaseClaim: null,
                carrierClaim: carried.Claim,
                cancellationToken,
                callerTransaction: transaction);
        }

        return null;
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
        return carrier is null ? null : this.ProjectSupervisedStep(carrier, address, workId, out _);
    }

    internal async Task<KernelSupervisedStep?> ReadSupervisedStepAsync(SupervisedClaim claim, CancellationToken cancellationToken)
    {
        if (!this.isReady || this.dataSource is null || this.routes is null)
        {
            return null;
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var carrier = await WorkflowKernel.ReadSupervisedCarrierAsync(connScope.Connection, null, claim.Address, claim.WorkId, lockRun: false, cancellationToken);
        return carrier is null ? null : this.ProjectSupervisedStep(carrier, claim.Address, claim.WorkId, out _);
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
    private KernelSupervisedStep? ProjectSupervisedStep(
        WorkflowKernel.SupervisedCarrier carrier,
        DispatchAddress address,
        Guid workId,
        out WorkflowCodeFailure? failure)
    {
        failure = null;
        if (this.routes is null ||
            this.TryReconstructRecoveredStepPayload(carrier.Step, out var payload, out failure) != PayloadReconstructionStatus.Success ||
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

        if (this.IsAcceptedStepResult(payload, finalOutcome, typedResult))
        {
            return (finalOutcome, typedResult, null);
        }

        string? rawUnfit = typedResult is { } unfit && unfit.Value.ValueKind != JsonValueKind.Undefined
            ? "{\"schema\":" + JsonSerializer.Serialize(unfit.Schema, DurableDefaultJsonContext.Default.String) + ",\"result\":" + unfit.Value.GetRawText() + "}"
            : null;
        var invalid = WorkflowKernel.DecisionFailureOutcome.InvalidResult(WorkflowKernel.DecisionFailure.Of(
            "InvalidStepResult",
            WorkflowKernel.DecisionInputKind.Job,
            payload.Intent.Node,
            payload.Intent.InvocationId.ToString("D"),
            rawUnfit));
        return (new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "InvalidStepResult"), null, invalid);
    }

    private bool IsAcceptedStepResult(
        EmbeddedKernelStepPayload payload,
        AllocationOutcome finalOutcome,
        DurableTypedResult? typedResult)
    {
        if (typedResult is not { } res ||
            payload.Intent.Executable is not { } executable ||
            this.resultReader is not { } reader ||
            res.Value.ValueKind == JsonValueKind.Undefined ||
            !string.Equals(res.Schema, payload.Intent.ResultSchema, StringComparison.Ordinal))
        {
            return false;
        }

        try
        {
            DurableOutcomeWriter.EnsureUniqueElementProperties(res.Value);
            if (!reader.Accepts(res.Schema, executable.ResultReaderDigest, res.Value))
            {
                return false;
            }

            return finalOutcome.ResultReference is not { } resultRef ||
                CanonicalJsonDigest.MatchesHex(res.Value, resultRef);
        }
        catch (ArgumentException)
        {
            return false;
        }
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
        int reservedCount = carrier is null && mayReserve && !ReferenceEquals(sourcePoolKernel, targetPoolKernel)
            ? targetPoolKernel.SlotTracker.TryReserve(1)
            : 0;
        using var targetSlot = new ReservedPoolSlotsScope(targetPoolKernel.SlotTracker, reservedCount);
        var outcome = await sourcePoolKernel.EnqueueCrossPoolHandoffAsync(
            currentGrant,
            currentLease,
            kernelRun,
            transition,
            new CrossPoolTarget(
                targetPoolKernel.PoolName,
                targetPoolKernel.ConfiguredPendingLimits,
                targetPoolKernel.ConfiguredAllocationLimits,
                reservedCount == 1,
                carrier),
            directRunToken,
            cancellationToken);
        var next = outcome.Match<(bool Applied, WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant? Next, bool Carried)>(
            admitted: static grant => (true, grant, false),
            queued: static () => (true, null, false),
            carried: static _ => (true, null, true),
            refused: static _ => (false, null, false),
            notApplied: static () => (false, null, false));
        if (next.Next is not null)
        {
            targetSlot.ConsumeOne();
        }

        return next;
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
                PostgresWakeNotifier.Shared(source).Notifier.ScheduleNotify(poolKernel.PoolName);
            }

            return plainOutcome;
        }

        var outcome = await poolKernel.StartCarriedRunAsync(tenant, run, operationKey, transition, carrier, cancellationToken);
        if (!outcome.Inserted)
        {
            return outcome;
        }

        if (!poolKernel.SubmitOnly)
        {
            poolKernel.WakeCarrierIntake();
            return outcome;
        }

        if (this.dataSource is { } remoteSource)
        {
            NotifyRemoteQueuedCarrierStart(remoteSource, poolKernel.PoolName);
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
        WorkflowWorkClass? workClass = null) =>
        this.TryCarrierFor(target, tenant, run, next, inheritedEffectId, continuation, firstGrantDelay, workClass).Match(
            static intent => intent,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });

    internal WorkflowCodeOutcome<CarrierIntent?> TryCarrierFor(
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
            return WorkflowCodeOutcome<CarrierIntent?>.Succeeded(null);
        }

        var limits = target.ConfiguredAllocationLimits;
        DateTimeOffset now = this.DatabaseNow;
        TimeSpan window = next.AdmissionDeadline - now;
        if (window <= TimeSpan.Zero)
        {
            window = this.leaseDuration;
        }

        if (limits.MaximumAdmissionWindow is { } longest && longest < window)
        {
            window = longest;
        }

        return dispatchRoutes.TryPinKernelSelection(next, inheritedEffectId).Match(
            (Routes: dispatchRoutes, Tenant: tenant, Run: run, Next: next, Target: target, Limits: limits, Continuation: continuation, WorkClass: workClass, Now: now, Window: window, FirstGrantDelay: firstGrantDelay),
            static (ctx, pinned) =>
            {
                var request = CarrierRequest(
                    ctx.Routes,
                    ctx.Tenant,
                    ctx.Run,
                    ctx.Next,
                    ctx.Target.PoolName,
                    ctx.Limits,
                    ctx.Continuation,
                    pinned,
                    ctx.WorkClass);
                TimeSpan? pinnedDelay = ComputePinnedGrantDelay(request.FirstGrantAfter, ctx.Now);
                TimeSpan? grantDelay = CombineGrantDelays(ctx.FirstGrantDelay, pinnedDelay);
                var route = ctx.Routes.Find(ctx.Run.GraphDigest, ctx.Next.Job);
                var effectivePending = route is { } foundRoute
                    ? ctx.Target.ConfiguredPendingLimits with
                    {
                        RoutePerTenant = foundRoute.Pending.RoutePerTenant ?? ctx.Target.ConfiguredPendingLimits.RoutePerTenant,
                        ClassWatermarks = foundRoute.Pending.ClassWatermarks ?? ctx.Target.ConfiguredPendingLimits.ClassWatermarks,
                        TenantClassWatermarks = foundRoute.Pending.TenantClassWatermarks ?? ctx.Target.ConfiguredPendingLimits.TenantClassWatermarks,
                    }
                    : ctx.Target.ConfiguredPendingLimits;
                return WorkflowCodeOutcome<CarrierIntent?>.Succeeded(CarrierIntent.For(
                    request,
                    effectivePending,
                    ctx.Limits,
                    ctx.Window,
                    grantDelay,
                    route?.Priority ?? 0));
            },
            static (_, failure) => WorkflowCodeOutcome<CarrierIntent?>.Failed(failure));
    }

    private static TimeSpan? ComputePinnedGrantDelay(DateTimeOffset? firstGrantAfter, DateTimeOffset databaseNow)
    {
        if (firstGrantAfter is not { } firstGrant)
        {
            return null;
        }

        return firstGrant > databaseNow ? firstGrant - databaseNow : TimeSpan.Zero;
    }

    private static TimeSpan? CombineGrantDelays(TimeSpan? firstGrantDelay, TimeSpan? pinnedDelay)
    {
        if (firstGrantDelay is not { Ticks: > 0 } least)
        {
            return pinnedDelay;
        }

        return pinnedDelay is { } pinned && pinned > least ? pinned : least;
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

        JsonElement input = DetachedJson.ParseElement(inputBytes.Span);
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

        JsonElement input = DetachedJson.ParseElement(inputBytes.Span);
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

        _ = poolKernel.Generation.Run((poolKernel, stoppingToken), static (state, _) =>
            state.poolKernel.Host.SweepPoolAsync(state.poolKernel.PoolName, reclaimExpired: true, state.stoppingToken));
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

        if (!this.carriedAddresses.TryGetValue(grant.WorkId, out var carriedEntry))
        {
            return;
        }

        _ = await poolKernel.ReleaseCarriersAsync(
            [(carriedEntry.Address, new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(grant.WorkId), WorkflowKernel.LeaseId.From(lease.LeaseId)))]);
        poolKernel.MarkCarrierHint();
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
        if (snapshot.Length == 0 || this.dataSource is not { } source)
        {
            return;
        }

        try
        {
            await this.RenewActiveLeasesBatchAsync(snapshot, source, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            LogKernelLeaseRenewalFailure(logger, error);
        }
    }

    private async Task RenewActiveLeasesBatchAsync(
        ActiveKernelLease[] snapshot,
        NpgsqlDataSource source,
        CancellationToken cancellationToken)
    {
        int count = snapshot.Length;
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var workIds = new Guid[count];
        var leaseIds = new Guid[count];
        List<SupervisedClaim>? carriers = null;

        for (int i = 0; i < count; i++)
        {
            var item = snapshot[i];
            tenants[i] = item.Tenant;
            wfNames[i] = item.WorkflowName;
            wfVers[i] = item.WorkflowVersion;
            scopes[i] = item.Scope;
            workIds[i] = item.WorkId;
            leaseIds[i] = item.LeaseId;
            if (this.carriedAddresses.TryGetValue(workIds[i], out var carriedEntry))
            {
                (carriers ??= []).Add(new SupervisedClaim(carriedEntry.Address, workIds[i], leaseIds[i]));
            }
        }

        var renewed = await EmbeddedWorkflowKernelStore.RenewKernelLeasesAsync(
            source, tenants, wfNames, wfVers, scopes, workIds, leaseIds, this.leaseDuration, cancellationToken);
        if (carriers is not null)
        {
            renewed.UnionWith(await PostgresAllocator.RenewLeaseBatchAsync(source, carriers, this.leaseDuration, cancellationToken));
        }

        for (int i = 0; i < count; i++)
        {
            this.CancelLostLeaseIfUnchanged(snapshot[i], leaseIds[i], renewed);
        }
    }

    private void CancelLostLeaseIfUnchanged(ActiveKernelLease item, Guid expectedLeaseId, HashSet<Guid> renewed)
    {
        if (renewed.Contains(item.WorkId) ||
            item.InTransition ||
            item.LeaseId != expectedLeaseId ||
            !this.activeLeases.TryGetValue(item.WorkId, out var current) ||
            !ReferenceEquals(current, item) ||
            current.InTransition ||
            current.LeaseId != expectedLeaseId)
        {
            return;
        }

        item.Cancel();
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

    internal sealed class EmbeddedPoolKernel : WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>, IAsyncDisposable
    {
        private static readonly object LocalSlotToken = new();
        private static readonly TimerCallback WakeTimerCallback = static state =>
        {
            if (state is EmbeddedPoolKernel kernel)
            {
                kernel.OnWakeTimerFired();
            }
        };

        private readonly ConcurrentDictionary<NpgsqlConnection, WorkflowConnectionScope> activeBatchScopes = new(ReferenceEqualityComparer.Instance);
        private readonly EmbeddedWorkflowKernelService host;
        private readonly KernelGeneration generation;
        private readonly NpgsqlDataSource dataSource;
        private readonly string pool;
        private readonly string serviceSchema;
        private readonly TimeSpan stepLeaseDuration;
        private readonly WorkflowPendingLimits pendingLimits;
        private readonly AllocationLimits allocationLimits;
        private readonly EmbeddedPoolWorkerBridge workerPool;
        private readonly GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?> retryRotationLane;
        private readonly GroupCommitLane<ParkRetryBackoffRequest, DateTimeOffset?> retryBackoffParkLane;
        private readonly GroupCommitLane<SignalIngressBatchItem, WaitInputResult> signalIngressLane;
        private readonly GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult> waitInputProposalLane;
        private readonly GroupCommitLane<WaitRegistration, WaitRegistrationResult> waitRegistrationLane;
        private readonly GroupCommitLane<ChildrenStart, ChildrenStartResult> childrenStartLane;
        private readonly GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult> parallelArmFoldLane;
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
            this.ReportSweepFailure = this.OnSweepFailure;
            this.generation = generation;
            this.dataSource = dataSource;
            this.pool = pool;
            this.serviceSchema = serviceSchema;
            this.stepLeaseDuration = stepLeaseDuration;
            this.pendingLimits = pendingLimits;
            this.allocationLimits = allocationLimits;
            this.SlotTracker = slotTracker;
            this.workerPool = new EmbeddedPoolWorkerBridge(this, host, slotTracker, LocalSlotToken);
            this.retryRotationLane = this.CreateRetryRotationLane();
            this.retryBackoffParkLane = this.CreateRetryBackoffParkLane();
            this.signalIngressLane = this.CreateSignalIngressLane();
            this.waitInputProposalLane = this.CreateWaitInputProposalLane();
            this.waitRegistrationLane = this.CreateWaitRegistrationLane();
            this.childrenStartLane = this.CreateChildrenStartLane();
            this.parallelArmFoldLane = this.CreateParallelArmFoldLane();
            this.QueueDeniedStarts = true;
            this.CarrierPoolCeiling = poolCeiling;
            this.Supervised = supervised;
            this.SubmitOnly = submitOnly;
            this.hasQueuedCarrierStarts = !submitOnly && (poolCeiling > 0 || supervised);
            if (this.hasQueuedCarrierStarts)
            {
                this.observedQueuedCarrierWakeEpoch = PostgresWakeNotifier.Shared(dataSource).Notifier.ReadEpoch(QueuedCarrierWakeKey(pool));
            }
        }

        protected override GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?> RetryRotationLane => this.retryRotationLane;

        protected override GroupCommitLane<ParkRetryBackoffRequest, DateTimeOffset?> RetryBackoffParkLane => this.retryBackoffParkLane;

        protected override GroupCommitLane<SignalIngressBatchItem, WaitInputResult> SignalIngressLane => this.signalIngressLane;

        protected override GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult> WaitInputProposalLane => this.waitInputProposalLane;

        protected override GroupCommitLane<WaitRegistration, WaitRegistrationResult> WaitRegistrationLane => this.waitRegistrationLane;

        protected override GroupCommitLane<ChildrenStart, ChildrenStartResult> ChildrenStartLane => this.childrenStartLane;

        protected override GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult> ParallelArmFoldLane => this.parallelArmFoldLane;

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

            long current = PostgresWakeNotifier.Shared(this.dataSource).Notifier.ReadEpoch(QueuedCarrierWakeKey(this.pool));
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
                PostgresWakeNotifier.Shared(this.dataSource).Notifier.ScheduleNotify(this.pool);
            }

            long targetTicks = wakeAtUtc.UtcTicks;
            lock (this.wakeTimerGate)
            {
                this.UpdateArmedWakeTimerUnderLock(wakeAtUtc, targetTicks);
            }
        }

        private void UpdateArmedWakeTimerUnderLock(DateTimeOffset wakeAtUtc, long targetTicks)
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
                    WakeTimerCallback,
                    this,
                    due,
                    Timeout.InfiniteTimeSpan);
                return;
            }

            this.wakeTimer.Change(due, Timeout.InfiniteTimeSpan);
        }

        internal Action<Exception> ReportSweepFailure { get; }

        private void OnSweepFailure(Exception error) => this.host.ReportPoolSweepFailure(this.pool, error);

        public async ValueTask DisposeAsync()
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

            await this.retryRotationLane.DisposeAsync();
            await this.retryBackoffParkLane.DisposeAsync();
            await this.signalIngressLane.DisposeAsync();
            await this.waitInputProposalLane.DisposeAsync();
            await this.waitRegistrationLane.DisposeAsync();
            await this.childrenStartLane.DisposeAsync();
            await this.parallelArmFoldLane.DisposeAsync();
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

        protected override async ValueTask<(NpgsqlConnection Connection, bool Rented)> OpenWorkflowBatchConnectionAsync() =>
            this.TrackBatchConnectionScope(await WorkflowConnectionScope.OpenAsync(this.dataSource, CancellationToken.None));

        private (NpgsqlConnection Connection, bool Rented) TrackBatchConnectionScope(WorkflowConnectionScope scope)
        {
            var conn = scope.Connection;
            this.activeBatchScopes[conn] = scope;
            return (conn, false);
        }

        protected override ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted)
        {
            _ = rented;
            _ = faulted;
            return this.activeBatchScopes.TryRemove(connection, out var scope)
                ? scope.DisposeAsync()
                : connection.DisposeAsync();
        }

        internal bool TryDispatchClaimedStep(AllocatedWorkGrant grant)
        {
            if (this.SlotTracker.TryReserve(1) != 1)
            {
                return false;
            }

            return this.workerPool.TryDispatchReservedDirectGrant(LocalSlotToken, grant);
        }

        /// <summary>The caller keeps its reservation on rejection and releases it with its plan.</summary>
        internal bool DispatchWithAlreadyReservedSlot(AllocatedWorkGrant grant) =>
            this.workerPool.TryStartWithCallerSlot(LocalSlotToken, grant);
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
            if (directRunToken is null && !fromDispatcherWorker)
            {
                return;
            }

            slotTracker.Release(1);
            Interlocked.Increment(ref this.completedCount);
        }

        public void RecordFusedCompletions(long count) =>
            Interlocked.Add(ref this.completedCount, count);

        public bool TryDispatchReservedDirectGrant(object runToken, AllocatedWorkGrant grant)
        {
            if (this.TryStartWithCallerSlot(runToken, grant))
            {
                return true;
            }

            slotTracker.Release(1);
            return false;
        }

        internal bool TryStartWithCallerSlot(object runToken, AllocatedWorkGrant grant)
        {
            if (kernel.SubmitOnly)
            {
                return false;
            }

            grant.DirectSingleSlotRunToken = runToken;
            return kernel.Generation.TryStartGrant(host, kernel, grant);
        }

        public Task StartAndClaimOverflowAsync(
            IReadOnlyList<AllocationRequest> dispatches,
            WorkflowPendingLimits pendingLimits,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("Embedded workflow kernel queues denied starts in bifrost_server.workflow_queue.");
    }

    private void ReportPoolSweepFailure(string pool, Exception failure) => LogKernelSweepFailure(logger, pool, failure);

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
    internal sealed class KernelGeneration : IAsyncDisposable
    {
        private readonly ConcurrentDictionary<string, EmbeddedPoolKernel> pools;
        private readonly Lock gate = new();
        private readonly TrackedLoopOwner detached = new();
        private readonly TrackedLoopOwner grants = new();
        private NpgsqlDataSource? enrolled;
        private KernelRecoveryFence? fence;
        private TaskCompletionSource? stopping;

        /// <summary>Gets the source that the stop of this generation cancels.</summary>
        internal CancellationTokenSource Cancellation { get; } = new();

        /// <summary>Gets the token of this generation. It stays readable after the generation is disposed.</summary>
        internal CancellationToken Token { get; }

        internal KernelGeneration(ConcurrentDictionary<string, EmbeddedPoolKernel>? pools = null)
        {
            this.pools = pools ?? new(StringComparer.Ordinal);
            this.Token = this.Cancellation.Token;
        }

        internal int DetachedCount => this.detached.ActiveLoopCount;

        internal bool HasGrants => this.grants.ActiveLoopCount != 0;

        internal void Enroll(NpgsqlDataSource source, KernelRecoveryFence recovery)
        {
            KernelRecoveryFence.Enroll(source, recovery);
            this.enrolled = source;
            this.fence = recovery;
        }

        internal void Register(EmbeddedPoolKernel pool)
        {
            if (!this.pools.TryAdd(pool.PoolName, pool))
            {
                throw new InvalidOperationException($"The kernel pool '{pool.PoolName}' already has an owner.");
            }
        }

        /// <summary>Tells whether this generation runs and is the generation of the host.</summary>
        internal bool IsCurrentOf(EmbeddedWorkflowKernelService host) =>
            !this.Token.IsCancellationRequested && ReferenceEquals(host.CurrentGeneration, this);

        /// <summary>The slot is reserved before the inline handler can start. A stopped generation declines it.</summary>
        internal bool TryStartGrant(EmbeddedWorkflowKernelService host, EmbeddedPoolKernel pool, AllocatedWorkGrant grant) =>
            this.grants.TryStartInline((host, pool, grant, this.Token),
                static state => state.host.RunKernelGrantAsync(state.pool, state.grant, state.Token), this.Token);

        internal async Task WaitForGrantsAsync()
        {
            try
            {
                await this.grants.DrainAsync();
            }
            catch (OperationCanceledException) when (this.Token.IsCancellationRequested)
            {
            }
        }

        /// <summary>Registers a server operation whose cancellation is controlled by the host.</summary>
        internal bool Run(Func<Task> work) => this.Run(work, static (start, _) => start());

        /// <summary>Registers a sweep before releasing the shutdown gate.</summary>
        internal bool Run<TState>(TState state, Func<TState, CancellationToken, Task> work)
        {
            lock (this.gate)
            {
                if (this.stopping is not null || this.Token.IsCancellationRequested)
                {
                    return false;
                }

                _ = this.detached.StartLoop((state, work, this.Token), static (request, _) =>
                    ObserveDetachedAsync(request.work(request.state, request.Token)));
                return true;
            }
        }

        /// <summary>Keeps a lane drain or a busy retry until its work and any descendants finish.</summary>
        internal void Track(Task task)
        {
            if (!task.IsCompletedSuccessfully)
            {
                this.detached.TrackPending(ObserveDetachedAsync(task));
            }
        }

        private static async Task ObserveDetachedAsync(Task task)
        {
            try
            {
                await task.WaitAsync(CancellationToken.None);
            }
            catch (Exception error) when (error is OperationCanceledException or AggregateException or InvalidOperationException or NpgsqlException)
            {
            }
        }

        internal Task DrainAsync() => Volatile.Read(ref this.stopping)?.Task ?? this.detached.DrainAsync();

        public ValueTask DisposeAsync() => new(this.BeginStop());

        /// <summary>Close admission and join the same drain for every caller, including a reentrant stop.</summary>
        internal Task BeginStop()
        {
            lock (this.gate)
            {
                return TrackedLoopOwner.StopOnceAsync(ref this.stopping, this, static run => run.StopAsync());
            }
        }

        private async Task StopAsync()
        {
            using var source = this.Cancellation;
            using var registration = new Enrollment(this);
            await using var pools = new PoolLifetime(this.pools);
            await using var sweeps = this.detached;
            await using var executions = this.grants;
            await source.CancelAsync();
            await this.WaitForGrantsAsync();
            await this.detached.DrainAsync();
        }

        /// <summary>Withdraw the fence even when a timer fails to close during startup rollback.</summary>
        [ResourcePrimitive]
        private readonly struct Enrollment(KernelGeneration run) : IDisposable
        {
            public void Dispose()
            {
                if (run.enrolled is { } source && run.fence is { } recovery)
                {
                    KernelRecoveryFence.Withdraw(source, recovery);
                }
            }
        }

        /// <summary>Stop pool timers after the handlers, sweeps and their retries have settled.</summary>
        [ResourcePrimitive]
        private readonly struct PoolLifetime(ConcurrentDictionary<string, EmbeddedPoolKernel> pools) : IAsyncDisposable
        {
            public ValueTask DisposeAsync()
            {
                var owners = pools.Values;
                pools.Clear();
                return new ValueTask(TrackedLoopOwner.DisposeAllAsync(owners));
            }
        }
    }
}

/// <summary>
/// Makes the embedded host plan on its own clock instead of the database clock. The product never registers it: a test
/// registers it to run the broken control of the clock-skew case of U-16, which must fail.
/// </summary>
internal sealed class HostClockPlanInstant;
