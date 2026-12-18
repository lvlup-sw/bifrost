// =============================================================================
// <copyright file="EmbeddedWorkflowKernelService.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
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
    bool HasCompensations = false);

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
    private const string SeedPoolSql = """
        WITH upserted AS (
            INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ($1, $2, $3, NULLIF($4, ''))
            ON CONFLICT (pool) DO UPDATE
            SET workflow_capacity = EXCLUDED.workflow_capacity,
                workflow_tenant_capacity = EXCLUDED.workflow_tenant_capacity,
                virtual_policy = EXCLUDED.virtual_policy
            WHERE bifrost_allocation.pool.workflow_capacity IS NULL
               OR (bifrost_allocation.pool.active_count = 0
                   AND bifrost_allocation.pool.relaxed_version = 0
                   AND coalesce(bifrost_allocation.pool.fairness_pending, 0) = 0
                   AND coalesce(bifrost_allocation.pool.fairness_concurrency, 0) = 0
                   AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.open_work WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_slot WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue WHERE pool = $1))
            RETURNING workflow_capacity,
                      workflow_tenant_capacity,
                      COALESCE(virtual_policy, '') AS virtual_policy,
                      relaxed_version::integer AS relaxed_version,
                      coalesce(fairness_pending, 0)::integer AS fairness_pending,
                      coalesce(fairness_concurrency, 0)::integer AS fairness_concurrency
        )
        SELECT u.workflow_capacity,
               u.workflow_tenant_capacity,
               u.virtual_policy,
               u.relaxed_version,
               u.fairness_pending,
               u.fairness_concurrency
        FROM upserted AS u
        UNION ALL
        SELECT p.workflow_capacity,
               p.workflow_tenant_capacity,
               COALESCE(p.virtual_policy, ''),
               p.relaxed_version::integer,
               coalesce(p.fairness_pending, 0)::integer,
               coalesce(p.fairness_concurrency, 0)::integer
        FROM bifrost_allocation.pool AS p
        WHERE p.pool = $1
          AND NOT EXISTS (SELECT 1 FROM upserted)
        """;

    private const string RenewKernelLeasesSql = """
        WITH input AS (
            SELECT tenant, wf_name, wf_ver, scope, work_id, lease_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id)
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_expires_at = clock_timestamp() + $7
        FROM input AS inp
        WHERE wr.tenant = inp.tenant
          AND wr.workflow_name = inp.wf_name
          AND wr.workflow_version = inp.wf_ver
          AND wr.scope = inp.scope
          AND wr.status = 'Running'
          AND wr.active_work_id = inp.work_id
          AND wr.lease_id = inp.lease_id
          AND wr.lease_expires_at > clock_timestamp()
          AND EXISTS (
              SELECT 1
              FROM bifrost_allocation.generation AS g
              WHERE g.tenant = wr.tenant
                AND g.scope = wr.scope
                AND g.generation = wr.generation)
        RETURNING wr.active_work_id
        """;

    private const string ExpireOwnedKernelLeasesSql = """
        WITH input AS (
            SELECT tenant, wf_name, wf_ver, scope, work_id, lease_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id)
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_expires_at = clock_timestamp() - interval '1 millisecond'
        FROM input AS inp
        WHERE wr.tenant = inp.tenant
          AND wr.workflow_name = inp.wf_name
          AND wr.workflow_version = inp.wf_ver
          AND wr.scope = inp.scope
          AND wr.status = 'Running'
          AND wr.active_work_id = inp.work_id
          AND wr.lease_id = inp.lease_id
        """;

    private const string IsRunClosedOrSupersededSql = """
        SELECT NOT EXISTS (
            SELECT 1
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = $1
              AND g.scope = $2
              AND g.generation = $3)
        OR NOT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = $4
              AND wr.workflow_version = $5
              AND wr.scope = $2
              AND wr.generation = $3
              AND wr.status IN ('Running', 'Waiting', 'Paused'))
        """;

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
    private TimeSpan leaseDuration = TimeSpan.FromSeconds(30);
    private TimeSpan executionTimeout = TimeSpan.FromMinutes(5);
    private volatile bool isReady;

    internal bool IsReady => this.isReady && this.drain is not { IsAccepting: false };

    internal TimeProvider Clock => clock;

    internal string? FallbackPoolName => this.controlPoolName ?? this.poolKernels.Keys.FirstOrDefault();

    internal EmbeddedWorkflowKernelStore.KernelEmissionContext CreateEmissionContext(
        Func<string, ValueTask>? observeWrite = null) =>
        new(
            rootServices.GetService<DurableTerminalMessages>(),
            rootServices.GetService<WorkflowHistoryRecorder>() is not null,
            observeWrite,
            ex => LogKernelSweepFailure(logger, "outbox-flush", ex));

    private bool HasEmittingTerminalEnd(string? activationId, string workflowName, int workflowVersion, string? endNode) =>
        endNode is not null &&
        this.activations?.Find(activationId ?? string.Empty) is { } act &&
        act.FindWorkflow(new VersionedKey(workflowName, workflowVersion)) is { } tbl &&
        tbl.Nodes.TryGetValue(endNode, out var endDef) &&
        endDef.Emit is not null;

    internal void CancelActiveLease(Guid workId)
    {
        if (this.activeLeases.TryGetValue(workId, out var lease))
        {
            lease.Cancel();
        }
    }

    internal void TriggerTimedPoolSweep(string pool)
    {
        if (!this.isReady)
        {
            return;
        }

        var token = this.executionCts?.Token ?? CancellationToken.None;
        if (!token.IsCancellationRequested)
        {
            _ = Task.Run(() => this.SweepPoolAsync(pool, reclaimExpired: false, token, checkTimedHorizon: true), CancellationToken.None);
        }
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
        this.executionCts = new CancellationTokenSource();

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

            if (!await TrySeedKernelPoolAsync(conn, pool, pendingLimits, allocLimits, cancellationToken))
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
                resolvedDataSource,
                pool,
                serviceSchema,
                this.leaseDuration,
                pendingLimits,
                allocLimits,
                slotTracker);
            poolKernel.RegisterPool(pool, pendingLimits, allocLimits);
            this.poolKernels[pool] = poolKernel;
        }

        if (this.coordinatorRoles.Length > 0 || !this.poolKernels.IsEmpty)
        {
            string ctrlPool = $"__kernel_ctrl:{serviceSchema}";
            int ctrlCap = Math.Max(128, configuredMaxInFlight);
            var ctrlPending = new WorkflowPendingLimits { Pool = 65_536, PerTenant = 65_536 };
            var ctrlLimits = new AllocationLimits { Pool = ctrlCap, PerTenant = ctrlCap };
            if (await TrySeedKernelPoolAsync(conn, ctrlPool, ctrlPending, ctrlLimits, cancellationToken))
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
                    resolvedDataSource,
                    ctrlPool,
                    serviceSchema,
                    this.leaseDuration,
                    ctrlPending,
                    ctrlLimits,
                    ctrlTracker);
                ctrlKernel.RegisterPool(ctrlPool, ctrlPending, ctrlLimits);
                this.poolKernels[ctrlPool] = ctrlKernel;
                this.controlPoolName = ctrlPool;
            }
        }

        this.isReady = !this.poolKernels.IsEmpty;
    }

    private static async ValueTask<bool> TrySeedKernelPoolAsync(
        NpgsqlConnection conn,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocLimits,
        CancellationToken cancellationToken)
    {
        string expectedPolicy = allocLimits.OrderingIdentity ?? string.Empty;
        await using var seedCmd = new NpgsqlCommand(SeedPoolSql, conn);
        seedCmd.Parameters.AddWithValue(pool);
        seedCmd.Parameters.AddWithValue(pendingLimits.Pool);
        seedCmd.Parameters.AddWithValue(pendingLimits.PerTenant);
        seedCmd.Parameters.AddWithValue(expectedPolicy);
        await using var seedReader = await seedCmd.ExecuteReaderAsync(cancellationToken);
        if (!await seedReader.ReadAsync(cancellationToken))
        {
            return false;
        }

        int? actualCap = await seedReader.IsDBNullAsync(0, cancellationToken) ? null : seedReader.GetInt32(0);
        int? actualTenantCap = await seedReader.IsDBNullAsync(1, cancellationToken) ? null : seedReader.GetInt32(1);
        string actualPolicy = seedReader.GetString(2);
        int relaxedVersion = seedReader.GetInt32(3);
        int fairnessPending = seedReader.GetInt32(4);
        int fairnessConcurrency = seedReader.GetInt32(5);
        return actualCap == pendingLimits.Pool &&
            actualTenantCap == pendingLimits.PerTenant &&
            string.Equals(actualPolicy, expectedPolicy, StringComparison.Ordinal) &&
            relaxedVersion == 0 &&
            fairnessPending == 0 &&
            fairnessConcurrency == 0;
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
    }

    public async Task StoppedAsync(CancellationToken cancellationToken)
    {
        foreach (var poolKernel in this.poolKernels.Values)
        {
            await poolKernel.DisposeTimersAsync();
        }

        this.executionCts?.Dispose();
        this.executionCts = null;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!this.isReady || this.dataSource is null)
        {
            return;
        }

        await this.SweepAllPoolsAsync(reclaimExpired: true, stoppingToken);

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
        return this.eligibilityCache.GetOrAdd(
            (activation.Manifest.Identity, workflowKey),
            key => this.ComputeGraphEligibility(activation, key.Workflow, []));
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
                    return new KernelGraphEligibility(true, ctrlKernel.PoolName, ctrlKernel.ConfiguredPendingLimits, ctrlKernel.ConfiguredAllocationLimits, hasCompensations);
                }

                var firstKernel = this.poolKernels.Values.FirstOrDefault();
                return firstKernel is null
                    ? ineligible
                    : new KernelGraphEligibility(true, firstKernel.PoolName, firstKernel.ConfiguredPendingLimits, firstKernel.ConfiguredAllocationLimits, hasCompensations);
            }

            return new KernelGraphEligibility(true, primaryPool, primaryPending, primaryLimits!.Value, hasCompensations);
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

        if (this.isReady)
        {
            var token = this.executionCts?.Token ?? CancellationToken.None;
            _ = Task.Run(() => this.SweepAllPoolsAsync(reclaimExpired: false, token), CancellationToken.None);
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
                        qStep.Grant.ResidentPayload = hydrated;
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

            for (int i = 0; i < dueWaits.Count; i++)
            {
                var due = dueWaits[i];
                if (due.QueueKind == WorkflowKernel.QueueKindSignalTimeout)
                {
                    await this.ExpireDueKernelSignalAsync(due, cancellationToken);
                    continue;
                }

                if (due.QueueKind == WorkflowKernel.QueueKindApprovalTimeout)
                {
                    await this.ExpireDueKernelApprovalAsync(due, cancellationToken);
                    continue;
                }

                var transition = DurableCoordinator.PlanEmbeddedKernelSleepWake(
                    this.activations!,
                    this.routes,
                    due,
                    clock.GetUtcNow());
                if (transition is null)
                {
                    continue;
                }

                if (transition.HasDispatch && transition.NextNode is not null)
                {
                    var targetKernel = transition.TargetPool is { } tp && this.TryGetPoolKernel(tp, out var tk)
                        ? tk
                        : poolKernel;
                    bool reservedSlot = targetKernel.SlotTracker.TryReserve(1) == 1;
                    Guid workId = Guid.CreateVersion7();
                    Guid leaseId = Guid.CreateVersion7();
                    Guid effectId = Guid.CreateVersion7();
                    string effectScope = effectId.ToString("N");
                    Guid invocationId = transition.PreparedInvocationId ?? Guid.CreateVersion7();
                    bool dispatchedNow = false;
                    try
                    {
                        var outcome = await targetKernel.AdvanceWaitingRunAsync(
                            due.Tenant,
                            due.Run,
                            due.Revision,
                            transition.Status,
                            transition.NextNode,
                            effectScope,
                            transition.StateJson,
                            transition.LoopsJson,
                            transition.StagedJson,
                            targetKernel.PoolName,
                            invocationId,
                            wakeAtUtc: null,
                            canDirect: true,
                            allowDirectLease: reservedSlot,
                            workId,
                            leaseId,
                            targetKernel.ConfiguredPendingLimits,
                            targetKernel.ConfiguredAllocationLimits,
                            cancellationToken);
                        if (outcome.Applied && outcome.Admitted && reservedSlot && outcome.TakenAt is { } takenAt && outcome.ExpiresAt is { } expiresAt)
                        {
                            var payload = transition.CreatePayload(due.Run, due.Revision + 1, invocationId, effectId, effectScope);
                            var lease = new AllocationLease(workId, leaseId, expiresAt, string.Empty);
                            var grant = new AllocatedWorkGrant(due.Tenant, invocationId, workId, takenAt, lease)
                            {
                                ResidentPayload = payload,
                                KernelLease = true,
                            };
                            dispatchedNow = targetKernel.DispatchWithAlreadyReservedSlot(grant);
                        }
                        else if (outcome.Applied && !outcome.Admitted && !ReferenceEquals(targetKernel, poolKernel))
                        {
                            this.TriggerTimedPoolSweep(targetKernel.PoolName);
                        }
                    }
                    finally
                    {
                        if (reservedSlot && !dispatchedNow)
                        {
                            targetKernel.SlotTracker.Release(1);
                        }
                    }

                    continue;
                }

                if (transition.WaitKind is KernelWaitKind.Signal or KernelWaitKind.Approval or KernelWaitKind.Subworkflow or KernelWaitKind.Fork && transition.NextNode is not null)
                {
                    _ = await this.TryEnterKernelSignalOrApprovalAsync(
                        poolKernel,
                        due.Tenant,
                        due.Run,
                        due.Revision,
                        Guid.Empty,
                        Guid.Empty,
                        due.RunOriginJson,
                        transition,
                        cancellationToken);
                    continue;
                }

                if (transition.WakeAtUtc is { } nextWakeAt && transition.NextNode is not null)
                {
                    Guid nextSleepCursorId = transition.PreparedInvocationId ?? Guid.CreateVersion7();
                    string nextEffectScope = Guid.CreateVersion7().ToString("N");
                    _ = await poolKernel.AdvanceWaitingRunAsync(
                        due.Tenant,
                        due.Run,
                        due.Revision,
                        "Waiting",
                        transition.NextNode,
                        nextEffectScope,
                        transition.StateJson,
                        transition.LoopsJson,
                        transition.StagedJson,
                        poolKernel.PoolName,
                        nextSleepCursorId,
                        nextWakeAt,
                        canDirect: false,
                        allowDirectLease: false,
                        Guid.Empty,
                        Guid.Empty,
                        poolKernel.ConfiguredPendingLimits,
                        poolKernel.ConfiguredAllocationLimits,
                        cancellationToken);
                    continue;
                }

                if (this.HasEmittingTerminalEnd(due.Run.DeploymentId, due.Run.WorkflowName, due.Run.WorkflowVersion, transition.TerminalEndNode))
                {
                    _ = await this.TryEnterKernelSignalOrApprovalAsync(
                        poolKernel,
                        due.Tenant,
                        due.Run,
                        due.Revision,
                        Guid.Empty,
                        Guid.Empty,
                        due.RunOriginJson,
                        transition,
                        cancellationToken);
                    continue;
                }

                var settledOutcome = await poolKernel.AdvanceWaitingRunAsync(
                    due.Tenant,
                    due.Run,
                    due.Revision,
                    transition.Status,
                    nextNode: null,
                    effectScope: null,
                    transition.StateJson,
                    transition.LoopsJson,
                    stagedJson: null,
                    poolKernel.PoolName,
                    Guid.Empty,
                    wakeAtUtc: null,
                    canDirect: false,
                    allowDirectLease: false,
                    Guid.Empty,
                    Guid.Empty,
                    poolKernel.ConfiguredPendingLimits,
                    poolKernel.ConfiguredAllocationLimits,
                    cancellationToken);
                if (settledOutcome.Applied &&
                    this.dataSource is not null &&
                    this.documentStore is not null &&
                    this.activations is not null &&
                    EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(due.Run.Scope))
                {
                    await EmbeddedWorkflowKernelStore.OnKernelChildOrForkArmSettledAsync(
                        this,
                        this.dataSource,
                        this.documentStore.Options.DatabaseSchemaName,
                        poolKernel.PoolName,
                        due.Tenant,
                        due.Run,
                        transition.Status,
                        transition.StateJson,
                        this.activations,
                        this.routes,
                        clock.GetUtcNow(),
                        cancellationToken);
                }
            }

            if (dueWaits.Count < 64)
            {
                break;
            }
        }
    }

    private async Task ExpireDueKernelSignalAsync(WorkflowKernel.DueSleepCursor due, CancellationToken cancellationToken)
    {
        var transactions = rootServices.GetService<WorkflowTransactions>();
        if (transactions is null || this.activations is null)
        {
            return;
        }

        var runIdentity = new WorkflowRunIdentity(
            due.Tenant,
            due.Run.Scope,
            due.Run.Generation,
            new VersionedKey(due.Run.WorkflowName, due.Run.WorkflowVersion),
            due.Run.GraphDigest)
        {
            ActivationId = due.Run.DeploymentId,
        };
        _ = await EmbeddedWorkflowKernelStore.TryExpireKernelSignalAsync(
            transactions,
            this.activations,
            this.routes,
            runIdentity,
            due.CursorId,
            expectedWakeToken: null,
            cancellationToken);
    }

    private async Task ExpireDueKernelApprovalAsync(WorkflowKernel.DueSleepCursor due, CancellationToken cancellationToken)
    {
        var transactions = rootServices.GetService<WorkflowTransactions>();
        if (transactions is null || this.activations is null)
        {
            return;
        }

        var runIdentity = new WorkflowRunIdentity(
            due.Tenant,
            due.Run.Scope,
            due.Run.Generation,
            new VersionedKey(due.Run.WorkflowName, due.Run.WorkflowVersion),
            due.Run.GraphDigest)
        {
            ActivationId = due.Run.DeploymentId,
        };
        _ = await EmbeddedWorkflowKernelStore.TryResolveKernelApprovalAsync(
            transactions,
            this.activations,
            this.routes,
            runIdentity,
            due.CursorId,
            DurableApprovalOutcome.TimedOut,
            decision: null,
            wakeToken: null,
            cancellationToken);
    }

    private async Task<bool> TryEnterKernelSignalOrApprovalAsync(
        EmbeddedPoolKernel poolKernel,
        string tenant,
        WorkflowKernel.Run kernelRun,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken,
        int settledAttempt = 0,
        Guid? observeInvocationId = null,
        EmbeddedKernelStepPayload? compensable = null)
    {
        if (this.dataSource is null || this.documentStore is null || this.activations is null)
        {
            return false;
        }

        var observer = observeInvocationId.HasValue ? rootServices.GetService<ITransactionObserver>() : null;
        string? invocationHex = observeInvocationId?.ToString("N");
        if (observer is not null && invocationHex is not null)
        {
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeBegin, invocationHex),
                cancellationToken);
        }

        var emissionCtx = this.CreateEmissionContext(
            observer is null || invocationHex is null
                ? null
                : write => observer.ReachAsync(
                    new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocationHex, write),
                    cancellationToken));

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        if (compensable is not null)
        {
            await EmbeddedWorkflowKernelStore.RecordKernelCompensableVisitSuccessInTxAsync(
                conn, tx, this.documentStore.Options.DatabaseSchemaName, new ScopedCompensationEvidenceProvider(rootServices),
                compensable.RunIdentity, compensable.Intent.Node, compensable.Intent.InvocationId, sourceWorkId,
                compensable.EffectId, cancellationToken);
            await using var fence = new NpgsqlCommand(
                """
                SELECT 1 FROM bifrost_server.workflow_run
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                  AND generation = $5 AND revision = $6 AND active_work_id = $7 AND lease_id = $8
                  AND status = 'Running' AND lease_expires_at > clock_timestamp()
                FOR NO KEY UPDATE
                """,
                conn,
                tx);
            fence.Parameters.AddWithValue(tenant);
            fence.Parameters.AddWithValue(kernelRun.WorkflowName);
            fence.Parameters.AddWithValue(kernelRun.WorkflowVersion);
            fence.Parameters.AddWithValue(kernelRun.Scope);
            fence.Parameters.AddWithValue(kernelRun.Generation);
            fence.Parameters.AddWithValue(expectedRevision);
            fence.Parameters.AddWithValue(sourceWorkId);
            fence.Parameters.AddWithValue(sourceLeaseId);
            if (await fence.ExecuteScalarAsync(cancellationToken) is null)
            {
                await tx.RollbackAsync(cancellationToken);
                return false;
            }
        }

        var applied = await EmbeddedWorkflowKernelStore.ApplyResolvedKernelTransitionInTxAsync(
            conn,
            tx,
            this.documentStore.Options.DatabaseSchemaName,
            poolKernel.PoolName,
            tenant,
            kernelRun,
            expectedRevision,
            sourceWorkId,
            sourceLeaseId,
            runOriginJson,
            transition,
            this.activations,
            this.routes,
            clock.GetUtcNow(),
            cancellationToken,
            emissionCtx,
            settledAttempt);
        if (!applied.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        if (observer is not null && invocationHex is not null)
        {
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocationHex, "documents"),
                cancellationToken);
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, invocationHex),
                cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
        if (observer is not null && invocationHex is not null)
        {
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterCommit, invocationHex),
                cancellationToken);
        }

        await emissionCtx.FlushAllAsync();
        EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(this, applied);
        return true;
    }

    private async Task RefreshPoolTimedWakeHorizonAsync(EmbeddedPoolKernel poolKernel, CancellationToken cancellationToken)
    {
        var earliest = await poolKernel.ReadEarliestDueWakeAsync(poolKernel.PoolName, cancellationToken);
        if (earliest is not { } dueAt)
        {
            poolKernel.ClearPotentialTimedWaits();
            return;
        }

        poolKernel.RecordTimedWaitParked();
        DateTimeOffset now = clock.GetUtcNow();
        DateTimeOffset target = dueAt <= now ? now + TimeSpan.FromMilliseconds(15) : dueAt;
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

    internal EmbeddedKernelStepPayload? TryReconstructRecoveredStepPayload(WorkflowKernel.RecoveredStep step) =>
        this.TryReconstructRecoveredStepPayload(step, out var payload) == PayloadReconstructionStatus.Success
            ? payload
            : null;

    private PayloadReconstructionStatus TryReconstructRecoveredStepPayload(
        WorkflowKernel.RecoveredStep step,
        out EmbeddedKernelStepPayload? payload)
    {
        if (this.activations is null ||
            string.IsNullOrWhiteSpace(step.CurrentNode) ||
            string.IsNullOrWhiteSpace(step.EffectScope))
        {
            payload = null;
            return PayloadReconstructionStatus.InvalidState;
        }

        var activation = this.activations.Find(step.Run.DeploymentId);
        if (activation is null)
        {
            payload = null;
            return PayloadReconstructionStatus.UnknownActivation;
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

        if (plan.Table.Nodes.GetValueOrDefault(step.CurrentNode) is not { Kind: NodeKind.Dispatch })
        {
            payload = null;
            return PayloadReconstructionStatus.InvalidState;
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
        bool stepExecutorAlreadyClonesResult = this.stepExecutor is InProcessStepExecutor;

        try
        {
            while (true)
            {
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
                                validResult = string.Equals(resultRef, CanonicalJsonDigest.ComputeHex(res.Value), StringComparison.Ordinal) ||
                                    string.Equals(resultRef, CanonicalJsonDigest.ComputeRawUtf8Hex(JsonMarshal.GetRawUtf8Value(res.Value)), StringComparison.Ordinal);
                            }
                        }
                        catch (ArgumentException)
                        {
                            validResult = false;
                        }
                    }

                    if (!validResult)
                    {
                        finalOutcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "InvalidStepResult");
                        typedResult = null;
                    }
                }

                if (payload.CompensationStaged is { } compStaged)
                {
                    trackedLease.InTransition = true;
                    bool compApplied = await EmbeddedWorkflowKernelStore.CompleteKernelCompensationStepAsync(
                        this,
                        this.dataSource!,
                        this.documentStore!.Options.DatabaseSchemaName,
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

                WorkflowActivation? currentRunActivation = this.activations!.Find(payload.RunIdentity.ActivationId ?? string.Empty);
                bool runHasCompensations = currentRunActivation is not null &&
                    this.EvaluateGraphEligibility(currentRunActivation, payload.RunIdentity.Workflow).HasCompensations;

                bool recordCompensation = finalOutcome.Kind == AllocationOutcomeKind.Succeeded &&
                    runHasCompensations &&
                    currentRunActivation!.FindWorkflow(payload.RunIdentity.Workflow) is { } completedTable &&
                    completedTable.Nodes.TryGetValue(payload.Intent.Node, out var completedNodeDef) &&
                    completedNodeDef.Compensation is not null;

                var transition = DurableCoordinator.PlanEmbeddedKernelContinuation(
                    this.activations!,
                    this.routes!,
                    payload,
                    currentGrant.WorkId,
                    finalOutcome,
                    typedResult,
                    clock.GetUtcNow(),
                    resultAlreadyCloned: stepExecutorAlreadyClonesResult);
                if (transition is null)
                {
                    _ = await poolKernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId);
                    return;
                }

                if (recordCompensation)
                {
                    trackedLease.InTransition = true;
                    string originJson = JsonSerializer.Serialize(
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } wc ? (int)wc : null),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    bool appliedForward = await this.TryEnterKernelSignalOrApprovalAsync(
                        poolKernel, currentGrant.Tenant, kernelRun, transition.ExpectedRunRevision,
                        currentGrant.WorkId, currentLease.LeaseId, originJson, transition,
                        stoppingToken, Math.Max(0, executedAttempts - 1), payload.Intent.InvocationId, payload);
                    if (appliedForward)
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
                    transition.WaitKind is KernelWaitKind.Signal or KernelWaitKind.Approval or KernelWaitKind.Subworkflow or KernelWaitKind.Fork &&
                    transition.NextNode is not null)
                {
                    string originJson = JsonSerializer.Serialize(
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } pwc ? (int)pwc : null),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    trackedLease.InTransition = true;
                    bool enteredWait = await this.TryEnterKernelSignalOrApprovalAsync(
                        poolKernel,
                        currentGrant.Tenant,
                        kernelRun,
                        transition.ExpectedRunRevision,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        originJson,
                        transition,
                        stoppingToken);
                    if (enteredWait)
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

                if (!transition.HasDispatch && transition.WakeAtUtc is { } sleepWakeAt && transition.NextNode is not null)
                {
                    Guid sleepCursorId = transition.PreparedInvocationId ?? Guid.CreateVersion7();
                    string nextEffectScope = Guid.CreateVersion7().ToString("N");
                    trackedLease.InTransition = true;
                    bool sleepParked = await poolKernel.TryParkSleepAsync(
                        currentGrant.Tenant,
                        kernelRun,
                        transition.ExpectedRunRevision,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        sleepCursorId,
                        poolKernel.PoolName,
                        sleepWakeAt,
                        transition.NextNode,
                        nextEffectScope,
                        transition.StateJson,
                        transition.LoopsJson,
                        transition.StagedJson,
                        stoppingToken);
                    if (sleepParked)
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

                if (transition.IsSettled && transition.Status == "Failed" && runHasCompensations)
                {
                    string originJson = JsonSerializer.Serialize(
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } fwc ? (int)fwc : null),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    trackedLease.InTransition = true;
                    bool startedRollback = await EmbeddedWorkflowKernelStore.TryStartUnhandledKernelFailureRollbackAsync(
                        this,
                        this.dataSource!,
                        this.documentStore!.Options.DatabaseSchemaName,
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

                if (this.HasEmittingTerminalEnd(
                    payload.RunIdentity.ActivationId,
                    payload.RunIdentity.Workflow.Name,
                    payload.RunIdentity.Workflow.Version,
                    transition.TerminalEndNode))
                {
                    string emitOriginJson = JsonSerializer.Serialize(
                        new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor, payload.WorkClass is { } ewc ? (int)ewc : null),
                        DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
                    trackedLease.InTransition = true;
                    bool emitApplied = await this.TryEnterKernelSignalOrApprovalAsync(
                        poolKernel,
                        currentGrant.Tenant,
                        kernelRun,
                        transition.ExpectedRunRevision,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        emitOriginJson,
                        transition,
                        CancellationToken.None,
                        settledAttempt: Math.Max(0, executedAttempts - 1),
                        observeInvocationId: payload.Intent.InvocationId);
                    if (emitApplied)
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
                    if (EmbeddedWorkflowKernelStore.IsCascadingChildOrForkArmScope(kernelRun.Scope))
                    {
                        await EmbeddedWorkflowKernelStore.OnKernelChildOrForkArmSettledAsync(
                            this,
                            this.dataSource!,
                            this.documentStore!.Options.DatabaseSchemaName,
                            poolKernel.PoolName,
                            currentGrant.Tenant,
                            kernelRun,
                            transition.Status,
                            transition.StateJson,
                            this.activations!,
                            this.routes,
                            clock.GetUtcNow(),
                            CancellationToken.None);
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

    /// <summary>Transfers work across pools or retires the ID of a retried step.
    /// A same-pool successor queues to avoid updating one pool counter twice in a statement.</summary>
    private const string TransferStepHandoffSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        locked_run AS MATERIALIZED (
            SELECT wr.ctid AS tid, wr.run_id
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.generation = $5
              AND wr.revision = $6
              AND wr.status = 'Running'
              AND wr.active_work_id = $7
              AND wr.lease_id = $8
              AND wr.lease_expires_at > clock_timestamp()
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr.tenant
                    AND g.scope = wr.scope
                    AND g.generation = $5)
            FOR NO KEY UPDATE
        ),
        freed_source AS MATERIALIZED (
            DELETE FROM bifrost_server.workflow_slot AS s
            USING locked_run AS lr
            WHERE s.tenant = $1
              AND s.work_id = $7
              AND s.pool = $14
            RETURNING s.pool, s.tenant
        ),
        lower_source AS MATERIALIZED (
            SELECT bifrost_server.lower_pool_counts_v1(
                array_agg(fs.pool),
                array_agg(fs.tenant)) AS ok
            FROM freed_source AS fs
            HAVING count(*) > 0
        ),
        target_admission AS MATERIALIZED (
            SELECT (
                $16
                AND EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $15
                      AND p.workflow_capacity = $20
                      AND p.workflow_tenant_capacity = $21
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                      AND ($22 - (p.active_count + (
                          SELECT count(*)::int FROM (
                              SELECT 1 FROM bifrost_allocation.open_work AS oi
                              WHERE oi.pool = $15
                              LIMIT $22) AS po))) > 0
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $15)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $15 AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                      AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $15 AND wq.not_before IS NOT NULL AND wq.not_before <= (SELECT now FROM timing) AND wq.queue_kind IN (0, 1, 3)))
                AND (
                    $23 >= $22
                    OR (
                        coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $15 AND pta.tenant = $1), 0)
                        + (SELECT count(*)::int FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS ti
                            WHERE ti.pool = $15 AND ti.tenant = $1
                              AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= (SELECT now FROM timing))
                            LIMIT $23) AS trows)
                    ) < $23)
            ) AS admit
            FROM locked_run
        ),
        updated_run AS MATERIALIZED (
            UPDATE bifrost_server.workflow_run AS wr
            SET revision = $6 + 1,
                status = 'Running',
                current_node = $9,
                current_effect_scope = $10,
                staged_dispatch = NULLIF($13, '')::jsonb,
                active_work_id = CASE WHEN ta.admit THEN $17 END,
                lease_id = CASE WHEN ta.admit THEN $18 END,
                lease_expires_at = CASE WHEN ta.admit THEN t.now + $24 END,
                attempt = 0,
                updated_at = t.now
            FROM locked_run AS lr
            CROSS JOIN target_admission AS ta
            CROSS JOIN timing AS t
            LEFT JOIN lower_source AS ls ON TRUE
            WHERE wr.ctid = lr.tid
            RETURNING wr.run_id, ta.admit, t.now AS committed_at, CASE WHEN ta.admit THEN t.now + $24 END AS expires_at
        ),
        inserted_cp AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT ur.run_id,
                   $6 + 1,
                   $5,
                   $9,
                   $10,
                   $11::jsonb,
                   CASE WHEN $12 = '{}' THEN '{}'::jsonb ELSE $12::jsonb END,
                   NULLIF($13, '')::jsonb,
                   ur.committed_at
            FROM updated_run AS ur
        ),
        inserted_slot AS (
            INSERT INTO bifrost_server.workflow_slot
                (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
            SELECT $1, $17, $19, $15, $2, $3, $4, ur.committed_at
            FROM updated_run AS ur
            WHERE ur.admit
        ),
        bump_target_pool AS (
            UPDATE bifrost_allocation.pool AS p
            SET active_count = p.active_count + 1
            FROM updated_run AS ur
            WHERE ur.admit
              AND p.pool = $15
        ),
        bump_target_tenant AS (
            INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
            SELECT $15, $1, 1
            FROM updated_run AS ur
            WHERE ur.admit
            ON CONFLICT (pool, tenant) DO UPDATE
            SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1
        ),
        queued_target AS (
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT $15, $1, $2, $3, $4, $19, ur.committed_at, NULL, 3::smallint
            FROM updated_run AS ur
            WHERE NOT ur.admit
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = NULL,
                queue_kind = 3::smallint
        )
        SELECT ur.admit, ur.committed_at, ur.expires_at
        FROM updated_run AS ur
        """;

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
        Guid nextWorkId = Guid.CreateVersion7();
        Guid nextLeaseId = Guid.CreateVersion7();
        Guid nextEffectId = Guid.CreateVersion7();
        string nextEffectScope = nextEffectId.ToString("N");
        Guid nextInvocationId = transition.PreparedInvocationId ?? Guid.CreateVersion7();
        try
        {
            await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
            await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
            await using (var lockPoolsCmd = new NpgsqlCommand(
                """
                SELECT 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool IN ($1, $2)
                ORDER BY p.pool COLLATE "C"
                FOR NO KEY UPDATE
                """,
                conn,
                tx))
            {
                lockPoolsCmd.Parameters.AddWithValue(sourcePoolKernel.PoolName);
                lockPoolsCmd.Parameters.AddWithValue(targetPoolKernel.PoolName);
                await lockPoolsCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var cmd = new NpgsqlCommand(TransferStepHandoffSql, conn, tx);
            cmd.Parameters.AddWithValue(currentGrant.Tenant);
            cmd.Parameters.AddWithValue(kernelRun.WorkflowName);
            cmd.Parameters.AddWithValue(kernelRun.WorkflowVersion);
            cmd.Parameters.AddWithValue(kernelRun.Scope);
            cmd.Parameters.AddWithValue(kernelRun.Generation);
            cmd.Parameters.AddWithValue(transition.ExpectedRunRevision);
            cmd.Parameters.AddWithValue(currentGrant.WorkId);
            cmd.Parameters.AddWithValue(currentLease.LeaseId);
            cmd.Parameters.AddWithValue(transition.NextNode!);
            cmd.Parameters.AddWithValue(nextEffectScope);
            cmd.Parameters.AddWithValue(transition.StateJson);
            cmd.Parameters.AddWithValue(transition.LoopsJson);
            cmd.Parameters.AddWithValue(transition.StagedJson);
            cmd.Parameters.AddWithValue(sourcePoolKernel.PoolName);
            cmd.Parameters.AddWithValue(targetPoolKernel.PoolName);
            cmd.Parameters.AddWithValue(reservedTargetSlot);
            cmd.Parameters.AddWithValue(nextWorkId);
            cmd.Parameters.AddWithValue(nextLeaseId);
            cmd.Parameters.AddWithValue(nextInvocationId);
            cmd.Parameters.AddWithValue(targetPoolKernel.ConfiguredPendingLimits.Pool);
            cmd.Parameters.AddWithValue(targetPoolKernel.ConfiguredPendingLimits.PerTenant);
            cmd.Parameters.AddWithValue(targetPoolKernel.ConfiguredAllocationLimits.Pool);
            cmd.Parameters.AddWithValue(targetPoolKernel.ConfiguredAllocationLimits.PerTenant);
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.leaseDuration });

            bool admitted;
            DateTimeOffset committedAt;
            DateTimeOffset? expiresAt;
            await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
            {
                if (!await reader.ReadAsync(cancellationToken))
                {
                    await reader.CloseAsync();
                    await tx.RollbackAsync(cancellationToken);
                    return (false, null);
                }

                admitted = reader.GetBoolean(0);
                committedAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
                expiresAt = await reader.IsDBNullAsync(2, cancellationToken)
                    ? null
                    : await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
            }

            await tx.CommitAsync(cancellationToken);
            if (!admitted || !reservedTargetSlot || expiresAt is not { } validExpires)
            {
                return (true, null);
            }

            keepTargetSlot = true;
            var nextPayload = transition.CreatePayload(kernelRun, transition.ExpectedRunRevision + 1, nextInvocationId, nextEffectId, nextEffectScope);
            var nextLease = new AllocationLease(nextWorkId, nextLeaseId, validExpires, string.Empty);
            var nextGrant = new AllocatedWorkGrant(currentGrant.Tenant, nextInvocationId, nextWorkId, committedAt, nextLease)
            {
                DirectSingleSlotRunToken = directRunToken,
                ResidentPayload = nextPayload,
                KernelLease = true,
            };
            return (true, new WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>.FusedNextStepGrant(nextGrant, nextLease, nextPayload));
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

        await using var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var checkCmd = new NpgsqlCommand(IsRunClosedOrSupersededSql, conn);
        checkCmd.Parameters.AddWithValue(currentGrant.Tenant);
        checkCmd.Parameters.AddWithValue(kernelRun.Scope);
        checkCmd.Parameters.AddWithValue(kernelRun.Generation);
        checkCmd.Parameters.AddWithValue(kernelRun.WorkflowName);
        checkCmd.Parameters.AddWithValue(kernelRun.WorkflowVersion);
        if (await checkCmd.ExecuteScalarAsync(CancellationToken.None) is true)
        {
            _ = await poolKernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId);
            return;
        }

        _ = Task.Run(() => this.SweepPoolAsync(poolKernel.PoolName, reclaimExpired: true, stoppingToken), CancellationToken.None);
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

            var renewed = new HashSet<Guid>(count);
            await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
            await using var cmd = new NpgsqlCommand(RenewKernelLeasesSql, conn);
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
            cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
            cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
            cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = leaseIds });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.leaseDuration });

            await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    renewed.Add(reader.GetGuid(0));
                }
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

        await using var conn = await dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(ExpireOwnedKernelLeasesSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = leaseIds });
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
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

    internal sealed class EmbeddedPoolKernel : WorkflowKernel<EmbeddedKernelStepPayload, EmbeddedKernelStartOutcome>
    {
        private static readonly object LocalSlotToken = new();
        private readonly EmbeddedWorkflowKernelService host;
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
        private bool timersDisposed;

        public EmbeddedPoolKernel(
            EmbeddedWorkflowKernelService host,
            NpgsqlDataSource dataSource,
            string pool,
            string serviceSchema,
            TimeSpan stepLeaseDuration,
            WorkflowPendingLimits pendingLimits,
            AllocationLimits allocationLimits,
            DirectPoolSlotTracker slotTracker)
        {
            this.host = host;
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

        internal DirectPoolSlotTracker SlotTracker { get; }

        internal WorkflowPendingLimits ConfiguredPendingLimits => this.pendingLimits;

        internal AllocationLimits ConfiguredAllocationLimits => this.allocationLimits;

        protected override NpgsqlDataSource DataSource => this.dataSource;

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

        protected override void OnTimedWaitScheduled(string pool, DateTimeOffset wakeAtUtc)
        {
            _ = pool;
            this.ArmLocalWakeTimer(wakeAtUtc, notifyPeers: true);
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

            this.host.TriggerTimedPoolSweep(this.pool);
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
}
