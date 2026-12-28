// =============================================================================
// <copyright file="ServerWorkflowRuntime.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Data;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Stateless PostgreSQL-backed coordinator and dispatcher runtime for <c>LevelUp.Bifrost.Server</c>,
/// driving standalone jobs and multi-step workflows over <see cref="PostgresWorkDispatcher"/>,
/// <see cref="HttpStepExecutor"/>, and <see cref="HttpRemoteContinuationBindings"/>.
/// </summary>
[Bifrost.Conventions.WorkflowVerb(
    "recover-in-flight",
    RequiredMember = nameof(RecoverInFlightWorkflowsAsync),
    TestBinding = "Bifrost.Server.Tests.BifrostServerTests")]
public sealed partial class ServerWorkflowRuntime
{
    internal const string EmptyGraphDigest = "0000000000000000000000000000000000000000000000000000000000000000";

    /// <summary>
    /// The recovery sweeper owns expired workflow carriers. A handoff can advance the checkpoint while
    /// the allocator payload still names the first step. The sweeper rehydrates the current step and memos.
    /// </summary>
    internal const string WorkflowScopePrefix = "wf:";

    private const string ZeroEffectScope = "00000000000000000000000000000000";

    private const int ResidentPayloadRingMask = 0xFFFF;

    private static readonly IReadOnlyDictionary<string, int> EmptyLoopIterations = new Dictionary<string, int>(StringComparer.Ordinal);

    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private static readonly Action<ILogger, Exception?> WakeTimerFaulted = LoggerMessage.Define(
        LogLevel.Warning,
        new EventId(5413, "WakeTimerFaulted"),
        "The wake timer could not serve each due wait. The recovery sweep serves the rest.");

    private static readonly Action<ILogger, Guid, Exception?> StepFaulted = LoggerMessage.Define<Guid>(
        LogLevel.Warning,
        new EventId(5412, "StepFaulted"),
        "The host could not finish the step of the invocation {InvocationId}. The step runs again when its lease ends.");

    private readonly ServerKernel kernel;
    private readonly ServerPoolLane defaultLane;
    private readonly FrozenDictionary<string, ServerPoolLane> lanesByPool;
    private readonly ServerPoolLane[] lanes;
    private int lifecycleStopped;
    private readonly NpgsqlDataSource dataSource;
    private readonly BifrostServerOptions options;
    private readonly HttpStepExecutor stepExecutor;
    private readonly HttpRemoteContinuationBindings remoteBindings;
    private readonly PostgresWorkDispatcher dispatcher;
    private readonly ServerDeploymentRegistry? deploymentRegistry;
    private readonly ServerWorkflowStore.DirectClaimSession? directClaimSession;
    private readonly TimeProvider clock;
    private readonly WorkflowPendingLimits pendingLimits;
    private readonly AllocationLimits allocationLimits;
    private readonly ConcurrentDictionary<string, RegisteredWorkflowBinding> workflowsByKey = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string JobName, int JobVersion, string GraphDigest), ActivatedJobExecutable> activatedExecutables = new();
    private readonly ConcurrentDictionary<(string Tenant, Guid InvocationId), int> attemptCounts = new(concurrencyLevel: 64, capacity: 256);
    private readonly ConcurrentDictionary<Guid, DispatchedGrantPayload> residentPayloadsByInvocation = new(concurrencyLevel: 64, capacity: 256);
    private readonly Guid[] residentPayloadRing = new Guid[ResidentPayloadRingMask + 1];
    private readonly Lock[] residentRingLocks;
    private readonly SemaphoreSlim[] signalDrainLocks;
    private readonly Lock wakeTimerGate = new();
    private readonly SemaphoreSlim timedSweepGate = new(1, 1);
    private readonly CancellationTokenSource timerStopCts = new();
    private ITimer? wakeTimer;
    private long armedWakeUtcTicks = long.MaxValue;
    private bool timersDisposed;
    private int pendingTimedResweep;
    internal const string UnadmittedCheckpointWakeKey = "bifrost_unadmitted_checkpoint";
    private static long nonFusedStagedCheckpointEpoch;

    private readonly ConcurrentDictionary<(string Tenant, string WorkflowName, int WorkflowVersion, string Scope), TaskCompletionSource<bool>> attachWaiters = new(concurrencyLevel: 64, capacity: 256);
    private int residentPayloadCursor = -1;
    private int residentPayloadCount;
    private int storedAttemptCountEntries;

    internal static long NonFusedStagedCheckpointEpoch => Volatile.Read(ref nonFusedStagedCheckpointEpoch);

    internal DurableWorkerDrain? Drain { get; init; }

    internal bool IsTimedSweepQuiescent =>
        this.timedSweepGate.CurrentCount == 1 && Volatile.Read(ref this.pendingTimedResweep) == 0;

    internal Action? CrossDomainRelayWake { get; set; }

    /// <summary>Initializes a new instance of the <see cref="ServerWorkflowRuntime"/> class.</summary>
    /// <param name="dataSource">The PostgreSQL workload data source.</param>
    /// <param name="options">The configured server options.</param>
    /// <param name="stepExecutor">The push HTTP/2 NDJSON step executor.</param>
    /// <param name="remoteBindings">The batched <c>B2</c> / <c>B3-lite</c> binding evaluator.</param>
    /// <param name="dispatcher">The underlying PostgreSQL work dispatcher.</param>
    /// <param name="deploymentRegistry">Optional durable deployment registry for activation pinning and drain routing.</param>
    public ServerWorkflowRuntime(
        NpgsqlDataSource dataSource,
        BifrostServerOptions options,
        HttpStepExecutor stepExecutor,
        HttpRemoteContinuationBindings remoteBindings,
        PostgresWorkDispatcher dispatcher,
        ServerDeploymentRegistry? deploymentRegistry = null)
        : this(dataSource, options, stepExecutor, remoteBindings, dispatcher, deploymentRegistry, directClaimSession: null)
    {
    }

    internal ServerWorkflowRuntime(
        NpgsqlDataSource dataSource,
        BifrostServerOptions options,
        HttpStepExecutor stepExecutor,
        HttpRemoteContinuationBindings remoteBindings,
        PostgresWorkDispatcher dispatcher,
        ServerDeploymentRegistry? deploymentRegistry,
        ServerWorkflowStore.DirectClaimSession? directClaimSession,
        TimeProvider? clock = null)
        : this(dataSource, options, stepExecutor, remoteBindings, dispatcher, deploymentRegistry, directClaimSession, clock, poolDispatchers: null)
    {
    }

    internal ServerWorkflowRuntime(
        NpgsqlDataSource dataSource,
        BifrostServerOptions options,
        HttpStepExecutor stepExecutor,
        HttpRemoteContinuationBindings remoteBindings,
        PostgresWorkDispatcher dispatcher,
        ServerDeploymentRegistry? deploymentRegistry,
        ServerWorkflowStore.DirectClaimSession? directClaimSession,
        TimeProvider? clock,
        IReadOnlyDictionary<string, PostgresWorkDispatcher>? poolDispatchers)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(stepExecutor);
        ArgumentNullException.ThrowIfNull(remoteBindings);
        ArgumentNullException.ThrowIfNull(dispatcher);

        this.dataSource = dataSource;
        this.options = options;
        this.stepExecutor = stepExecutor;
        this.remoteBindings = remoteBindings;
        this.dispatcher = dispatcher;
        this.deploymentRegistry = deploymentRegistry;
        this.directClaimSession = directClaimSession;
        this.clock = clock ?? TimeProvider.System;
        this.allocationLimits = dispatcher.Limits;
        int cap = Math.Max(options.DefaultPoolCapacity, this.allocationLimits.Pool);
        int pendingCap = this.allocationLimits.FairnessKey?.Pending ?? Math.Max(131_072, cap * 1024);
        this.pendingLimits = new WorkflowPendingLimits { Pool = pendingCap, PerTenant = pendingCap };
        var ringLocks = new Lock[64];
        var sigLocks = new SemaphoreSlim[64];
        for (int i = 0; i < ringLocks.Length; i++)
        {
            ringLocks[i] = new Lock();
            sigLocks[i] = new SemaphoreSlim(1, 1);
        }

        this.residentRingLocks = ringLocks;
        this.signalDrainLocks = sigLocks;
        this.defaultLane = new ServerPoolLane(this, options.DefaultPool, dispatcher, this.pendingLimits, this.allocationLimits);
        this.kernel = this.defaultLane.Kernel;
        var lanes = new List<ServerPoolLane> { this.defaultLane };
        foreach (var (pool, poolDispatcher) in (poolDispatchers ?? FrozenDictionary<string, PostgresWorkDispatcher>.Empty).OrderBy(static pair => pair.Key, StringComparer.Ordinal))
        {
            if (string.Equals(pool, options.DefaultPool, StringComparison.Ordinal))
            {
                throw new ArgumentException($"The pool '{pool}' is the default pool and is served once.", nameof(poolDispatchers));
            }

            var (poolPending, poolAllocation) = PoolLimits(Math.Max(options.AdditionalPools.GetValueOrDefault(pool, 1), 1), poolDispatcher.Limits);
            lanes.Add(new ServerPoolLane(this, pool, poolDispatcher, poolPending, poolAllocation));
        }

        this.lanes = [.. lanes];
        this.lanesByPool = lanes.ToFrozenDictionary(static lane => lane.Name, StringComparer.Ordinal);
    }

    /// <summary>
    /// Gives the pending and allocation limits of a served pool from its capacity and the limits of its dispatcher, as
    /// the default pool has them.
    /// </summary>
    internal static (WorkflowPendingLimits Pending, AllocationLimits Allocation) PoolLimits(int capacity, AllocationLimits dispatcherLimits)
    {
        int cap = Math.Max(capacity, dispatcherLimits.Pool);
        int pendingCap = dispatcherLimits.FairnessKey?.Pending ?? Math.Max(131_072, cap * 1024);
        return (new WorkflowPendingLimits { Pool = pendingCap, PerTenant = pendingCap }, dispatcherLimits);
    }

    // Read the same current limits as the queue drain, including registered lane overrides.
    internal WorkflowWakePool[] WakePools() =>
        [.. this.lanes.Select(static lane => WorkflowWakePool.From(lane.Name, lane.AllocationLimits))];

    /// <summary>Gets the names of the pools that this host serves, the default pool first.</summary>
    internal IEnumerable<string> ServedPools => this.lanes.Select(static lane => lane.Name);

    /// <summary>Gives the lane of a served pool, or the default lane for null or for a pool that this host does not serve.</summary>
    private ServerPoolLane LaneOf(string? pool) =>
        pool is null || this.lanes.Length == 1 || !this.lanesByPool.TryGetValue(pool, out var lane) ? this.defaultLane : lane;

    /// <summary>Applies the <c>allocator</c>, <c>effects</c> and <c>workflow</c> stores, in that order.</summary>
    /// <remarks>
    /// The <c>workflow</c> store owns the <c>bifrost_server</c> schema and its lane functions. A schema whose shape the
    /// store does not know stops the host here.
    /// </remarks>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when server storage is ready.</returns>
    public Task InitializeAsync(CancellationToken cancellationToken = default) =>
        InitializeStorageAsync(
            this.dataSource,
            cancellationToken,
            this.options.DefaultPool,
            this.pendingLimits.Pool,
            this.pendingLimits.PerTenant,
            this.allocationLimits,
            this.options.DeferredStartupSystemIdentifier);

    internal static async Task InitializeStorageAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken = default,
        string? defaultPool = null,
        int pendingCapacity = 65_536,
        int tenantPendingCapacity = 65_536,
        AllocationLimits? limits = null,
        string? expectedSystem = null,
        IReadOnlyList<(string Pool, int PendingCapacity, AllocationLimits Limits)>? additionalPools = null,
        bool requireCurrent = false)
    {
        var allocator = new PostgresAllocator();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        if (expectedSystem is not null)
        {
            if (!string.Equals(await ServerWorkflowStore.ReadSystemIdentifierAsync(connection, cancellationToken), expectedSystem, StringComparison.Ordinal))
                throw new InvalidOperationException("PostgreSQL workload identity mismatch.");
        }

        foreach (string store in ServerStores)
        {
            await RefuseOlderStoreAsync(connection, store, requireCurrent, cancellationToken);
        }

        if (!requireCurrent)
        {
            await using (var allocatorTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
            {
                await allocator.InitializeAsync(allocatorTx, cancellationToken);
                await FencedCommit.CommitOnceAsync(allocatorTx, cancellationToken);
            }

            await using (var effectsTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
            {
                await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), effectsTx, cancellationToken);
                await FencedCommit.CommitOnceAsync(effectsTx, cancellationToken);
            }

            await using (var workflowTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
            {
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), workflowTx, cancellationToken);
                await FencedCommit.CommitOnceAsync(workflowTx, cancellationToken);
            }
        }

        if (!string.IsNullOrWhiteSpace(defaultPool))
        {
            await SeedPoolAsync(connection, defaultPool, pendingCapacity, tenantPendingCapacity, limits, cancellationToken);
        }

        foreach (var (pool, poolPending, poolLimits) in additionalPools ?? [])
        {
            await SeedPoolAsync(connection, pool, poolPending, poolPending, poolLimits, cancellationToken);
        }
    }

    /// <summary>The stores of a server, in the order in which a start applies them.</summary>
    private static readonly string[] ServerStores = ["allocator", "effects", "workflow"];

    /// <summary>
    /// Stops a server start that would change the shape of a store that already exists in an older shape (DR-10). The
    /// operator stops every older host and runs <c>bifrost-schema apply</c>, which refuses while another session is
    /// connected. A start installs an empty store, and records the history of a store that has the current shape.
    /// </summary>
    /// <exception cref="InvalidOperationException">The store has an older shape, or a shape that no release wrote.</exception>
    private static async Task RefuseOlderStoreAsync(NpgsqlConnection connection, string store, bool requireCurrent, CancellationToken cancellationToken)
    {
        SchemaPlan plan;
        await using (var planTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            plan = await SchemaMigrator.PlanAsync(store, planTx, cancellationToken);
            await FencedCommit.CommitOnceAsync(planTx, cancellationToken);
        }

        if (requireCurrent && plan.State != "current")
        {
            throw new InvalidOperationException($"On-demand hosting requires operator migration of {store} to {plan.Target} before startup.");
        }

        if (plan.State == "rename" || (plan.State != "empty" && plan.Apply.Count > 0))
        {
            throw new InvalidOperationException(
                $"The {store} store has an older shape ({plan.State}, {plan.Apply.Count.ToString(CultureInfo.InvariantCulture)} migration(s) to apply). " +
                $"A server start does not upgrade it. Stop every older host, take a backup and run 'bifrost-schema apply {store} {plan.Target}'.");
        }
    }

    /// <summary>
    /// Writes the pool row of one served pool with its capacities and dispatch topology, once. A stored pool with
    /// another topology stops the host.
    /// </summary>
    private static Task SeedPoolAsync(
        NpgsqlConnection connection,
        string pool,
        int pendingCapacity,
        int tenantPendingCapacity,
        AllocationLimits? limits,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.SeedPoolAsync(connection, pool, pendingCapacity, tenantPendingCapacity, limits, cancellationToken);

    internal static PostgresWorkDispatcher CreateCommittedPoolDispatcher(
        NpgsqlDataSource dataSource,
        string pool,
        AllocationLimits limits,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        PostgresWorkDispatcherOptions options)
    {
        options.RequireCommittedLease = true;
        options.ExcludedRecoveryScopePrefix = WorkflowScopePrefix;
        return new PostgresWorkDispatcher(dataSource, pool, limits, handler, options);
    }

    /// <summary>
    /// Compiles a portable <c>ServiceDefinition</c> JSON declaration via <see cref="ServiceCompiler.CompileJson"/>
    /// (<c>U-1</c>) and binds its workflows to <paramref name="deploymentId"/>.
    /// </summary>
    /// <param name="deploymentId">The immutable deployment identifier.</param>
    /// <param name="serviceDefinitionJson">The portable service declaration JSON.</param>
    /// <returns>The validated <see cref="CompiledService"/>.</returns>
    public CompiledService RegisterPortableServiceJson(string deploymentId, string serviceDefinitionJson)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceDefinitionJson);

        var compilation = ServiceCompiler.CompileJson(serviceDefinitionJson);
        if (!compilation.IsSuccess || compilation.Service is null)
        {
            string details = string.Join("; ", compilation.Diagnostics.Select(d => $"{d.Code} at {d.Path}: {d.Message}"));
            throw new InvalidOperationException($"Service declaration failed CompileJson validation: {details}");
        }

        this.RegisterCompiledService(deploymentId, compilation.Service);
        return compilation.Service;
    }

    /// <summary>Registers an already-compiled <see cref="CompiledService"/> under <paramref name="deploymentId"/>.</summary>
    /// <param name="deploymentId">The immutable deployment identifier.</param>
    /// <param name="service">The compiled service graph.</param>
    /// <exception cref="DeploymentPreflightException">The service is a worker graph with a node that the server cannot run.</exception>
    public void RegisterCompiledService(string deploymentId, CompiledService service)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentNullException.ThrowIfNull(service);
        if (ServerDeploymentRegistry.UnservedLegacyNode(service) is { } unserved)
        {
            throw new DeploymentPreflightException($"The service '{service.Graph.ServiceKey}' is a worker graph that the server cannot run: {unserved}");
        }

        foreach (var table in service.Transitions)
        {
            string key = FormatWorkflowKey(table.Key.Name, table.Key.Version);
            this.workflowsByKey[key] = new RegisteredWorkflowBinding(deploymentId, service.Digest, table);
        }
    }

    /// <summary>Registers a lightweight workflow route binding when a deployment exposes HTTP/2 endpoints without a full JSON graph.</summary>
    /// <param name="deploymentId">The immutable deployment identifier.</param>
    /// <param name="graphDigest">The 64-hex graph digest.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    public void RegisterWorkflowRoute(string deploymentId, string graphDigest, string workflowName, int workflowVersion = 1)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentOutOfRangeException.ThrowIfLessThan(workflowVersion, 1);

        string key = FormatWorkflowKey(workflowName, workflowVersion);
        this.workflowsByKey[key] = new RegisteredWorkflowBinding(deploymentId, graphDigest, Table: null);
    }

    /// <summary>Admits and claims a standalone job over <see cref="PostgresWorkDispatcher"/>.</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="request">The standalone job start request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The admitted job receipt.</returns>
    public ValueTask<ServerJobStatusReceipt> StartJobAsync(
        string tenant,
        ServerJobStartRequest request,
        CancellationToken cancellationToken = default) =>
        this.StartJobCoreAsync(tenant, request, deferLocalWorkerDispatch: false, cancellationToken);

    internal async ValueTask<(ServerJobStatusReceipt Receipt, Action? PostResponseDispatch)> StartJobDeferredDispatchAsync(
        string tenant,
        ServerJobStartRequest request,
        CancellationToken cancellationToken = default)
    {
        Action? deferred = null;
        try
        {
            var receipt = await this.StartJobCoreAsync(
                tenant,
                request,
                deferLocalWorkerDispatch: true,
                cancellationToken,
                onDeferredDispatch: action => deferred = action);
            return (receipt, deferred);
        }
        catch (Exception)
        {
            deferred?.Invoke();
            throw;
        }
    }

    private async ValueTask<ServerJobStatusReceipt> StartJobCoreAsync(
        string tenant,
        ServerJobStartRequest request,
        bool deferLocalWorkerDispatch,
        CancellationToken cancellationToken,
        Action<Action>? onDeferredDispatch = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.JobName);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.OperationKey);

        string jobScope = this.SharedStandaloneJobScope;
        Guid invocationId = DeriveDeterministicJobGuid("job-inv", tenant, this.options.DefaultPool, jobScope, request.OperationKey);
        Guid effectGuid = DeriveDeterministicJobGuid("job-effect", tenant, this.options.DefaultPool, jobScope, request.OperationKey);
        JsonElement inputJson = request.Input is JsonElement existingInput
            ? existingInput
            : JsonSerializer.SerializeToElement(request.Input, WireOptions);
        string? resolvedDeploymentId = this.deploymentRegistry is not null
            ? await this.deploymentRegistry.TryResolveJobDeploymentForNewStartAsync(tenant, request.JobName, request.JobVersion, request.DeploymentId, cancellationToken)
            : request.DeploymentId;
        var envelope = new DispatchedGrantPayload
        {
            Kind = "job",
            DeploymentId = resolvedDeploymentId,
            FetchBindingDigest = this.deploymentRegistry?.FetchDigestFor(tenant, resolvedDeploymentId),
            GraphDigest = "0000000000000000000000000000000000000000000000000000000000000000",
            JobName = request.JobName,
            JobVersion = request.JobVersion,
            OperationKey = request.OperationKey,
            EffectScope = effectGuid.ToString("N"),
            Input = inputJson,
        };
        byte[] payloadUtf8 = JsonSerializer.SerializeToUtf8Bytes(envelope, WireOptions);
        string payloadText = Encoding.UTF8.GetString(payloadUtf8);
        var allocation = new AllocationRequest(
            Tenant: tenant,
            Scope: jobScope,
            Generation: 1,
            InvocationId: invocationId,
            Pool: this.options.DefaultPool,
            OperationKey: request.OperationKey,
            Payload: payloadText,
            Deadline: DateTimeOffset.UtcNow.AddHours(1))
        {
            FairnessKey = request.FairnessKey,
        };

        var (intentStatus, deferredDispatch) = await this.EnqueueStandaloneJobAdmissionAsync(
            tenant,
            jobScope,
            allocation,
            payloadUtf8,
            deferLocalWorkerDispatch,
            cancellationToken);
        if (deferredDispatch is not null)
        {
            onDeferredDispatch?.Invoke(deferredDispatch);
        }

        if (intentStatus == IntentStatus.Conflict &&
            await this.IsIdempotentStandaloneJobReplayAsync(
                tenant,
                jobScope,
                invocationId,
                request.OperationKey,
                SHA256.HashData(payloadUtf8),
                request.FairnessKey,
                cancellationToken))
        {
            intentStatus = IntentStatus.Duplicate;
        }

        if (intentStatus == IntentStatus.Duplicate)
        {
            var existing = await this.GetJobStatusAsync(tenant, invocationId, cancellationToken);
            if (existing is not null)
            {
                return existing;
            }
        }
        else if (intentStatus == IntentStatus.PendingOverloaded)
        {
            throw new JobAdmissionOverloadedException(
                $"Pending queue capacity exceeded on pool '{this.options.DefaultPool}' for tenant '{tenant}'.");
        }
        else if (intentStatus != IntentStatus.Recorded)
        {
            throw new JobAdmissionConflictException(
                $"Job operation key '{request.OperationKey}' conflicted with an existing admission in tenant '{tenant}' ({intentStatus}).");
        }

        return new ServerJobStatusReceipt
        {
            WorkId = invocationId,
            InvocationId = invocationId,
            Tenant = tenant,
            JobName = request.JobName,
            JobVersion = request.JobVersion,
            Status = "Pending",
        };
    }

    /// <summary>Admits a batch of standalone jobs in a single <see cref="PostgresWorkDispatcher.StartAndClaimAsync"/> commit.</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="requests">The job start requests.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The admitted invocation identifiers.</returns>
    public async ValueTask<IReadOnlyList<Guid>> StartJobBatchAsync(
        string tenant,
        IReadOnlyList<ServerJobStartRequest> requests,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(requests);
        if (requests.Count == 0)
        {
            return [];
        }

        var ids = new Guid[requests.Count];
        var allocations = new AllocationRequest[requests.Count];
        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddHours(1);
        string emptyDigest = new('0', 64);
        string jobScope = this.SharedStandaloneJobScope;

        for (int i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            ArgumentNullException.ThrowIfNull(req);
            ArgumentException.ThrowIfNullOrWhiteSpace(req.JobName);
            ArgumentException.ThrowIfNullOrWhiteSpace(req.OperationKey);
            Guid invocationId = DeriveDeterministicJobGuid("job-inv", tenant, this.options.DefaultPool, jobScope, req.OperationKey);
            Guid effectGuid = DeriveDeterministicJobGuid("job-effect", tenant, this.options.DefaultPool, jobScope, req.OperationKey);
            ids[i] = invocationId;
            string? resolvedDeploymentId = this.deploymentRegistry is not null
                ? await this.deploymentRegistry.TryResolveJobDeploymentForNewStartAsync(tenant, req.JobName, req.JobVersion, req.DeploymentId, cancellationToken)
                : req.DeploymentId;
            var envelope = new DispatchedGrantPayload
            {
                Kind = "job",
                DeploymentId = resolvedDeploymentId,
                FetchBindingDigest = this.deploymentRegistry?.FetchDigestFor(tenant, resolvedDeploymentId),
                GraphDigest = emptyDigest,
                JobName = req.JobName,
                JobVersion = req.JobVersion,
                OperationKey = req.OperationKey,
                EffectScope = effectGuid.ToString("N"),
                Input = ToJsonElement(req.Input),
            };
            allocations[i] = new AllocationRequest(
                Tenant: tenant,
                Scope: jobScope,
                Generation: 1,
                InvocationId: invocationId,
                Pool: this.options.DefaultPool,
                OperationKey: req.OperationKey,
                Payload: JsonSerializer.Serialize(envelope, WireOptions),
                Deadline: deadline)
            {
                FairnessKey = req.FairnessKey,
            };
        }

        await this.EnsureScopeCachedAsync(tenant, jobScope, cancellationToken);
        var (_, outcomes) = await this.dispatcher.StartAndClaimWithOutcomesAsync(allocations, this.pendingLimits, cancellationToken);
        for (int i = 0; i < outcomes.Count; i++)
        {
            var status = outcomes[i];
            if (status == IntentStatus.Conflict &&
                await this.IsIdempotentStandaloneJobReplayAsync(
                    tenant,
                    jobScope,
                    ids[i],
                    requests[i].OperationKey,
                    SHA256.HashData(Encoding.UTF8.GetBytes(allocations[i].Payload)),
                    requests[i].FairnessKey,
                    cancellationToken))
            {
                status = IntentStatus.Duplicate;
            }

            if (status == IntentStatus.PendingOverloaded)
            {
                throw new JobAdmissionOverloadedException(
                    $"Pending queue capacity exceeded on pool '{this.options.DefaultPool}' for tenant '{tenant}'.");
            }

            if (status is not (IntentStatus.Recorded or IntentStatus.Duplicate))
            {
                throw new JobAdmissionConflictException(
                    $"Job operation key '{requests[i].OperationKey}' conflicted with an existing admission in tenant '{tenant}' ({status}).");
            }
        }

        return ids;
    }

    private ValueTask<bool> IsIdempotentStandaloneJobReplayAsync(
        string tenant,
        string jobScope,
        Guid invocationId,
        string operationKey,
        byte[] expectedFingerprint,
        string? fairnessKey,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.IsIdempotentStandaloneJobReplayAsync(
            this.dataSource,
            tenant,
            jobScope,
            this.options.DefaultPool,
            invocationId,
            operationKey,
            expectedFingerprint,
            fairnessKey,
            cancellationToken);

    /// <summary>Reads the authoritative PostgreSQL status and result of a standalone job by work or invocation ID.</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="id">The work identifier or invocation identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The job status receipt, or <see langword="null"/> when not found in <paramref name="tenant"/>.</returns>
    public async ValueTask<ServerJobStatusReceipt?> GetJobStatusAsync(
        string tenant,
        Guid id,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var row = await ServerWorkflowStore.ReadJobStatusRowAsync(this.dataSource, tenant, id, cancellationToken);
        if (row is not { } job)
        {
            return null;
        }

        Guid invocationId = job.InvocationId;
        Guid workId = job.WorkId;
        string payloadText = job.PayloadText;
        short? outcomeKind = job.OutcomeKind;
        string? resultRef = job.ResultRef;
        string? reason = job.Reason;
        bool hasLease = job.HasLease;

        var payload = string.IsNullOrWhiteSpace(payloadText)
            ? null
            : JsonSerializer.Deserialize<DispatchedGrantPayload>(payloadText, WireOptions);
        if (payload is not null && !string.IsNullOrEmpty(payload.Kind) && !string.Equals(payload.Kind, "job", StringComparison.Ordinal))
        {
            return null;
        }

        string status = outcomeKind switch
        {
            1 => "Succeeded",
            2 => "Failed",
            3 => "Cancelled",
            4 => "ReviewRequired",
            5 => "Superseded",
            _ => hasLease ? "Running" : "Pending",
        };

        object? parsedResult = null;
        if (outcomeKind == 1)
        {
            using var doc = JsonDocument.Parse(string.IsNullOrWhiteSpace(resultRef) ? "{}" : resultRef);
            parsedResult = doc.RootElement.Clone();
        }

        return new ServerJobStatusReceipt
        {
            WorkId = workId,
            InvocationId = invocationId,
            Tenant = tenant,
            JobName = payload?.JobName ?? "unknown",
            JobVersion = payload?.JobVersion ?? 1,
            Status = status,
            Result = parsedResult,
            Reason = reason,
        };
    }

    /// <summary>Starts a durable workflow run (or returns the existing snapshot on idempotent replay).</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="request">The workflow start request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed initial workflow snapshot.</returns>
    public ValueTask<ServerWorkflowSnapshot> StartWorkflowAsync(
        string tenant,
        ServerWorkflowStartRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        var validatedInitial = this.ValidateAndPrepareStateEnvelope(request.InitialState);
        return this.StartWorkflowPreValidatedAsync(tenant, request, validatedInitial, cancellationToken);
    }

    internal ValueTask<ServerWorkflowSnapshot> StartLocalWorkflowAsync(
        string tenant,
        ServerWorkflowStartRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        var validatedInitial = this.ValidateAndPrepareStateEnvelope(request.InitialState);
        return this.StartWorkflowPreValidatedAsync(tenant, request, validatedInitial, cancellationToken, allowCrossDomainForwarding: false);
    }

    private bool TryResolvePeerTargetDomain(string scope, out string targetDomain)
    {
        if (this.options.PeerDomainEndpoints.Count > 0)
        {
            string derived = WorkflowKernel.DeriveExecutionDomain(scope, this.options.DomainId);
            if (!string.Equals(derived, this.options.DomainId, StringComparison.Ordinal) &&
                this.options.PeerDomainEndpoints.ContainsKey(derived))
            {
                targetDomain = derived;
                return true;
            }
        }

        targetDomain = string.Empty;
        return false;
    }

    internal static Guid DeriveCrossDomainSourceRunId(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope)
    {
        string canonical = string.Create(
            CultureInfo.InvariantCulture,
            $"xdom|{tenant.Length}:{tenant}|{workflowName.Length}:{workflowName}|{workflowVersion}|{scope.Length}:{scope}");
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(canonical), hash);
        Span<byte> guidBytes = stackalloc byte[16];
        hash[..16].CopyTo(guidBytes);
        guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50);
        guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80);
        return new Guid(guidBytes, bigEndian: true);
    }

    private async ValueTask<ServerWorkflowSnapshot> BeginCrossDomainWorkflowStartAsync(
        string tenant,
        string targetDomain,
        ServerWorkflowStartRequest request,
        CancellationToken cancellationToken)
    {
        Guid sourceRunId = DeriveCrossDomainSourceRunId(tenant, request.WorkflowName, request.WorkflowVersion, request.Scope);
        var payload = new CrossDomainWorkflowStartPayload(
            tenant,
            request.WorkflowName,
            request.WorkflowVersion,
            request.Scope,
            request.DeploymentId,
            request.OperationKey,
            request.InitialState);
        string payloadJson = JsonSerializer.Serialize(payload, WireOptions);
        string contractDigest = string.Create(CultureInfo.InvariantCulture, $"{request.WorkflowName}:{request.WorkflowVersion}");
        try
        {
            _ = await CrossDomainRelayAndEpochRouting.BeginCrossDomainInvocationAsync(
                this.dataSource,
                this.options.DomainId,
                targetDomain,
                sourceRunId,
                sourceRunId,
                sourceEpoch: 1,
                contractDigest,
                payloadJson,
                cancellationToken);
        }
        catch (InvalidOperationException ex) when (ex.Message.Contains("Conflicting cross-domain invocation", StringComparison.Ordinal))
        {
            throw new DeploymentConflictException("Workflow scope already belongs to another start request.");
        }

        this.CrossDomainRelayWake?.Invoke();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        var stored = await TryReadCrossDomainForwardedRunOnConnectionAsync(
            connection,
            tenant,
            request.WorkflowName,
            request.WorkflowVersion,
            request.Scope,
            checkKey: request.OperationKey is not null,
            request.OperationKey,
            cancellationToken);
        if (stored is not null)
        {
            return stored;
        }

        DateTimeOffset now = this.clock.GetUtcNow();
        return new ServerWorkflowSnapshot
        {
            RunId = sourceRunId,
            Tenant = tenant,
            WorkflowName = request.WorkflowName,
            WorkflowVersion = request.WorkflowVersion,
            Scope = request.Scope,
            DeploymentId = request.DeploymentId ?? "default",
            GraphDigest = EmptyGraphDigest,
            Generation = 1,
            Revision = 1,
            Status = ServerWorkflowRunStatus.Running,
            CurrentNode = null,
            State = request.InitialState,
            StartedAtUtc = now,
            UpdatedAtUtc = now,
        };
    }

    private async ValueTask<ServerWorkflowSnapshot> StartWorkflowPreValidatedAsync(
        string tenant,
        ServerWorkflowStartRequest request,
        ValidatedStateEnvelope validatedInitial,
        CancellationToken cancellationToken,
        bool allowCrossDomainForwarding = true)
    {
        request = BindStartContent(request);
        if (allowCrossDomainForwarding && this.TryResolvePeerTargetDomain(request.Scope, out string targetDomain))
        {
            return await this.BeginCrossDomainWorkflowStartAsync(tenant, targetDomain, request, cancellationToken);
        }

        if (this.knownStartedRuns.ContainsKey((tenant, request.WorkflowName, request.WorkflowVersion, request.Scope)))
        {
            var existing = await this.QueryStartedRunAsync(
                tenant, request.WorkflowName, request.WorkflowVersion, request.Scope, request.OperationKey, cancellationToken);
            if (existing is not null)
            {
                return existing;
            }
        }

        var binding = await this.ResolveWorkflowBindingAsync(tenant, request.WorkflowName, request.WorkflowVersion, request.DeploymentId, cancellationToken);
        if (binding.Table is null &&
            await this.TryStartPublishedAsync(tenant, request, validatedInitial, cancellationToken) is { } published)
        {
            return published;
        }

        SpeculativeContinuationV1 continuation;
        if (request.PrecomputedStart is not null && request.PrecomputedStart.ExpectedRunRevision == 0)
        {
            var snappedLoops = SnapshotLoopIterations(request.PrecomputedStart.LoopIterations);
            continuation = ReferenceEquals(snappedLoops, request.PrecomputedStart.LoopIterations)
                ? request.PrecomputedStart
                : request.PrecomputedStart with { LoopIterations = snappedLoops };
        }
        else if (this.remoteBindings.TrySynthesizeWorkflowStart(
                     tenant,
                     binding.DeploymentId,
                     request.WorkflowName,
                     request.WorkflowVersion,
                     request.InitialState,
                     validatedInitial.Payload,
                     out var synthesizedStart))
        {
            continuation = synthesizedStart;
        }
        else
        {
            var evalResult = await this.remoteBindings.EvaluateItemAsync(
                tenant,
                binding.DeploymentId,
                binding.GraphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = "0",
                    EvaluateKind = BindingEvaluateKindV1.WorkflowStart,
                    WorkflowName = request.WorkflowName,
                    WorkflowVersion = request.WorkflowVersion,
                    ExpectedRunRevision = 0,
                    CurrentState = request.InitialState,
                    Arguments = [],
                    LoopIterations = EmptyLoopIterations,
                    EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);
            if (!evalResult.Succeeded || evalResult.Continuation is null)
            {
                throw new InvalidOperationException(
                    $"Workflow start binding evaluation failed: {evalResult.ErrorCode} {evalResult.ErrorMessage}".Trim());
            }

            continuation = evalResult.Continuation;
        }

        ValidatedStateEnvelope validatedNext;
        if (ReferenceEquals(continuation.NextState, request.InitialState))
        {
            validatedNext = validatedInitial;
        }
        else if (continuation.NextState is { Payload: JsonElement nextPayload } nextEnv &&
                 nextEnv.SchemaVersion == request.InitialState.SchemaVersion &&
                 nextEnv.MaxInlineBytes == request.InitialState.MaxInlineBytes &&
                 string.Equals(nextEnv.SchemaId, request.InitialState.SchemaId, StringComparison.Ordinal) &&
                 string.Equals(nextEnv.Encoding, request.InitialState.Encoding, StringComparison.Ordinal) &&
                 string.Equals(nextEnv.Digest, request.InitialState.Digest, StringComparison.Ordinal) &&
                 JsonMarshal.GetRawUtf8Value(validatedInitial.Payload).SequenceEqual(JsonMarshal.GetRawUtf8Value(nextPayload)))
        {
            validatedNext = new ValidatedStateEnvelope(nextPayload, validatedInitial.IsCompactInline);
        }
        else
        {
            validatedNext = this.ValidateAndPrepareStateEnvelope(continuation.NextState);
        }

        return await this.CommitNewWorkflowRunAsync(
            tenant,
            request.WorkflowName,
            request.WorkflowVersion,
            request.Scope,
            request.OperationKey,
            binding,
            continuation,
            validatedNext,
            initialSignal: null,
            request.AdmissionDeadline,
            cancellationToken);
    }

    /// <summary>
    /// Binds the operation key of a start to the content of the start (U-17). The stored key is the key of the caller,
    /// then <see cref="StartContentMark"/>, then the SHA-256 of the start without its key: its initial state, deployment
    /// and <c>precomputedStart</c>. So an identical start finds its run and gets the first receipt, and a start with the
    /// same key and changed content finds another stored key and conflicts. A start with no key is not bound.
    /// </summary>
    internal static ServerWorkflowStartRequest BindStartContent(ServerWorkflowStartRequest request)
    {
        if (request.OperationKey is not { } key)
        {
            return request;
        }

        byte[] content = JsonSerializer.SerializeToUtf8Bytes(request with { OperationKey = null }, WireOptions);
        return request with { OperationKey = key + StartContentMark + Convert.ToHexStringLower(SHA256.HashData(content)) };
    }

    /// <summary>
    /// Marks the end of the lifecycle of the host: its stop has run, gracefully or cut short (U-18). From now on the
    /// step loop commits no outcome of a step that was in flight, because a transport error after the disposal of the
    /// executor is not a business outcome. The step keeps its lease, and the next owner recovers it from that lease.
    /// </summary>
    internal void MarkLifecycleStopped()
    {
        Volatile.Write(ref this.lifecycleStopped, 1);
        this.Detached.Cancellation.Cancel();
    }

    /// <summary>
    /// Waits for the detached work of the kernels and of the wake timer: the lane drains, the busy retries and the due-wait
    /// sweeps. The mark of the stop ends their waits, so none of them acts for a stopped host (U-18).
    /// </summary>
    internal Task WaitForDetachedTasksAsync(CancellationToken cancellationToken) =>
        this.Detached.DrainAsync().WaitAsync(cancellationToken);

    /// <summary>Gets the owner of the detached work of the kernels and of the wake timer.</summary>
    internal EmbeddedWorkflowKernelService.KernelGeneration Detached { get; } = new();

    /// <summary>Gets a value indicating whether the host stopped or its executor is disposed, so that no step outcome commits.</summary>
    private bool HostStopped =>
        Volatile.Read(ref this.lifecycleStopped) != 0 || this.stepExecutor.IsDisposed;

    /// <summary>The text between the operation key of a start and the digest of its content in the stored key.</summary>
    internal const string StartContentMark = "#content-sha256:";

    private static bool StoredOperationKeyMatches(string? storedKey, string? expectedKey)
    {
        if (storedKey is null)
        {
            return expectedKey is null;
        }

        if (expectedKey is null)
        {
            return false;
        }

        if (storedKey.Contains(StartContentMark, StringComparison.Ordinal))
        {
            return string.Equals(storedKey, expectedKey, StringComparison.Ordinal);
        }

        int mark = expectedKey.IndexOf(StartContentMark, StringComparison.Ordinal);
        ReadOnlySpan<char> callerKey = mark >= 0 ? expectedKey.AsSpan(0, mark) : expectedKey.AsSpan();
        return callerKey.Equals(storedKey.AsSpan(), StringComparison.Ordinal);
    }

    // Bind this endpoint's key to the immutable input as well as the unique tenant/workflow/scope.
    // The caller can choose a fresh transport deadline when reconciling an ambiguous result.
    internal async ValueTask<ServerWorkflowSnapshot> StartWithDeadlineAsync(
        string tenant, ServerWorkflowStartRequest request, DateTimeOffset deadline, CancellationToken cancellationToken)
    {
        string identity = "start-v1:" + Convert.ToHexStringLower(
            SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(request, WireOptions)));
        var snapshot = await this.StartWorkflowAsync(
            tenant, request with { OperationKey = identity, AdmissionDeadline = deadline }, cancellationToken);
        if (this.TryResolvePeerTargetDomain(request.Scope, out _))
        {
            return snapshot;
        }

        string? storedKey = await ServerWorkflowStore.ReadRunOperationKeyAsync(this.dataSource, tenant, snapshot.RunId, cancellationToken);
        string bound = BindStartContent(request with { OperationKey = identity }).OperationKey!;
        if (!StoredOperationKeyMatches(storedKey, bound))
        {
            throw new DeploymentConflictException("Workflow scope already belongs to another start request.");
        }

        return snapshot;
    }

    /// <summary>
    /// Starts a batch of durable workflow runs concurrently (<c>POST /bifrost/v1/workflows:start-batch</c>),
    /// coalescing admission into batched kernel commits while returning snapshots ordered to match <paramref name="requests"/>.
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="requests">The batch of workflow start requests.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed initial workflow snapshots in request order.</returns>
    public async ValueTask<IReadOnlyList<ServerWorkflowSnapshot>> StartWorkflowBatchAsync(
        string tenant,
        IReadOnlyList<ServerWorkflowStartRequest> requests,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(requests);
        int count = requests.Count;
        if (count == 0)
        {
            return [];
        }

        var validated = new ValidatedStateEnvelope[count];
        for (int i = 0; i < count; i++)
        {
            var item = requests[i];
            ArgumentNullException.ThrowIfNull(item);
            ArgumentException.ThrowIfNullOrWhiteSpace(item.WorkflowName);
            ArgumentException.ThrowIfNullOrWhiteSpace(item.Scope);
            validated[i] = this.ValidateAndPrepareStateEnvelope(item.InitialState);
        }

        if (count == 1)
        {
            return [await this.StartWorkflowPreValidatedAsync(tenant, requests[0], validated[0], cancellationToken)];
        }

        var tasks = new Task<ServerWorkflowSnapshot>[count];
        for (int i = 0; i < count; i++)
        {
            tasks[i] = this.StartWorkflowPreValidatedAsync(tenant, requests[i], validated[i], cancellationToken).AsTask();
        }

        return await Task.WhenAll(tasks);
    }

    /// <summary>
    /// Atomically starts a workflow run with an initial signal or delivers the signal to the existing active run
    /// (<c>POST /bifrost/v1/workflows:signal-with-start</c>).
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="request">The atomic signal-with-start request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated workflow snapshot.</returns>
    public async ValueTask<ServerWorkflowSnapshot> SignalWithStartWorkflowAsync(
        string tenant,
        ServerWorkflowSignalWithStartRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        var validatedInitial = this.ValidateAndPrepareStateEnvelope(request.InitialState);

        var existing = await this.QueryWorkflowStateAsync(tenant, request.WorkflowName, request.WorkflowVersion, request.Scope, cancellationToken);
        if (existing is null)
        {
            var binding = await this.ResolveWorkflowBindingAsync(tenant, request.WorkflowName, request.WorkflowVersion, request.DeploymentId, cancellationToken);
            var signal = new ServerWorkflowSignalRequest
            {
                SignalName = request.SignalName,
                DeduplicationId = request.SignalDeduplicationId,
                Payload = request.SignalPayload,
            };
            if (binding.Table is null &&
                await this.TryStartPublishedAsync(tenant, ToPublishedStart(request), validatedInitial, cancellationToken, signal) is { } published)
            {
                return published.Status == ServerWorkflowRunStatus.Waiting
                    ? await this.DrainBufferedSignalsAsync(tenant, request.WorkflowName, request.WorkflowVersion, request.Scope, cancellationToken) ?? published
                    : published;
            }

            SpeculativeContinuationV1 startContinuation;
            ValidatedStateEnvelope validatedStartNext;
            if (this.remoteBindings.TrySynthesizeWorkflowStart(
                    tenant,
                    binding.DeploymentId,
                    request.WorkflowName,
                    request.WorkflowVersion,
                    request.InitialState,
                    validatedInitial.Payload,
                    out var synthesizedStart))
            {
                startContinuation = synthesizedStart;
                validatedStartNext = validatedInitial;
            }
            else
            {
                var startEval = await this.remoteBindings.EvaluateItemAsync(
                    tenant,
                    binding.DeploymentId,
                    binding.GraphDigest,
                    new BindingEvaluateItemV1
                    {
                        ItemId = Guid.CreateVersion7().ToString("N"),
                        EvaluateKind = BindingEvaluateKindV1.WorkflowStart,
                        WorkflowName = request.WorkflowName,
                        WorkflowVersion = request.WorkflowVersion,
                        ExpectedRunRevision = 0,
                        CurrentState = request.InitialState,
                        Arguments = [],
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                    },
                    cancellationToken);
                if (!startEval.Succeeded || startEval.Continuation is null)
                {
                    throw new InvalidOperationException($"SignalWithStart initial evaluation failed: {startEval.ErrorMessage}");
                }

                startContinuation = startEval.Continuation;
                validatedStartNext = this.ValidateAndPrepareStateEnvelope(startContinuation.NextState);
            }

            var created = await this.CommitNewWorkflowRunAsync(
                tenant,
                request.WorkflowName,
                request.WorkflowVersion,
                request.Scope,
                request.SignalDeduplicationId,
                binding,
                startContinuation,
                validatedStartNext,
                signal,
                admissionDeadline: null,
                cancellationToken);
            if (created.Status == ServerWorkflowRunStatus.Waiting)
            {
                return await this.DrainBufferedSignalsAsync(tenant, request.WorkflowName, request.WorkflowVersion, request.Scope, cancellationToken)
                    ?? created;
            }

            return created;
        }

        return await this.SignalWorkflowAsync(
            tenant,
            request.WorkflowName,
            request.WorkflowVersion,
            request.Scope,
            new ServerWorkflowSignalRequest
            {
                SignalName = request.SignalName,
                DeduplicationId = request.SignalDeduplicationId,
                Payload = request.SignalPayload,
            },
            cancellationToken);
    }

    /// <summary>Delivers or FIFO-buffers an external signal on an existing workflow run.</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="signal">The signal payload and deduplication key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated workflow snapshot.</returns>
    public ValueTask<ServerWorkflowSnapshot> SignalWorkflowAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowSignalRequest signal,
        CancellationToken cancellationToken = default) =>
        this.SignalWorkflowCoreAsync(
            tenant,
            workflowName,
            workflowVersion,
            scope,
            signal,
            requiredAwakeableGeneration: null,
            cancellationToken);

    private async ValueTask<ServerWorkflowSnapshot> SignalWorkflowCoreAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowSignalRequest signal,
        long? requiredAwakeableGeneration,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.SignalName);
        ArgumentException.ThrowIfNullOrWhiteSpace(signal.DeduplicationId);

        return await this.DeliverServerSignalAsync(
            tenant, workflowName, workflowVersion, scope, signal, requiredAwakeableGeneration, cancellationToken);
    }

    /// <summary>
    /// Reads the latest committed <c>U-7</c> workflow state directly from PostgreSQL without acquiring a key turn or lock.
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The latest committed <see cref="ServerWorkflowSnapshot"/>, or <see langword="null"/> if absent.</returns>
    public ValueTask<ServerWorkflowSnapshot?> QueryWorkflowStateAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        return this.ReadRunAsync(tenant, workflowName, workflowVersion, scope, checkKey: false, operationKey: null, cancellationToken);
    }

    /// <summary>
    /// Reads the run that a start found already stored for its scope, in the same one statement as
    /// <see cref="QueryWorkflowStateAsync"/>. A start that names an operation key is content-checked (U-17): it gets
    /// the stored run only when the run was started with the same key. Another key, or a run started without a key,
    /// is a conflict, so a changed request is never answered with the run of another request.
    /// </summary>
    /// <exception cref="DeploymentConflictException">The stored run belongs to another start request.</exception>
    internal ValueTask<ServerWorkflowSnapshot?> QueryStartedRunAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string? operationKey,
        CancellationToken cancellationToken) =>
        this.ReadRunAsync(tenant, workflowName, workflowVersion, scope, checkKey: operationKey is not null, operationKey, cancellationToken);

    private async ValueTask<ServerWorkflowSnapshot?> ReadRunAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        bool checkKey,
        string? operationKey,
        CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        var row = await ServerWorkflowStore.ReadRunRowAsync(
            connection,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            cancellationToken);
        if (row is not { } run)
        {
            if (this.TryResolvePeerTargetDomain(scope, out _))
            {
                return await TryReadCrossDomainForwardedRunOnConnectionAsync(
                    connection,
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    checkKey,
                    operationKey,
                    cancellationToken);
            }

            return null;
        }

        if (checkKey && !StoredOperationKeyMatches(run.OperationKey, operationKey))
        {
            throw new DeploymentConflictException("Workflow scope already belongs to another start request.");
        }

        var envelope = DeserializeStoredStateEnvelope(run.StateJson)
            ?? throw new InvalidOperationException("Stored workflow state_envelope could not be deserialized.");

        return new ServerWorkflowSnapshot
        {
            RunId = run.RunId,
            Tenant = tenant,
            WorkflowName = workflowName,
            WorkflowVersion = workflowVersion,
            Scope = scope,
            DeploymentId = run.DeploymentId,
            GraphDigest = run.GraphDigest,
            Generation = run.Generation,
            Revision = run.Revision,
            Status = run.Status,
            CurrentNode = run.CurrentNode,
            State = envelope,
            StartedAtUtc = run.StartedAt,
            UpdatedAtUtc = run.UpdatedAt,
        };
    }

    private static async ValueTask<ServerWorkflowSnapshot?> TryReadCrossDomainForwardedRunOnConnectionAsync(
        NpgsqlConnection connection,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        bool checkKey,
        string? operationKey,
        CancellationToken cancellationToken)
    {
        Guid sourceRunId = DeriveCrossDomainSourceRunId(tenant, workflowName, workflowVersion, scope);
        var row = await ServerWorkflowStore.ReadCrossDomainForwardedRunRowAsync(connection, sourceRunId, cancellationToken);
        if (row is not { } forwarded)
        {
            return null;
        }

        short state = forwarded.State;
        string reqJson = forwarded.RequestJson;
        string? replyJson = forwarded.ReplyJson;
        DateTimeOffset createdAt = forwarded.CreatedAt;
        DateTimeOffset updatedAt = forwarded.UpdatedAt;

        CrossDomainRelayAndEpochRouting.TryParseWorkflowStartPayload(reqJson, out CrossDomainWorkflowStartPayload? startPayload);
        if (checkKey &&
            !StoredOperationKeyMatches(startPayload?.OperationKey, operationKey))
        {
            throw new DeploymentConflictException("Workflow scope already belongs to another start request.");
        }

        if (state == 1 && !string.IsNullOrEmpty(replyJson))
        {
            ServerWorkflowSnapshot? settled = JsonSerializer.Deserialize<ServerWorkflowSnapshot>(replyJson, WireOptions);
            if (settled is not null)
            {
                return settled;
            }
        }

        return new ServerWorkflowSnapshot
        {
            RunId = sourceRunId,
            Tenant = tenant,
            WorkflowName = workflowName,
            WorkflowVersion = workflowVersion,
            Scope = scope,
            DeploymentId = startPayload?.DeploymentId ?? "default",
            GraphDigest = EmptyGraphDigest,
            Generation = 1,
            Revision = 1,
            Status = ServerWorkflowRunStatus.Running,
            CurrentNode = null,
            State = startPayload?.InitialState ?? new StateEnvelopeV1
            {
                SchemaVersion = 1,
                SchemaId = "bifrost/cross-domain-pending",
                Encoding = "application/json",
                MaxInlineBytes = 262144,
                Payload = default,
            },
            StartedAtUtc = createdAt,
            UpdatedAtUtc = updatedAt,
        };
    }

    /// <summary>
    /// Durably attaches to <c>(tenant, workflowName, workflowVersion, scope)</c> until the run reaches a terminal
    /// or <c>ReviewRequired</c> state in PostgreSQL, surviving server restarts seamlessly.
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="scope">The workflow run scope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The settled workflow snapshot, or <see langword="null"/> if the run does not exist.</returns>
    public async ValueTask<ServerWorkflowSnapshot?> AttachWorkflowAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default)
    {
        var waiterKey = (tenant, workflowName, workflowVersion, scope);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var current = await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
            if (current is null || IsSettledForAttach(current.Status))
            {
                return current;
            }

            var tcs = this.attachWaiters.GetOrAdd(
                waiterKey,
                static _ => new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
            try
            {
                var recheck = await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
                if (recheck is null || IsSettledForAttach(recheck.Status))
                {
                    return recheck;
                }

                try
                {
                    await tcs.Task.WaitAsync(this.options.AttachPollInterval, cancellationToken);
                }
                catch (TimeoutException)
                {
                }
            }
            finally
            {
                if (this.attachWaiters.TryRemove(KeyValuePair.Create(waiterKey, tcs)))
                {
                    tcs.TrySetResult(false);
                }
            }
        }
    }

    internal ValueTask<AllocationOutcome> ExecuteDispatchedGrantAsync(
        AllocatedWorkGrant grant,
        CancellationToken cancellationToken,
        bool fromDispatcherWorker = true) =>
        this.ExecuteLaneGrantAsync(this.defaultLane, grant, cancellationToken, fromDispatcherWorker);

    /// <summary>Runs a grant that the dispatcher of a served pool claimed, in the lanes of that pool (DR-12).</summary>
    /// <param name="pool">The served pool of the dispatcher.</param>
    /// <param name="grant">The grant.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The outcome of the grant.</returns>
    internal ValueTask<AllocationOutcome> ExecutePoolGrantAsync(string pool, AllocatedWorkGrant grant, CancellationToken cancellationToken) =>
        this.ExecuteLaneGrantAsync(this.LaneOf(pool), grant, cancellationToken, fromDispatcherWorker: true);

    /// <summary>Gives the effect id that the worker sees for a step: the effect scope of the step, or the invocation of the grant.</summary>
    private static Guid EffectIdOf(DispatchedGrantPayload payload, Guid invocationId) =>
        payload.ParsedEffectId != Guid.Empty
            ? payload.ParsedEffectId
            : (payload.HasParsedEffectId
                ? Guid.Empty
                : (Guid.TryParse(payload.EffectScope, out Guid parsedEffect) ? parsedEffect : invocationId));

    /// <summary>
    /// Runs a grant in the lanes of a pool. When the host faults in a step of a run, for example because its database
    /// connection breaks, the lease stays as it is and the recovery runs the step again when the lease ends. A settled
    /// work item would leave the run with no owner.
    /// </summary>
    private async ValueTask<AllocationOutcome> ExecuteLaneGrantAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        CancellationToken cancellationToken,
        bool fromDispatcherWorker)
    {
        try
        {
            return await this.ExecuteLaneGrantCoreAsync(lane, grant, cancellationToken, fromDispatcherWorker);
        }
        catch (Exception error) when (!cancellationToken.IsCancellationRequested && (grant.KernelLease || grant.WorkflowStep))
        {
            StepFaulted(this.Logger, grant.InvocationId, error);
            return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "StepFaulted");
        }
    }

    private async ValueTask<AllocationOutcome> ExecuteLaneGrantCoreAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        CancellationToken cancellationToken,
        bool fromDispatcherWorker)
    {
        if (grant.Lease is not { } lease)
        {
            return new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "MissingLeasePayload");
        }

        DispatchedGrantPayload? payload = null;
        if (grant.ResidentPayload is DispatchedGrantPayload directPayload)
        {
            grant.ResidentPayload = null;
            payload = directPayload;
        }
        else if (!this.TryTakeResidentGrantPayload(grant.InvocationId, out payload))
        {
            if (string.IsNullOrWhiteSpace(lease.Payload))
            {
                grant.WorkflowStep = true;
                payload = await this.TryHydrateCarrierStepPayloadFromRunAsync(
                    grant.Tenant,
                    grant.InvocationId,
                    grant.WorkId,
                    grant.KernelLease,
                    stub: null,
                    cancellationToken);
                if (payload is null)
                {
                    await this.LeaveLanesAsync(lane, grant, grant, lease, fromDispatcherWorker);
                    return new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "WorkflowRunNotRunning");
                }
            }
            else
            {
                try
                {
                    payload = ParseDispatchedGrantPayloadForExecution(lease.Payload, grant.InvocationId, this.SharedStandaloneJobScope);
                }
                catch (JsonException)
                {
                    await this.LeaveLanesAsync(lane, grant, grant, lease, fromDispatcherWorker);
                    return new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "MalformedLeasePayload");
                }
            }
        }

        if (payload is null)
        {
            await this.LeaveLanesAsync(lane, grant, grant, lease, fromDispatcherWorker);
            return new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "NullLeasePayload");
        }

        grant.WorkflowStep = payload.Kind is "workflow-step" or RestingRunKind;
        if (string.Equals(payload.Kind, "workflow-step", StringComparison.Ordinal) &&
            payload.ContinuationContext is null &&
            !string.IsNullOrWhiteSpace(payload.WorkflowName) &&
            !string.IsNullOrWhiteSpace(payload.WorkflowScope))
        {
            payload = await this.TryHydrateCarrierStepPayloadFromRunAsync(
                grant.Tenant,
                grant.InvocationId,
                grant.WorkId,
                grant.KernelLease,
                payload,
                cancellationToken);
            if (payload is null)
            {
                await this.LeaveLanesAsync(lane, grant, grant, lease, fromDispatcherWorker);
                return new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "WorkflowRunNotRunning");
            }
        }

        if (string.Equals(payload.Kind, "workflow-start", StringComparison.Ordinal))
        {
            if (payload.WorkflowStart is null)
            {
                return new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "MissingWorkflowStartPayload");
            }

            var started = await this.StartWorkflowAsync(grant.Tenant, payload.WorkflowStart, cancellationToken);
            this.ClearStoredAttemptCount(grant.Tenant, grant.InvocationId);
            string summaryJson = JsonSerializer.Serialize(
                new { started.RunId, started.Scope, started.Status },
                WireOptions);
            return new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: summaryJson);
        }

        var currentGrant = grant;
        var currentLease = lease;
        var currentPayload = payload;
        int carrierAttemptNumber = 0;
        if (!currentGrant.KernelLease)
        {
            int priorCarrierAttempts = currentGrant.RecoveredAttempt ?? 0;
            if (this.TryTakeStoredAttemptCount(currentGrant.Tenant, currentGrant.InvocationId, out int yieldedCarrierAttempt) &&
                yieldedCarrierAttempt > priorCarrierAttempts)
            {
                priorCarrierAttempts = yieldedCarrierAttempt;
            }

            carrierAttemptNumber = priorCarrierAttempts + 1;
        }

        int kernelAttemptNumber = currentGrant.KernelLease
            ? (currentGrant.RecoveredAttempt is { } recKernelAttempt
                ? recKernelAttempt + 1
                : (currentPayload.HydratePriorMemos && this.TryTakeStoredAttemptCount(currentGrant.Tenant, currentGrant.InvocationId, out int recoveredAttempt)
                    ? recoveredAttempt + 1
                    : 1))
            : 0;
        if (string.Equals(currentPayload.Kind, RestingRunKind, StringComparison.Ordinal))
        {
            var (rested, first) = await this.CommitRestingRunAsync(lane, grant, currentLease, currentPayload, fromDispatcherWorker, cancellationToken);
            if (first is not { } dispatched)
            {
                return rested;
            }

            grant.ActiveLeaseOverride = (dispatched.NextGrant.WorkId, dispatched.NextLease.LeaseId);
            currentGrant = dispatched.NextGrant;
            currentLease = dispatched.NextLease;
            currentPayload = dispatched.NextPayload;
            kernelAttemptNumber = 1;
            carrierAttemptNumber = 1;
        }

        var attempt = HttpStepExecutor.AttemptArtifacts.Rent();
        string? cachedWfName = null;
        int cachedWfVer = 0;
        string? cachedWfScope = null;
        string? cachedAddressScope = null;
        string? cachedJobName = null;
        int cachedJobVer = 0;
        string? cachedExecDigest = null;
        ActivatedJobExecutable? cachedExecutable = null;
        HttpStepExecutor.StepSession? openSession = null;
        bool omitSpeculativeEchoOnContinue = false;

        try
        {
            while (true)
            {
                int attemptNumber = currentGrant.KernelLease
                    ? kernelAttemptNumber
                    : carrierAttemptNumber;

                int workerAttempt = Math.Max(attemptNumber, currentPayload.Rollback?.CompensationAttempt ?? 0);
                Guid effectGuid = EffectIdOf(currentPayload, currentGrant.InvocationId);
                string? preFormattedEffectScope = currentPayload.ParsedEffectId != Guid.Empty
                    ? currentPayload.EffectScope
                    : (currentPayload.HasParsedEffectId || (effectGuid != currentGrant.InvocationId && currentPayload.EffectScope is { Length: 32 })
                        ? currentPayload.EffectScope
                        : null);
                string addressScope;
                if (!string.IsNullOrWhiteSpace(currentPayload.WorkflowName) && !string.IsNullOrWhiteSpace(currentPayload.WorkflowScope))
                {
                    int wfVer = currentPayload.EffectiveWorkflowVersion;
                    if (cachedAddressScope is null ||
                        cachedWfVer != wfVer ||
                        !string.Equals(cachedWfName, currentPayload.WorkflowName, StringComparison.Ordinal) ||
                        !string.Equals(cachedWfScope, currentPayload.WorkflowScope, StringComparison.Ordinal))
                    {
                        cachedWfName = currentPayload.WorkflowName;
                        cachedWfVer = wfVer;
                        cachedWfScope = currentPayload.WorkflowScope;
                        cachedAddressScope = FormatWorkflowAllocatorScope(cachedWfName, wfVer, cachedWfScope);
                    }

                    addressScope = cachedAddressScope;
                }
                else
                {
                    addressScope = currentPayload.WorkflowScope ?? this.SharedStandaloneJobScope;
                }

                long generation = Math.Max(1L, currentPayload.EffectiveGeneration);
                bool workflowStep = string.Equals(currentPayload.Kind, "workflow-step", StringComparison.Ordinal) &&
                    currentPayload.WorkflowName is not null &&
                    currentPayload.WorkflowScope is not null;
                var program = workflowStep
                    ? await this.ResolveProgramAsync(currentGrant.Tenant, currentPayload.DeploymentId, currentPayload.EffectiveGraphDigest, cancellationToken)
                    : null;
                if (workflowStep && program is null && ServerProgramPlanner.IsProgramDeployment(currentPayload.DeploymentId))
                {
                    return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "PortableProgramUnavailable");
                }

                string? effectiveDeploymentId;
                bool runDeploymentServes = true;
                string? routeRefusal = null;
                var contract = program?.JobContract(currentPayload.JobName, currentPayload.JobVersion);
                if (program is not null)
                {
                    var route = contract is { } pinned && this.deploymentRegistry is not null
                        ? await this.deploymentRegistry.RoutePortableStepAsync(currentGrant.Tenant, currentPayload.JobName, currentPayload.JobVersion, pinned, cancellationToken)
                        : JobRoute.Refused.NoDeployment;
                    (effectiveDeploymentId, routeRefusal) = route.Match<(string?, string?)>(
                        static (deploymentId, _) => (deploymentId, null),
                        static () => (null, RouteRefusalReason(JobRouteRefusal.NoDeployment)),
                        static refusal => (null, RouteRefusalReason(refusal)));
                    runDeploymentServes = false;
                }
                else if (string.IsNullOrWhiteSpace(currentPayload.DeploymentId))
                {
                    effectiveDeploymentId = this.deploymentRegistry is not null
                        ? await this.deploymentRegistry.TryResolveJobDeploymentForNewStartAsync(
                            currentGrant.Tenant,
                            currentPayload.JobName,
                            currentPayload.JobVersion,
                            null,
                            cancellationToken)
                        : null;
                }
                else if (this.deploymentRegistry is not null)
                {
                    var route = await this.deploymentRegistry.RouteStepAsync(
                        currentGrant.Tenant,
                        currentPayload.DeploymentId,
                        currentPayload.JobName,
                        currentPayload.JobVersion,
                        cancellationToken);
                    (string? routedId, runDeploymentServes, routeRefusal) = route.Match<(string?, bool, string?)>(
                        static (deploymentId, runDeployment) => (deploymentId, runDeployment, null),
                        static () => (null, true, null),
                        static refusal => (null, false, RouteRefusalReason(refusal)));
                    effectiveDeploymentId = routedId ?? currentPayload.DeploymentId;
                    if (!workflowStep && routeRefusal is null)
                    {
                        if (!runDeploymentServes)
                        {
                            routeRefusal = RouteRefusalReason(JobRouteRefusal.ContractMismatch);
                        }
                        else if (routedId is null && this.deploymentRegistry.FetchHandler?.Tenant == currentGrant.Tenant)
                        {
                            routeRefusal = RouteRefusalReason(JobRouteRefusal.NoDeployment);
                        }
                    }
                }
                else
                {
                    effectiveDeploymentId = currentPayload.DeploymentId;
                }

                if (program is null && routeRefusal is null && !string.IsNullOrWhiteSpace(effectiveDeploymentId) &&
                    this.deploymentRegistry is { FetchHandler: not null } registry)
                {
                    contract = registry.FetchJobContract(
                        currentGrant.Tenant, effectiveDeploymentId, currentPayload.JobName, currentPayload.JobVersion);
                }

                if (routeRefusal is null && currentPayload.FetchBindingDigest is { } admitted &&
                    (contract is null || admitted != this.deploymentRegistry?.FetchHandler?.Digest))
                {
                    routeRefusal = RouteRefusalReason(JobRouteRefusal.ContractMismatch);
                }

                var continuationContext = program is null && runDeploymentServes ? currentPayload.ContinuationContext : null;

                string effectiveGraphDigest = currentPayload.EffectiveGraphDigest;
                if (cachedExecutable is null ||
                    cachedJobVer != currentPayload.JobVersion ||
                    !string.Equals(cachedJobName, currentPayload.JobName, StringComparison.Ordinal) ||
                    !string.Equals(cachedExecDigest, effectiveGraphDigest, StringComparison.Ordinal))
                {
                    cachedJobName = currentPayload.JobName;
                    cachedJobVer = currentPayload.JobVersion;
                    cachedExecDigest = effectiveGraphDigest;
                    cachedExecutable = this.GetOrCreateActivatedExecutable(cachedJobName, cachedJobVer, effectiveGraphDigest);
                }

                var stepRequest = new StepExecutionRequest
                {
                    Address = new DispatchAddress(currentGrant.Tenant, addressScope, generation, currentGrant.InvocationId),
                    WorkId = currentGrant.WorkId,
                    LeaseId = currentLease.LeaseId,
                    AttemptId = currentLease.LeaseId,
                    EffectId = effectGuid,
                    ActivationId = effectiveDeploymentId ?? "server-v1",
                    GraphDigest = effectiveGraphDigest,
                    Executable = cachedExecutable,
                    OperationKey = currentPayload.OperationKey,
                    InputSchema = currentPayload.RequestSchemaId ?? contract?.RequestSchemaId ?? "bifrost.json",
                    InputUtf8 = ReadOnlyMemory<byte>.Empty,
                    ResultSchema = contract?.ResultSchemaId ?? "bifrost.json",
                    ExecutionDeadline = currentLease.ExpiresAt,
                    ExecutionBudget = this.options.StepLeaseDuration,
                    ExpectedRunRevision = currentPayload.ContinuationContext?.ExpectedRunRevision,
                };

                bool checkSuccessInBatch = !workflowStep && fromDispatcherWorker;
                bool checkSuccessInLane = (workflowStep && currentGrant.KernelLease) || checkSuccessInBatch;
                attempt.Reset();

                if (openSession is not null &&
                    (!workflowStep ||
                     (continuationContext is null && program is null) ||
                     routeRefusal is not null ||
                     openSession.IsPastMaxAge ||
                     !string.Equals(openSession.DeploymentId, effectiveDeploymentId, StringComparison.Ordinal)))
                {
                    await openSession.ReleaseToPoolOrDisposeAsync();
                    openSession = null;
                    omitSpeculativeEchoOnContinue = false;
                }

                StepExecutionOutcome stepOutcome;
                if (routeRefusal is not null)
                {
                    stepOutcome = new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: routeRefusal),
                    };
                }
                else if (program is not null && IsAdmittedPastDeadline(program, currentPayload, currentGrant, attemptNumber))
                {
                    stepOutcome = new StepExecutionOutcome
                    {
                        Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "DeadlineElapsed"),
                    };
                }
                else if (openSession is not null && program is null)
                {
                    bool omitEcho = omitSpeculativeEchoOnContinue &&
                        attemptNumber == 1 &&
                        !currentPayload.HydratePriorMemos;
                    omitSpeculativeEchoOnContinue = false;
                    (stepOutcome, bool keepOpen) = await openSession.ContinueAsync(
                        stepRequest,
                        attemptNumber,
                        continuationContext!,
                        currentPayload.Input,
                        checkSuccessInLane,
                        attempt,
                        cancellationToken,
                        hydratePriorMemos: currentPayload.HydratePriorMemos,
                        preFormattedEffectScope: preFormattedEffectScope,
                        omitSpeculativeEcho: omitEcho);
                    if (!keepOpen)
                    {
                        await openSession.ReleaseToPoolOrDisposeAsync();
                        openSession = null;
                    }
                }
                else
                {
                    bool canReuseSession = this.stepExecutor.CanUseReusableStepSession(
                        currentGrant.Tenant,
                        effectiveDeploymentId);
                    using var limit = program is not null && AuthoredTimeoutOf(program, currentPayload) is { } authored
                        ? new CancellationTokenSource(authored < LongestTimer ? authored : LongestTimer, this.clock)
                        : null;
                    using var limited = limit is null ? null : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, limit.Token);
                    var attemptToken = limited?.Token ?? cancellationToken;
                    try
                    {
                        if (canReuseSession ||
                            (workflowStep &&
                             this.stepExecutor.CanUseFusedStepSession(
                                 currentGrant.Tenant,
                                 effectiveDeploymentId,
                                 continuationContext)))
                        {
                            (stepOutcome, openSession) = await this.stepExecutor.ExecuteOrOpenSessionAsync(
                                stepRequest,
                                workerAttempt,
                                effectiveDeploymentId,
                                workflowStep ? continuationContext : null,
                                currentPayload.Input,
                                checkSuccessInLane,
                                attempt,
                                attemptToken,
                                hydratePriorMemos: currentPayload.HydratePriorMemos,
                                preFormattedEffectScope: preFormattedEffectScope,
                                reusableSession: canReuseSession,
                                heldSession: openSession,
                                holdForRun: program is not null && canReuseSession);
                        }
                        else
                        {
                            if (openSession is not null)
                            {
                                await openSession.ReleaseToPoolOrDisposeAsync();
                                openSession = null;
                            }

                            stepOutcome = await this.stepExecutor.ExecuteCoreInternalAsync(
                                stepRequest,
                                workerAttempt,
                                effectiveDeploymentId,
                                continuationContext,
                                currentPayload.Input,
                                checkSuccessInLane,
                                attempt,
                                attemptToken,
                                hydratePriorMemos: currentPayload.HydratePriorMemos,
                                preFormattedEffectScope: preFormattedEffectScope);
                        }
                    }
                    catch (OperationCanceledException) when (limit is { IsCancellationRequested: true } && !cancellationToken.IsCancellationRequested)
                    {
                        openSession = null;
                        attempt.Reset();
                        stepOutcome = await this.stepExecutor.QuarantineOrFailAsync(stepRequest, "ExecutionDeadlineElapsed", cancellationToken, attempt);
                    }
                }

                var speculative = attempt.Continuation;
                if (this.HostStopped)
                {
                    return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "HostStopped");
                }

                if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.Superseded)
                {
                    await this.LeaveLanesAsync(lane, grant, currentGrant, currentLease, fromDispatcherWorker);
                    return stepOutcome.Outcome;
                }

                bool attemptEnded = true;
                if (workflowStep && attempt.ResultLost && stepOutcome.Outcome.Kind == AllocationOutcomeKind.Failed)
                {
                    (var endedLease, bool effectOpen) = await this.EndLostAttemptAsync(lane, currentGrant, currentLease, DescribeRun(currentPayload), cancellationToken);
                    attemptEnded = endedLease is not null;
                    if (endedLease is not null)
                    {
                        grant.ActiveLeaseOverride = (currentGrant.WorkId, endedLease.LeaseId);
                        currentLease = endedLease;
                    }
                    else if (effectOpen)
                    {
                        stepOutcome = new StepExecutionOutcome
                        {
                            Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
                        };
                    }
                }

                var authoredRetry = attempt.Retryable && program is not null ? AuthoredRetryOf(program, currentPayload) : null;
                if (attempt.Retryable &&
                    attemptEnded &&
                    stepOutcome.Outcome.Kind == AllocationOutcomeKind.Failed &&
                    attemptNumber < (authoredRetry?.MaxAttempts ?? 4))
                {
                    if (openSession is not null)
                    {
                        await openSession.ReleaseToPoolOrDisposeAsync();
                        openSession = null;
                    }

                    if (authoredRetry is { Delay.Ticks: > 0 } &&
                        await this.TryParkRetryAsync(lane, currentGrant, currentLease, currentPayload, attemptNumber, authoredRetry.Delay, cancellationToken))
                    {
                        await this.LeaveLanesAsync(lane, grant, currentGrant, currentLease, fromDispatcherWorker);
                        return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "RetryDelayed");
                    }

                    AllocationLease? rotatedLease = null;
                    if (currentGrant.KernelLease)
                    {
                        rotatedLease = await lane.Kernel.TryRotateKernelLeaseForRetryAsync(currentGrant, currentLease, DescribeRun(currentPayload), cancellationToken);
                    }

                    rotatedLease ??= await this.TryRotateStepLeaseForRetryAsync(
                        currentGrant.Tenant,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        currentLease.Payload,
                        workflowStep ? currentPayload : null,
                        cancellationToken);
                    if (rotatedLease is not null)
                    {
                        grant.ActiveLeaseOverride = (currentGrant.WorkId, rotatedLease.LeaseId);
                        currentLease = rotatedLease;
                        currentPayload = currentPayload with { HydratePriorMemos = true };
                        if (currentGrant.KernelLease)
                        {
                            kernelAttemptNumber = attemptNumber + 1;
                        }
                        else
                        {
                            carrierAttemptNumber = attemptNumber + 1;
                        }

                        if (authoredRetry is null)
                        {
                            await Task.Delay(TimeSpan.FromMilliseconds(25), cancellationToken);
                        }

                        continue;
                    }
                }

                if (stepOutcome.YieldRecheckAt is { } recheckAt)
                {
                    if (openSession is not null)
                    {
                        await openSession.ReleaseToPoolOrDisposeAsync();
                        openSession = null;
                    }

                    this.StoreAttemptCount(currentGrant.Tenant, currentGrant.InvocationId, attemptNumber);
                    if (currentGrant.KernelLease &&
                        await lane.Kernel.TryYieldKernelLeaseAsync(currentGrant, currentLease, DescribeRun(currentPayload), recheckAt, cancellationToken))
                    {
                        return new AllocationOutcome(AllocationOutcomeKind.None, Reason: stepOutcome.YieldReason);
                    }

                    await ServerWorkflowStore.YieldIntentLeaseAsync(
                        this.dataSource,
                        currentGrant.Tenant,
                        currentGrant.WorkId,
                        currentLease.LeaseId,
                        recheckAt,
                        cancellationToken);
                    return new AllocationOutcome(AllocationOutcomeKind.None, Reason: stepOutcome.YieldReason);
                }

                string? resultText = workflowStep
                    ? null
                    : stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded
                        ? FormatStandaloneSucceededResult(stepOutcome.Result)
                        : null;

                if (workflowStep && program is not null)
                {
                    var (portableOutcome, nextPortable) = await this.CommitPortableStepAsync(
                        lane, program, grant, currentGrant, currentLease, currentPayload, stepOutcome, fromDispatcherWorker, cancellationToken);
                    if (nextPortable is { } handedOff)
                    {
                        grant.ActiveLeaseOverride = (handedOff.NextGrant.WorkId, handedOff.NextLease.LeaseId);
                        currentGrant = handedOff.NextGrant;
                        currentLease = handedOff.NextLease;
                        currentPayload = handedOff.NextPayload;
                        kernelAttemptNumber = 1;
                        carrierAttemptNumber = 1;
                        continue;
                    }

                    if (openSession is not null)
                    {
                        await openSession.ReleaseToPoolOrDisposeAsync();
                        openSession = null;
                    }

                    return portableOutcome;
                }

                if (workflowStep)
                {
                    ValidatedStateEnvelope validatedNext = default;
                    bool canFuse = stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded &&
                        speculative is not null &&
                        this.TryPrepareStateEnvelope(speculative.NextState, out validatedNext, out _);
                    if (canFuse &&
                        speculative is { NextNode: { Length: > 0 }, NextDispatch: { } nextDispatch } &&
                        string.IsNullOrEmpty(nextDispatch.FairnessKey) &&
                        !IsStagedDeadlinePassed(nextDispatch, DateTimeOffset.UtcNow))
                    {
                        var fused = await lane.Kernel.EnqueueFusedStepHandoffAsync(
                            currentGrant,
                            currentLease,
                            DescribeRun(currentPayload),
                            ServerTransition.FromContinuation(this, speculative!, validatedNext),
                            cancellationToken);
                        if (fused is { } nextStep)
                        {
                            grant.ActiveLeaseOverride = (nextStep.NextGrant.WorkId, nextStep.NextLease.LeaseId);
                            currentGrant = nextStep.NextGrant;
                            currentLease = nextStep.NextLease;
                            currentPayload = nextStep.NextPayload;
                            kernelAttemptNumber = 1;
                            carrierAttemptNumber = 1;
                            omitSpeculativeEchoOnContinue = openSession is not null;
                            continue;
                        }
                    }

                    if (openSession is not null)
                    {
                        await openSession.ReleaseToPoolOrDisposeAsync();
                        openSession = null;
                    }

                    resultText = stepOutcome.Result?.Value.GetRawText();
                    if (canFuse &&
                        speculative is { NextDispatch: null } &&
                        string.IsNullOrEmpty(speculative.NextNode))
                    {
                        var terminalStatus = DetermineStatusFromContinuation(speculative);
                        if (IsTerminal(terminalStatus) &&
                            (!fromDispatcherWorker || grant.DirectSingleSlotRunToken is not null || lane.Dispatcher.AvailableDirectSlots >= 0) &&
                            await lane.Kernel.EnqueueFusedTerminalStepAsync(
                                grant,
                                currentGrant,
                                currentLease,
                                DescribeRun(currentPayload),
                                resultText ?? string.Empty,
                                ServerTransition.FromContinuation(this, speculative, validatedNext),
                                fromDispatcherWorker,
                                cancellationToken))
                        {
                            grant.CompletedInline = true;
                            return new AllocationOutcome(
                                AllocationOutcomeKind.Succeeded,
                                ResultReference: resultText);
                        }
                    }

                    if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded &&
                        await this.stepExecutor.StepStore.HasUnconfirmedExternalEffectsAsync(
                            currentGrant.Tenant, currentGrant.InvocationId, currentGrant.WorkId, cancellationToken))
                    {
                        stepOutcome = new StepExecutionOutcome
                        {
                            Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
                        };
                        speculative = null;
                        resultText = null;
                    }

                    stepOutcome = await this.ApplyWorkflowStepOutcomeAsync(
                        currentGrant,
                        currentLease,
                        currentPayload,
                        stepOutcome,
                        speculative,
                        cancellationToken);
                    if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.ReviewRequired)
                    {
                        resultText = null;
                    }
                }
                else if (!checkSuccessInBatch &&
                         grant.DirectSingleSlotRunToken is { } directRunToken &&
                         stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded &&
                         this.directClaimSession is not null &&
                         await this.directClaimSession.TryCompleteSingleSucceededAsync(
                             currentGrant.Tenant,
                             currentGrant.WorkId,
                             currentLease.LeaseId,
                             string.IsNullOrEmpty(resultText) ? "{}" : resultText,
                             cancellationToken))
                {
                    lane.Dispatcher.RecordDirectSingleCompletion(directRunToken);
                    grant.CompletedInline = true;
                }

                await this.LeaveSettledStepAsync(lane, grant, currentGrant, currentLease, stepOutcome.Outcome, fromDispatcherWorker);
                return new AllocationOutcome(
                    stepOutcome.Outcome.Kind,
                    ResultReference: resultText,
                    Reason: stepOutcome.Outcome.Reason);
            }
        }
        finally
        {
            HttpStepExecutor.AttemptArtifacts.Return(attempt);
            if (openSession is not null)
            {
                await openSession.ReleaseToPoolOrDisposeAsync();
            }
        }
    }

    /// <summary>Gives the review reason of a step that no deployment can serve (DR-11).</summary>
    private static string RouteRefusalReason(JobRouteRefusal refusal) => refusal switch
    {
        JobRouteRefusal.DeploymentQuarantined => "JobRouteDeploymentQuarantined",
        JobRouteRefusal.ContractMismatch => "JobRouteContractMismatch",
        _ => "JobRouteNoDeployment",
    };

    private static string FormatStandaloneSucceededResult(DurableTypedResult? result)
    {
        if (result is not { Value: var value })
        {
            return "{}";
        }

        if (value.ValueKind == JsonValueKind.Object)
        {
            ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(value);
            if (rawUtf8.SequenceEqual("{}"u8))
            {
                return "{}";
            }
        }

        string raw = value.GetRawText();
        return string.IsNullOrWhiteSpace(raw) ? "{}" : raw;
    }

    private ActivatedJobExecutable GetOrCreateActivatedExecutable(string jobName, int jobVersion, string graphDigest)
    {
        var key = (jobName, jobVersion, graphDigest);
        if (this.activatedExecutables.TryGetValue(key, out var cached))
        {
            return cached;
        }

        return this.activatedExecutables.GetOrAdd(
            key,
            static k => new ActivatedJobExecutable(
                new VersionedKey(k.JobName, k.JobVersion),
                k.JobName,
                k.GraphDigest,
                k.GraphDigest,
                k.GraphDigest,
                k.GraphDigest));
    }

    private void StoreAttemptCount(string tenant, Guid invocationId, int attemptNumber)
    {
        _ = this.attemptCounts.AddOrUpdate(
            (tenant, invocationId),
            key =>
            {
                _ = key;
                Interlocked.Increment(ref this.storedAttemptCountEntries);
                return attemptNumber;
            },
            (_, prior) => Math.Max(prior, attemptNumber));
    }

    private bool TryTakeStoredAttemptCount(string tenant, Guid invocationId, out int storedAttempt)
    {
        if (Volatile.Read(ref this.storedAttemptCountEntries) > 0 &&
            this.attemptCounts.TryRemove((tenant, invocationId), out storedAttempt))
        {
            Interlocked.Decrement(ref this.storedAttemptCountEntries);
            return true;
        }

        storedAttempt = 0;
        return false;
    }

    private void ClearStoredAttemptCount(string tenant, Guid invocationId)
    {
        _ = this.TryTakeStoredAttemptCount(tenant, invocationId, out _);
    }

    /// <summary>
    /// Gives back the pool place of a run that leaves the lanes with a kernel lease (#533 DR-10).
    /// </summary>
    /// <remarks>
    /// This is where the dispatcher completes the intent row of a carrier lease. When a place came back, the grant is
    /// complete and the dispatcher only counts it. When none came back, the run has a carrier lease (an effect permit
    /// made one) or lost its lease, and the dispatcher's completion applies as before.
    /// </remarks>
    private ValueTask LeaveLanesAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant rootGrant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        bool fromDispatcherWorker)
    {
        if (!currentGrant.KernelLease && this.workReleasedByWaitRegistration.IsEmpty)
        {
            return ValueTask.CompletedTask;
        }

        return this.LeaveLanesCoreAsync(lane, rootGrant, currentGrant, currentLease, fromDispatcherWorker);
    }

    /// <summary>
    /// Gives back the place of a step that has an outcome. An outcome of <c>None</c> wrote nothing, so the step keeps its
    /// lease and its place: the recovery finds the run by them when the lease ends.
    /// </summary>
    private ValueTask LeaveSettledStepAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant rootGrant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        AllocationOutcome outcome,
        bool fromDispatcherWorker) =>
        outcome.Kind == AllocationOutcomeKind.None
            ? ValueTask.CompletedTask
            : this.LeaveLanesAsync(lane, rootGrant, currentGrant, currentLease, fromDispatcherWorker);

    private async ValueTask LeaveLanesCoreAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant rootGrant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        bool fromDispatcherWorker)
    {
        if (this.workReleasedByWaitRegistration.TryRemove(currentGrant.WorkId, out _) ||
            (currentGrant.KernelLease &&
             await lane.Kernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId)))
        {
            rootGrant.CompletedInline = true;
            lane.Dispatcher.RecordInlineDispatcherCompletion(rootGrant.DirectSingleSlotRunToken, fromDispatcherWorker);
        }
    }

    internal async ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadServerInspectedRunsAsync(
        string? tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken)
    {
        var rows = await ServerWorkflowStore.ReadServerInspectedRunRowsAsync(
            this.dataSource,
            tenant,
            workflow,
            maxRuns,
            cancellationToken);
        var runs = new List<WorkflowInspectedRun>(rows.Count);
        foreach (var row in rows)
        {
            string[] visited = JsonSerializer.Deserialize<string[]>(row.VisitedJson, WireOptions) ?? [];
            EdgeKind? terminal = row.Status switch
            {
                ServerWorkflowRunStatus.Succeeded => EdgeKind.Success,
                ServerWorkflowRunStatus.Failed or ServerWorkflowRunStatus.Cancelled => EdgeKind.Failure,
                _ => null,
            };

            runs.Add(new WorkflowInspectedRun(
                RunId: row.RunId,
                Workflow: workflow,
                Tenant: row.Tenant,
                Scope: row.Scope,
                Generation: row.Generation,
                NextNode: row.CurrentNode,
                TerminalOutcome: terminal,
                StartedAt: row.StartedAt,
                UpdatedAt: row.UpdatedAt,
                VisitedNodes: visited));
        }

        return runs;
    }

    private Task EnsureGenerationScopesAsync(
        string tenant,
        string[] scopes,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.EnsureGenerationScopesAsync(this.dataSource, tenant, scopes, cancellationToken);

    /// <summary>
    /// Returns whether a staged dispatch deadline is already in the past. The fused handoff grants a
    /// lease at once, so an expired successor takes the ordinary deadline path instead.
    /// </summary>
    private static bool IsStagedDeadlinePassed(StagedDispatchIntentV1 staged, DateTimeOffset now) =>
        DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var deadline) &&
        deadline <= now;

    /// <summary>Gets the deadline that a published program states for a dispatch, or null for a step of a worker graph.</summary>
    private static string? AuthoredDeadlineOf(string? deploymentId, StagedDispatchIntentV1 staged) =>
        ServerProgramPlanner.IsProgramDeployment(deploymentId) ? staged.DeadlineUtc : null;

    /// <summary>
    /// Gets the deadline of the allocator request of a dispatch. The allocator drops a request whose deadline passed, and
    /// the run then has no work that can end the step (U-12). So the allocator admits the step of a published program at any
    /// time, and the lane compares the authored deadline with the admission instant and fails the step. A pool with an
    /// admission window admits only a request whose deadline is inside the window, so there the request keeps its deadline.
    /// </summary>
    private static DateTimeOffset AllocatorDeadlineOf(ServerPoolLane lane, string? deploymentId, StagedDispatchIntentV1 staged) =>
        AuthoredDeadlineOf(deploymentId, staged) is not null && lane.AllocationLimits.MaximumAdmissionWindow is null
            ? new DateTimeOffset(9999, 1, 1, 0, 0, 0, TimeSpan.Zero)
            : DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var deadline)
                ? deadline
                : DateTimeOffset.UtcNow.AddHours(1);

    private static bool IsTerminal(ServerWorkflowRunStatus status) =>
        status is ServerWorkflowRunStatus.Succeeded or ServerWorkflowRunStatus.Failed or ServerWorkflowRunStatus.Cancelled;

    internal static bool IsSettledForAttach(ServerWorkflowRunStatus status) =>
        IsTerminal(status) || status == ServerWorkflowRunStatus.ReviewRequired;

    internal static string FormatWorkflowAllocatorScope(string workflowName, int workflowVersion, string scope) =>
        string.Create(CultureInfo.InvariantCulture, $"{WorkflowScopePrefix}{workflowName}@{workflowVersion}:{scope}");

    private static Guid DeriveDeterministicJobGuid(string domain, params ReadOnlySpan<string> parts)
    {
        using var incremental = System.Security.Cryptography.IncrementalHash.CreateHash(System.Security.Cryptography.HashAlgorithmName.SHA256);
        incremental.AppendData(Encoding.UTF8.GetBytes(domain));
        foreach (string part in parts)
        {
            incremental.AppendData([0]);
            incremental.AppendData(Encoding.UTF8.GetBytes(part));
        }

        Span<byte> hash = stackalloc byte[32];
        incremental.GetHashAndReset(hash);
        Span<byte> uuid = stackalloc byte[16];
        hash[..16].CopyTo(uuid);
        uuid[6] = (byte)((uuid[6] & 0x0F) | 0x50);
        uuid[8] = (byte)((uuid[8] & 0x3F) | 0x80);
        return new Guid(uuid, bigEndian: true);
    }

    private static string FormatWorkflowKey(string name, int version) =>
        string.Create(CultureInfo.InvariantCulture, $"{name}@{version}");

    private static JsonElement UnwrapOrSerializeJsonElement(object? value)
    {
        if (value is JsonElement element)
        {
            return element;
        }

        return JsonSerializer.SerializeToElement(value, WireOptions);
    }

    private static JsonElement ToJsonElement(object? value)
    {
        if (value is JsonElement element)
        {
            return element.Clone();
        }

        return JsonSerializer.SerializeToElement(value, WireOptions);
    }

    private static bool MatchesPrefixedSha256(ReadOnlySpan<byte> rawUtf8, string? digest)
    {
        if (digest is not { Length: 71 } || !digest.StartsWith("sha256:", StringComparison.Ordinal))
        {
            return false;
        }

        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(rawUtf8, hash);
        Span<char> hex = stackalloc char[64];
        Convert.TryToHexStringLower(hash, hex, out _);
        return digest.AsSpan(7).SequenceEqual(hex);
    }

    private static string ComputeFastPrefixedSha256(JsonElement element)
    {
        ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(element);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(rawUtf8, hash);
        return string.Create(71, hash, static (chars, digest) =>
        {
            "sha256:".CopyTo(chars);
            Convert.TryToHexStringLower(digest, chars[7..], out _);
        });
    }

    private long settledWorkflowRunCount;
    private readonly Lock settledWorkflowGate = new();
    private readonly List<(long TargetCount, TaskCompletionSource<long> Tcs)> settledWorkflowWaiters = [];

    internal long SettledWorkflowRunCount => Interlocked.Read(ref this.settledWorkflowRunCount);

    internal Task<long> WaitForSettledWorkflowCountAsync(long targetCount, CancellationToken cancellationToken = default)
    {
        long current = Interlocked.Read(ref this.settledWorkflowRunCount);
        if (current >= targetCount)
        {
            return Task.FromResult(current);
        }

        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (this.settledWorkflowGate)
        {
            current = Interlocked.Read(ref this.settledWorkflowRunCount);
            if (current >= targetCount)
            {
                return Task.FromResult(current);
            }

            this.settledWorkflowWaiters.Add((targetCount, tcs));
        }

        return cancellationToken.CanBeCanceled ? tcs.Task.WaitAsync(cancellationToken) : tcs.Task;
    }

    private void PulseAttachWaiters(string tenant, string workflowName, int workflowVersion, string scope)
    {
        if (this.attachWaiters.TryRemove((tenant, workflowName, workflowVersion, scope), out var tcs))
        {
            tcs.TrySetResult(true);
        }

        this.HintParentOf(scope);
        long settled = Interlocked.Increment(ref this.settledWorkflowRunCount);
        List<TaskCompletionSource<long>>? ready = null;
        lock (this.settledWorkflowGate)
        {
            for (int i = this.settledWorkflowWaiters.Count - 1; i >= 0; i--)
            {
                if (settled >= this.settledWorkflowWaiters[i].TargetCount)
                {
                    (ready ??= []).Add(this.settledWorkflowWaiters[i].Tcs);
                    this.settledWorkflowWaiters.RemoveAt(i);
                }
            }
        }

        if (ready is not null)
        {
            for (int i = 0; i < ready.Count; i++)
            {
                ready[i].TrySetResult(settled);
            }
        }
    }

    private ServerTransition ValidatedTransition(SpeculativeContinuationV1 continuation)
    {
        var validated = this.ValidateAndPrepareStateEnvelope(continuation.NextState);
        return ServerTransition.FromContinuation(this, continuation, validated);
    }

    private void ValidateStateEnvelope(StateEnvelopeV1 envelope)
    {
        if (!this.TryPrepareStateEnvelope(envelope, out _, out var error))
        {
            throw error!;
        }
    }

    private ValidatedStateEnvelope ValidateAndPrepareStateEnvelope(StateEnvelopeV1 envelope)
    {
        if (!this.TryPrepareStateEnvelope(envelope, out var validated, out var error))
        {
            throw error!;
        }

        return validated;
    }

    /// <summary>
    /// A malformed success cannot enter a lane. Let the host check outstanding permits before
    /// surfacing the validation error so a bad continuation cannot bypass quarantine.
    /// </summary>
    private bool TryPrepareStateEnvelope(
        StateEnvelopeV1? envelope,
        out ValidatedStateEnvelope validated,
        out Exception? error)
    {
        validated = default;
        if (envelope is null)
        {
            error = new ArgumentNullException(nameof(envelope));
            return false;
        }

        if (envelope.MaxInlineBytes > this.options.MaxInlineStateBytes)
        {
            error = new ArgumentOutOfRangeException(
                nameof(envelope),
                $"StateEnvelope maxInlineBytes ({envelope.MaxInlineBytes}) exceeds configured limit ({this.options.MaxInlineStateBytes}).");
            return false;
        }

        JsonElement payloadElement = UnwrapOrSerializeJsonElement(envelope.Payload);
        ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(payloadElement);
        int utf8Length = rawUtf8.Length;
        if (utf8Length > Math.Min(envelope.MaxInlineBytes, this.options.MaxInlineStateBytes))
        {
            error = new InvalidOperationException(
                $"Inline workflow state payload ({utf8Length} bytes) exceeds inline budget ({Math.Min(envelope.MaxInlineBytes, this.options.MaxInlineStateBytes)} bytes).");
            return false;
        }

        bool isCompactInline = string.Equals(envelope.Encoding, "inline", StringComparison.Ordinal) &&
            envelope.MaxInlineBytes == 262_144 &&
            MatchesPrefixedSha256(rawUtf8, envelope.Digest);
        validated = new ValidatedStateEnvelope(payloadElement, isCompactInline);
        error = null;
        return true;
    }

    internal readonly record struct ValidatedStateEnvelope(JsonElement Payload, bool IsCompactInline);

    /// <summary>Finds the binding of a new run. A caller can name a worker deployment, but never a program of the server.</summary>
    /// <exception cref="ArgumentException">The caller named a program deployment.</exception>
    private ValueTask<RegisteredWorkflowBinding> ResolveWorkflowBindingAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string? deploymentOverride,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (ServerProgramPlanner.IsProgramDeployment(deploymentOverride))
        {
            throw new ArgumentException(
                $"The deployment '{deploymentOverride}' is a program of this server. A caller cannot name it, because only the server binds a run to a program (DR-12).",
                nameof(deploymentOverride));
        }

        return this.ReadWorkflowBindingAsync(tenant, workflowName, workflowVersion, deploymentOverride, cancellationToken);
    }

    private async ValueTask<RegisteredWorkflowBinding> ReadWorkflowBindingAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string? deploymentOverride,
        CancellationToken cancellationToken)
    {
        if (this.deploymentRegistry is not null)
        {
            var resolved = await this.deploymentRegistry.TryResolveWorkflowForNewStartAsync(
                tenant,
                workflowName,
                workflowVersion,
                deploymentOverride,
                cancellationToken);
            if (resolved.Found)
            {
                return new RegisteredWorkflowBinding(resolved.DeploymentId, resolved.GraphDigest, resolved.Table);
            }
        }

        string key = FormatWorkflowKey(workflowName, workflowVersion);
        if (this.workflowsByKey.TryGetValue(key, out var found))
        {
            return deploymentOverride is not null
                ? found with { DeploymentId = deploymentOverride }
                : found;
        }

        return new RegisteredWorkflowBinding(
            deploymentOverride ?? "default",
            new string('0', 64),
            Table: null);
    }

    /// <summary>
    /// Commits a new run. A start with a dispatch or a terminal start goes through the start lane. A start that waits,
    /// and a start with a signal, commit in one transaction of this host: the run row, its first checkpoint, the
    /// signal, and the wait with its visit and its timer through <c>register_wait_v1</c>.
    /// </summary>
    private async ValueTask<ServerWorkflowSnapshot> CommitNewWorkflowRunAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string? operationKey,
        RegisteredWorkflowBinding binding,
        SpeculativeContinuationV1 continuation,
        ValidatedStateEnvelope validatedNext,
        ServerWorkflowSignalRequest? initialSignal,
        DateTimeOffset? admissionDeadline,
        CancellationToken cancellationToken,
        ServerTransition? planned = null)
    {
        bool startsInWait = IsWaitContinuation(continuation);
        if (initialSignal is null && !startsInWait)
        {
            var startTransition = planned is null
                ? ServerTransition.FromContinuation(this, continuation, validatedNext, admissionDeadline)
                : new ServerTransition(
                    this,
                    continuation,
                    validatedNext,
                    planned.RunStatus,
                    planned.Failure,
                    planned.SideRecords,
                    planned.Pool,
                    planned.SleepDelay,
                    admissionDeadline,
                    children: null,
                    endsFailed: false);
            return await this.LaneOf(planned?.Pool).Kernel.EnqueueNewWorkflowRunCommitAsync(
                tenant,
                new WorkflowKernel.Run(workflowName, workflowVersion, scope, binding.DeploymentId, binding.GraphDigest, 1),
                operationKey,
                startTransition,
                cancellationToken);
        }

        Guid runId = Guid.CreateVersion7();
        var status = startsInWait ? ServerWorkflowRunStatus.Running : planned?.RunStatus ?? DetermineStatusFromContinuation(continuation);
        string stateJson = JsonSerializer.Serialize(continuation.NextState, WireOptions);
        string loopsJson = JsonSerializer.Serialize(continuation.LoopIterations, WireOptions);
        Guid initialEffectScope = Guid.CreateVersion7();

        bool inserted;
        DateTimeOffset? initialWaitDue = null;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);
            await ServerWorkflowStore.EnsureGenerationInTransactionAsync(tx, tenant, allocatorScope, cancellationToken);

            inserted = await ServerWorkflowStore.InsertNewWorkflowRunInTransactionAsync(
                tx,
                tenant,
                workflowName,
                workflowVersion,
                scope,
                runId,
                binding.DeploymentId,
                binding.GraphDigest,
                status,
                continuation.NextNode,
                operationKey,
                cancellationToken);

            if (inserted)
            {
                await RecordCheckpointAsync(
                    tx,
                    runId,
                    generation: 1,
                    revision: 1,
                    continuation.NextNode,
                    continuation.NextNode is not null ? initialEffectScope.ToString("N") : null,
                    stateJson,
                    loopsJson,
                    continuation.NextDispatch,
                    cancellationToken);

                if (planned is not null && (planned.SideRecords is { Count: > 0 } || planned.Failure is not null))
                {
                    await WorkflowKernel.WriteSideRecordsInTransactionAsync(
                        tx,
                        runId,
                        tenant,
                        workflowName,
                        workflowVersion,
                        scope,
                        generation: 1,
                        previousRevision: 0,
                        planned.SideRecords,
                        planned.Failure,
                        cancellationToken);
                }
            }

            if (initialSignal is not null)
            {
                string initialPayload = ToJsonElement(initialSignal.Payload).GetRawText();
                bool signalStored = await ServerWorkflowStore.InsertInitialSignalInTransactionAsync(
                    tx,
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    initialSignal.DeduplicationId,
                    initialSignal.SignalName,
                    initialPayload,
                    ComputePayloadSha256Hex(initialPayload),
                    cancellationToken);
                if (!signalStored)
                {
                    throw new InvalidOperationException("The signal delivery identity already exists with a different payload or schema.");
                }
            }

            if (inserted && planned?.Children is { } children)
            {
                var start = await this.StartChildrenAsync(
                    tenant,
                    new WorkflowKernel.Run(workflowName, workflowVersion, scope, binding.DeploymentId, binding.GraphDigest, 1),
                    revision: 1,
                    children,
                    pool: null,
                    claim: null,
                    tx,
                    cancellationToken);
                if (start != WorkflowKernel.WaitInputCode.Applied)
                {
                    throw new InvalidOperationException($"The children of the workflow run '{workflowName}@{workflowVersion}/{scope}' did not start ({start}), and nothing was stored.");
                }
            }
            else if (inserted && startsInWait)
            {
                initialWaitDue = await this.RegisterWaitInTransactionAsync(
                    tx,
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    generation: 1,
                    revision: 1,
                    DescribeWait(binding, continuation.NextNode!, planned is not null ? planned.SleepDelay : SleepDelayFromMs(continuation.SleepDurationMs)),
                    continuation.NextNode!,
                    stateJson,
                    loopsJson,
                    cancellationToken);
            }

            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        }

        if (initialWaitDue is { } waitDue)
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(waitDue, notifyPeers: true);
        }

        if (inserted && planned?.Children is { } started)
        {
            this.HintStartedChildren(started);
        }

        if (inserted && continuation.NextDispatch is { } nextDispatch && continuation.NextNode is not null)
        {
            await this.EnqueueWorkflowDispatchAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                binding.DeploymentId,
                binding.GraphDigest,
                generation: 1,
                expectedRunRevision: 1,
                continuation.NextNode,
                initialEffectScope.ToString("N"),
                continuation.NextState,
                continuation.LoopIterations,
                nextDispatch,
                cancellationToken,
                pool: planned?.Pool);
        }
        else if (inserted && IsSettledForAttach(status))
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }

        if (inserted)
        {
            this.RememberStartedWorkflowRun(tenant, workflowName, workflowVersion, scope);
            return (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
        }

        return (await this.QueryStartedRunAsync(
            tenant, workflowName, workflowVersion, scope, initialSignal is null ? operationKey : null, cancellationToken))!;
    }

    private async ValueTask<StepExecutionOutcome> ApplyWorkflowStepOutcomeAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        DispatchedGrantPayload payload,
        StepExecutionOutcome stepOutcome,
        SpeculativeContinuationV1? speculative,
        CancellationToken cancellationToken)
    {
        string tenant = grant.Tenant;
        string workflowName = payload.WorkflowName!;
        int workflowVersion = payload.EffectiveWorkflowVersion;
        string scope = payload.WorkflowScope!;

        if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.ReviewRequired)
        {
            return await this.QuarantineWorkflowStepLeaseAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                payload.EffectiveGeneration,
                grant.WorkId,
                lease.LeaseId,
                cancellationToken)
                ? stepOutcome
                : await this.SettleRefusedStepAsync(grant, lease, payload, stepOutcome, cancellationToken);
        }

        if (speculative is not null && stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            bool casApplied = await this.TryCommitContinuationCasAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                payload.DeploymentId ?? "default",
                payload.EffectiveGraphDigest,
                payload.EffectiveGeneration,
                speculative.ExpectedRunRevision,
                speculative,
                cancellationToken,
                requiredWorkId: grant.WorkId,
                requiredLeaseId: lease.LeaseId);
            if (casApplied)
            {
                return stepOutcome;
            }
        }

        for (int retry = 0; retry < 4; retry++)
        {
            if (!await this.IsStepLeaseStillActiveAsync(tenant, grant.WorkId, lease.LeaseId, cancellationToken))
            {
                break;
            }

            if (await this.stepExecutor.StepStore.HasUnconfirmedExternalEffectsAsync(
                tenant,
                grant.InvocationId,
                grant.WorkId,
                cancellationToken))
            {
                if (!await this.QuarantineWorkflowStepLeaseAsync(
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    payload.EffectiveGeneration,
                    grant.WorkId,
                    lease.LeaseId,
                    cancellationToken))
                {
                    break;
                }

                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit"),
                };
            }

            var current = await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
            if (current is null || current.Generation != payload.EffectiveGeneration || IsTerminal(current.Status) || current.Status == ServerWorkflowRunStatus.Paused)
            {
                return stepOutcome;
            }

            object? stepArg = stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded && stepOutcome.Result is { } res
                ? res.Value.Clone()
                : new { error = stepOutcome.Outcome.Reason ?? "StepFailed" };
            var kind = stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded
                ? BindingEvaluateKindV1.StepContinuation
                : BindingEvaluateKindV1.FailureOrCompensation;

            var evaluated = await this.remoteBindings.EvaluateItemAsync(
                tenant,
                current.DeploymentId,
                current.GraphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = Guid.CreateVersion7().ToString("N"),
                    EvaluateKind = kind,
                    WorkflowName = workflowName,
                    WorkflowVersion = workflowVersion,
                    CurrentNode = payload.ContinuationContext?.CurrentNode ?? current.CurrentNode,
                    ExpectedRunRevision = current.Revision,
                    CurrentState = current.State,
                    Arguments = [stepArg],
                    LoopIterations = payload.ContinuationContext?.LoopIterations ?? new Dictionary<string, int>(StringComparer.Ordinal),
                    EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);

            if (!evaluated.Succeeded || evaluated.Continuation is null)
            {
                if (await this.MarkWorkflowFailedAsync(
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    payload.EffectiveGeneration,
                    grant.WorkId,
                    lease.LeaseId,
                    cancellationToken))
                {
                    return stepOutcome;
                }

                break;
            }

            if (await this.TryCommitContinuationCasAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                current.DeploymentId,
                current.GraphDigest,
                payload.EffectiveGeneration,
                current.Revision,
                evaluated.Continuation,
                cancellationToken,
                requiredWorkId: grant.WorkId,
                requiredLeaseId: lease.LeaseId))
            {
                return stepOutcome;
            }
        }

        return await this.SettleRefusedStepAsync(grant, lease, payload, stepOutcome, cancellationToken);
    }

    /// <summary>
    /// Settles a step that wrote nothing. A run that still rests on the step keeps the work item as it is, so the recovery
    /// takes the run when the lease ends.
    /// </summary>
    private async ValueTask<StepExecutionOutcome> SettleRefusedStepAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        DispatchedGrantPayload payload,
        StepExecutionOutcome stepOutcome,
        CancellationToken cancellationToken)
    {
        if (payload.ContinuationContext is not { } context)
        {
            return stepOutcome;
        }

        var decided = await this.ResolveRefusedCommitAsync(
            grant, lease, DescribeRun(payload), context.ExpectedRunRevision, stepOutcome.Outcome, cancellationToken);
        return decided == stepOutcome.Outcome
            ? stepOutcome
            : new StepExecutionOutcome { Outcome = decided ?? new AllocationOutcome(AllocationOutcomeKind.None, Reason: "StepCommitRefused") };
    }

    /// <summary>Moves a run to review under the lease of its step.</summary>
    /// <returns>True when the run moved. False when the lease is not current, and nothing is written.</returns>
    private async Task<bool> QuarantineWorkflowStepLeaseAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId,
        CancellationToken cancellationToken)
    {
        int rows = await ServerWorkflowStore.QuarantineWorkflowStepLeaseAsync(
            this.dataSource,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            expectedGeneration,
            requiredWorkId,
            requiredLeaseId,
            cancellationToken);
        if (rows > 0)
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }

        return rows > 0;
    }

    /// <summary>
    /// Ends an attempt whose result is lost, before the runtime retries the step or commits its failure. The handler can
    /// still run, so the step gets a new lease id: the old one opens no effect permit after this call.
    /// </summary>
    /// <returns>
    /// The new lease, or null with the flag of an effect that is open. A null lease with no open effect means that the run
    /// or the lease moved, and then each commit under the old lease is refused.
    /// </returns>
    private async ValueTask<(AllocationLease? Lease, bool EffectOpen)> EndLostAttemptAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        WorkflowKernel.Run run,
        CancellationToken cancellationToken)
    {
        if (this.AfterAttemptLostProbe is { } probe)
        {
            await probe(cancellationToken);
        }

        if (grant.KernelLease && await lane.Kernel.TryEndKernelAttemptAsync(grant, lease, run, cancellationToken) is { } ended)
        {
            return (ended, false);
        }

        Guid nextLeaseId = Guid.CreateVersion7();
        var (expiresAt, effectOpen) = await ServerWorkflowStore.TryEndCarrierAttemptAsync(
            this.dataSource, grant.Tenant, run, grant.InvocationId, grant.WorkId, lease.LeaseId, nextLeaseId, this.options.StepLeaseDuration, cancellationToken);
        return (expiresAt is { } end ? new AllocationLease(grant.WorkId, nextLeaseId, end, lease.Payload) : null, effectOpen);
    }

    /// <summary>
    /// Decides what follows when the store refused the commit of a step. An open effect permit moves the run to review. A
    /// run that left the step needs nothing more, so its outcome ends the work item. A lease that ended leaves the work item
    /// as it is, because the recovery takes the run from it: a settled work item would leave the run with no owner.
    /// </summary>
    /// <returns>The outcome of the grant, or null when the claim is current and the commit can go again.</returns>
    private async ValueTask<AllocationOutcome?> ResolveRefusedCommitAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        WorkflowKernel.Run run,
        int revision,
        AllocationOutcome outcome,
        CancellationToken cancellationToken)
    {
        var current = await this.QueryWorkflowStateAsync(grant.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken);
        if (current is not { Status: ServerWorkflowRunStatus.Running } || current.Generation != run.Generation || current.Revision != revision)
        {
            return outcome;
        }

        if (!await this.IsStepLeaseStillActiveAsync(grant.Tenant, grant.WorkId, lease.LeaseId, cancellationToken))
        {
            return new AllocationOutcome(AllocationOutcomeKind.None, Reason: "StepLeaseLost");
        }

        if (!await this.stepExecutor.StepStore.HasUnconfirmedExternalEffectsAsync(grant.Tenant, grant.InvocationId, grant.WorkId, cancellationToken))
        {
            return null;
        }

        return await this.QuarantineWorkflowStepLeaseAsync(
            grant.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, run.Generation, grant.WorkId, lease.LeaseId, cancellationToken)
            ? new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "UnconfirmedExternalEffectPermit")
            : null;
    }

    private ValueTask<bool> IsStepLeaseStillActiveAsync(
        string tenant,
        Guid workId,
        Guid leaseId,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.IsStepLeaseStillActiveAsync(this.dataSource, tenant, workId, leaseId, cancellationToken);

    private ValueTask<ServerWorkflowSnapshot?> DrainBufferedSignalsAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken) =>
        this.OfferBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);

    /// <summary>
    /// Commits the continuation of a step under the lease of that step. A continuation that waits goes through
    /// <c>register_wait_v1</c>, so the wait, its visit and its timer are one commit. Each other continuation goes
    /// through the continuation lane.
    /// </summary>
    private async ValueTask<bool> TryCommitContinuationCasAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deploymentId,
        string graphDigest,
        long expectedGeneration,
        int expectedRevision,
        SpeculativeContinuationV1 continuation,
        CancellationToken cancellationToken,
        Guid? requiredWorkId = null,
        Guid? requiredLeaseId = null,
        ServerTransition? planned = null)
    {
        var run = new WorkflowKernel.Run(workflowName, workflowVersion, scope, deploymentId, graphDigest, expectedGeneration);
        if (IsWaitContinuation(continuation))
        {
            WorkflowKernel.StepLeaseClaim? claim = requiredWorkId is { } work && requiredLeaseId is { } lease
                ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(work), WorkflowKernel.LeaseId.From(lease))
                : null;
            return await this.EnterWaitAsync(tenant, run, expectedRevision, continuation, claim, cancellationToken, planned);
        }

        bool hasStagedDispatch = continuation.NextDispatch is not null && continuation.NextNode is not null;
        if (hasStagedDispatch)
        {
            Interlocked.Increment(ref nonFusedStagedCheckpointEpoch);
        }

        try
        {
            return await this.LaneOf(planned?.Pool).Kernel.EnqueueContinuationCasCommitAsync(
                tenant,
                run,
                expectedRevision,
                planned ?? this.ValidatedTransition(continuation),
                requiredWorkId,
                requiredLeaseId,
                cancellationToken);
        }
        catch (Exception) when (hasStagedDispatch)
        {
            PostgresWakeNotifier.SharedFor(this.dataSource).ScheduleNotify(UnadmittedCheckpointWakeKey);
            throw;
        }
        finally
        {
            if (hasStagedDispatch)
            {
                Interlocked.Increment(ref nonFusedStagedCheckpointEpoch);
            }
        }
    }

    /// <summary>Ends a run as failed under the lease of its step.</summary>
    /// <returns>True when the run ended. False when the lease is not current, and nothing is written.</returns>
    private async Task<bool> MarkWorkflowFailedAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId,
        CancellationToken cancellationToken)
    {
        int rows = await ServerWorkflowStore.MarkWorkflowFailedAsync(
            this.dataSource,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            expectedGeneration,
            requiredWorkId,
            requiredLeaseId,
            cancellationToken);
        if (rows > 0)
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }

        return rows > 0;
    }

    private static ServerWorkflowRunStatus DetermineStatusFromContinuation(SpeculativeContinuationV1 continuation)
    {
        if (string.IsNullOrWhiteSpace(continuation.NextNode))
        {
            return ServerWorkflowRunStatus.Succeeded;
        }

        return continuation.NextDispatch is not null
            ? ServerWorkflowRunStatus.Running
            : ServerWorkflowRunStatus.Waiting;
    }

    private static async Task RecordCheckpointAsync(
        NpgsqlTransaction tx,
        Guid runId,
        long generation,
        int revision,
        string? nodeKey,
        string? effectScope,
        string stateJson,
        string loopsJson,
        StagedDispatchIntentV1? stagedDispatch,
        CancellationToken cancellationToken)
    {
        if (stagedDispatch is not null)
        {
            Interlocked.Increment(ref nonFusedStagedCheckpointEpoch);
        }

        string? stagedJson = stagedDispatch is not null
            ? JsonSerializer.Serialize(stagedDispatch, WireOptions)
            : null;
        await ServerWorkflowStore.RecordCheckpointInTransactionAsync(
            tx,
            runId,
            generation,
            revision,
            nodeKey,
            effectScope,
            stateJson,
            loopsJson,
            stagedJson,
            cancellationToken);

        if (stagedDispatch is not null)
        {
            Interlocked.Increment(ref nonFusedStagedCheckpointEpoch);
        }
    }

    private async Task EnqueueWorkflowDispatchAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deploymentId,
        string graphDigest,
        long generation,
        int expectedRunRevision,
        string currentNode,
        string effectScope,
        StateEnvelopeV1 currentState,
        IReadOnlyDictionary<string, int> loopIterations,
        StagedDispatchIntentV1 staged,
        CancellationToken cancellationToken,
        bool hydratePriorMemos = false,
        string? pool = null,
        EmbeddedKernelStagedDispatch? rollback = null)
    {
        var lane = this.LaneOf(pool);
        Guid invocationId = Guid.CreateVersion7();

        var continuationContext = new StepContinuationContextV1
        {
            WorkflowName = workflowName,
            WorkflowVersion = workflowVersion,
            Scope = scope,
            DeploymentId = deploymentId,
            GraphDigest = graphDigest,
            CurrentNode = currentNode,
            ExpectedRunRevision = expectedRunRevision,
            CurrentState = currentState,
            LoopIterations = SnapshotLoopIterations(loopIterations),
        };

        var grantPayload = CreateCompactGrantPayload(
            kind: "workflow-step",
            deploymentId: deploymentId,
            graphDigest: graphDigest,
            workflowName: workflowName,
            workflowVersion: workflowVersion,
            workflowScope: scope,
            generation: generation,
            jobName: staged.JobName,
            jobVersion: staged.JobVersion,
            operationKey: staged.OperationKey,
            requestSchemaId: staged.RequestSchemaId,
            effectScope: effectScope,
            hydratePriorMemos: hydratePriorMemos,
            input: ToJsonElement(staged.Request),
            continuationContext: continuationContext,
            invocationId: invocationId,
            intentScope: scope) with
        {
            AdmissionDeadlineUtc = AuthoredDeadlineOf(deploymentId, staged),
            Rollback = rollback,
        };

        string allocatorOperationKey = generation > 1
            ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{generation}")
            : staged.OperationKey;
        string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);
        await this.EnsureScopeCachedAsync(tenant, allocatorScope, cancellationToken);

        var allocation = new AllocationRequest(
            Tenant: tenant,
            Scope: allocatorScope,
            Generation: generation,
            InvocationId: invocationId,
            Pool: lane.Name,
            OperationKey: allocatorOperationKey,
            Payload: JsonSerializer.Serialize(grantPayload, WireOptions),
            Deadline: AllocatorDeadlineOf(lane, deploymentId, staged))
        {
            FairnessKey = staged.FairnessKey,
        };

        this.CacheResidentGrantPayload(
            invocationId,
            grantPayload with
            {
                GraphDigest = graphDigest,
                EffectScope = effectScope,
                WorkflowScope = scope,
                WorkflowVersion = workflowVersion,
                Generation = generation,
            });

        try
        {
            await lane.Dispatcher.StartAndClaimAsync([allocation], lane.PendingLimits, cancellationToken);
        }
        catch (Exception)
        {
            this.TryTakeResidentGrantPayload(invocationId, out _);
            throw;
        }
    }

    internal static IReadOnlyDictionary<string, int> SnapshotLoopIterations(IReadOnlyDictionary<string, int>? loops) =>
        loops is null || loops.Count == 0
            ? HttpStepExecutor.SharedEmptyLoops
            : new Dictionary<string, int>(loops, StringComparer.Ordinal);

    internal int ResidentPayloadCount => Volatile.Read(ref this.residentPayloadCount);

    internal void CacheResidentGrantPayload(Guid invocationId, DispatchedGrantPayload hydratedPayload)
    {
        Interlocked.Increment(ref this.residentPayloadCount);
        if (!this.residentPayloadsByInvocation.TryAdd(invocationId, hydratedPayload))
        {
            Interlocked.Decrement(ref this.residentPayloadCount);
            this.residentPayloadsByInvocation[invocationId] = hydratedPayload;
            return;
        }

        int slot = Interlocked.Increment(ref this.residentPayloadCursor) & ResidentPayloadRingMask;
        Guid displaced;
        lock (this.residentRingLocks[slot & 63])
        {
            displaced = this.residentPayloadRing[slot];
            this.residentPayloadRing[slot] = invocationId;
        }

        if (displaced != Guid.Empty && displaced != invocationId)
        {
            this.TryTakeResidentGrantPayload(displaced, out _);
        }
    }

    private bool TryTakeResidentGrantPayload(Guid invocationId, out DispatchedGrantPayload? hydratedPayload)
    {
        if (Volatile.Read(ref this.residentPayloadCount) > 0 &&
            this.residentPayloadsByInvocation.TryRemove(invocationId, out hydratedPayload))
        {
            Interlocked.Decrement(ref this.residentPayloadCount);
            return true;
        }

        hydratedPayload = null;
        return false;
    }

    private void RememberStartedWorkflowRun(string tenant, string workflowName, int workflowVersion, string scope)
    {
        if (Volatile.Read(ref this.knownStartedRunCount) >= 65_536)
        {
            return;
        }

        if (this.knownStartedRuns.TryAdd((tenant, workflowName, workflowVersion, scope), 1))
        {
            Interlocked.Increment(ref this.knownStartedRunCount);
        }
    }

    /// <summary>
    /// Synthesizes step-level execution history for a workflow run directly from <c>bifrost_server.workflow_checkpoint</c>
    /// when a single carrier <c>bifrost_allocation.intent</c> row is rotated in place across sequential steps (<c>D-1</c>).
    /// </summary>
    internal ValueTask<IReadOnlyList<(int Revision, long Generation, string NodeKey, string EffectScope, DateTimeOffset RecordedAtUtc)>> ReadSynthesizedStepWorkHistoryAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default) =>
        this.kernel.ReadSynthesizedStepWorkHistoryAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);

    private async ValueTask<DispatchedGrantPayload?> TryHydrateCarrierStepPayloadFromRunAsync(
        string tenant,
        Guid invocationId,
        Guid workId,
        bool kernelLease,
        DispatchedGrantPayload? stub,
        CancellationToken cancellationToken)
    {
        bool lookupByIntent = !kernelLease && (stub is null || string.IsNullOrWhiteSpace(stub.WorkflowName) || string.IsNullOrWhiteSpace(stub.WorkflowScope));
        var row = await ServerWorkflowStore.ReadCarrierStepHydrationRowAsync(
            this.dataSource,
            tenant,
            workId,
            kernelLease,
            lookupByIntent,
            stub?.WorkflowName,
            stub?.EffectiveWorkflowVersion ?? 0,
            stub?.WorkflowScope,
            cancellationToken);
        if (row is not { } hydrated)
        {
            return null;
        }

        string deploymentId = hydrated.DeploymentId;
        string graphDigest = hydrated.GraphDigest;
        long generation = hydrated.Generation;
        int revision = hydrated.Revision;
        string currentNode = hydrated.CurrentNode;
        string effectScope = hydrated.EffectScope ?? invocationId.ToString("N");
        var state = DeserializeStoredStateEnvelope(hydrated.StateJson);
        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(hydrated.LoopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var staged = DeserializeStoredStagedDispatch(hydrated.StagedJson);
        string resolvedScope = hydrated.Scope;
        string resolvedWfName = hydrated.WorkflowName;
        int resolvedWfVer = hydrated.WorkflowVersion;
        if (state is null || staged is null)
        {
            return null;
        }

        var baseStub = stub ?? new DispatchedGrantPayload
        {
            Kind = "workflow-step",
            WorkflowName = resolvedWfName,
            WorkflowVersion = resolvedWfVer,
        };
        return baseStub with
        {
            WorkflowName = resolvedWfName,
            WorkflowVersion = resolvedWfVer,
            DeploymentId = deploymentId,
            GraphDigest = graphDigest,
            WorkflowScope = resolvedScope,
            Generation = generation,
            JobName = staged.JobName,
            JobVersion = staged.JobVersion,
            OperationKey = staged.OperationKey,
            RequestSchemaId = staged.RequestSchemaId,
            EffectScope = effectScope,
            Input = ToJsonElement(staged.Request),
            AdmissionDeadlineUtc = AuthoredDeadlineOf(deploymentId, staged),
            Rollback = RollbackStepOf(hydrated.StagedJson),
            ContinuationContext = new StepContinuationContextV1
            {
                WorkflowName = resolvedWfName,
                WorkflowVersion = resolvedWfVer,
                Scope = resolvedScope,
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                CurrentNode = currentNode,
                ExpectedRunRevision = revision,
                CurrentState = state,
                LoopIterations = loops,
            },
        };
    }

    internal static DispatchedGrantPayload CreateCompactGrantPayload(
        string kind,
        string? deploymentId,
        string? graphDigest,
        string? workflowName,
        int workflowVersion,
        string? workflowScope,
        long generation,
        string jobName,
        int jobVersion,
        string operationKey,
        string? requestSchemaId,
        string? effectScope,
        bool hydratePriorMemos,
        JsonElement input,
        StepContinuationContextV1? continuationContext,
        Guid invocationId,
        string intentScope)
    {
        string defaultEffectScope = invocationId.ToString("N");
        string? compactDigest = string.IsNullOrEmpty(graphDigest) || string.Equals(graphDigest, EmptyGraphDigest, StringComparison.Ordinal)
            ? null
            : graphDigest;
        string? compactEffectScope = string.IsNullOrEmpty(effectScope) || string.Equals(effectScope, defaultEffectScope, StringComparison.Ordinal)
            ? null
            : effectScope;
        string? compactWorkflowScope = string.IsNullOrEmpty(workflowScope) || string.Equals(workflowScope, intentScope, StringComparison.Ordinal)
            ? null
            : workflowScope;

        return new DispatchedGrantPayload
        {
            Kind = kind,
            DeploymentId = string.IsNullOrEmpty(deploymentId) ? null : deploymentId,
            GraphDigest = compactDigest,
            WorkflowName = workflowName,
            WorkflowVersion = workflowName is not null && workflowVersion != 1 ? workflowVersion : null,
            WorkflowScope = compactWorkflowScope,
            Generation = generation != 1L ? generation : null,
            JobName = jobName,
            JobVersion = jobVersion,
            OperationKey = operationKey,
            RequestSchemaId = string.IsNullOrEmpty(requestSchemaId) ? null : requestSchemaId,
            EffectScope = compactEffectScope,
            HydratePriorMemos = hydratePriorMemos,
            Input = input,
            ContinuationContext = continuationContext,
        };
    }

    internal static DispatchedGrantPayload? DeserializeAndHydrateGrantPayload(
        string json,
        Guid invocationId,
        string intentScope) =>
        DeserializeAndHydrateGrantPayloadCore(json, invocationId, intentScope, materializeDefaultEffectScope: true);

    private static DispatchedGrantPayload? ParseDispatchedGrantPayloadForExecution(
        string json,
        Guid invocationId,
        string intentScope) =>
        DeserializeAndHydrateGrantPayloadCore(json, invocationId, intentScope, materializeDefaultEffectScope: false);

    private static DispatchedGrantPayload? DeserializeAndHydrateGrantPayloadCore(
        string json,
        Guid invocationId,
        string intentScope,
        bool materializeDefaultEffectScope)
    {
        if (TryReadFastStandaloneJobPayload(json, invocationId, intentScope, materializeDefaultEffectScope, out var fastJobPayload))
        {
            return fastJobPayload;
        }

        var raw = JsonSerializer.Deserialize<DispatchedGrantPayload>(json, WireOptions);
        if (raw is null)
        {
            return null;
        }

        string effectiveScope = !string.IsNullOrEmpty(raw.WorkflowScope)
            ? raw.WorkflowScope
            : (raw.ContinuationContext?.Scope ?? intentScope);

        return raw with
        {
            GraphDigest = string.IsNullOrEmpty(raw.GraphDigest) ? EmptyGraphDigest : raw.GraphDigest,
            EffectScope = string.IsNullOrEmpty(raw.EffectScope)
                ? (materializeDefaultEffectScope ? invocationId.ToString("N") : null)
                : raw.EffectScope,
            ParsedEffectId = string.IsNullOrEmpty(raw.EffectScope) && !materializeDefaultEffectScope
                ? invocationId
                : raw.ParsedEffectId,
            WorkflowScope = effectiveScope,
            WorkflowVersion = raw.WorkflowVersion ?? 1,
            Generation = raw.Generation ?? 1L,
        };
    }

    private static bool TryReadFastStandaloneJobPayload(
        string json,
        Guid invocationId,
        string intentScope,
        bool materializeDefaultEffectScope,
        out DispatchedGrantPayload? parsed)
    {
        parsed = null;
        if (string.IsNullOrEmpty(json))
        {
            return false;
        }

        int maxUtf8 = Encoding.UTF8.GetMaxByteCount(json.Length);
        byte[]? rented = maxUtf8 <= 1024 ? null : ArrayPool<byte>.Shared.Rent(maxUtf8);
        Span<byte> utf8Buffer = rented is null ? stackalloc byte[1024] : rented.AsSpan();
        try
        {
            int byteLen = Encoding.UTF8.GetBytes(json.AsSpan(), utf8Buffer);
            var reader = new Utf8JsonReader(utf8Buffer[..byteLen], isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            bool isJob = false;
            string? deploymentId = null;
            string? graphDigest = null;
            string? workflowScope = null;
            long generation = 1L;
            string? jobName = null;
            int jobVersion = 1;
            string? operationKey = null;
            string? requestSchemaId = null;
            string? effectScope = null;
            Guid parsedEffectId = Guid.Empty;
            bool hasParsedEffectId = false;
            bool hydratePriorMemos = false;
            JsonElement input = default;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    if (reader.Read() || !isJob)
                    {
                        return false;
                    }

                    if (string.IsNullOrEmpty(effectScope))
                    {
                        if (materializeDefaultEffectScope)
                        {
                            effectScope = invocationId.ToString("N");
                            parsedEffectId = invocationId;
                            hasParsedEffectId = true;
                        }
                        else
                        {
                            parsedEffectId = invocationId;
                        }
                    }

                    parsed = new DispatchedGrantPayload
                    {
                        Kind = "job",
                        ParsedEffectId = parsedEffectId,
                        HasParsedEffectId = hasParsedEffectId,
                        DeploymentId = deploymentId,
                        GraphDigest = string.IsNullOrEmpty(graphDigest) ? EmptyGraphDigest : graphDigest,
                        WorkflowScope = string.IsNullOrEmpty(workflowScope) ? intentScope : workflowScope,
                        WorkflowVersion = 1,
                        Generation = generation,
                        RawJobName = jobName,
                        JobVersion = jobVersion,
                        RawOperationKey = operationKey,
                        RequestSchemaId = requestSchemaId,
                        EffectScope = effectScope,
                        HydratePriorMemos = hydratePriorMemos,
                        Input = input,
                    };
                    return true;
                }

                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    return false;
                }

                if (reader.ValueTextEquals("kind"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.String || !reader.ValueTextEquals("job"u8))
                    {
                        return false;
                    }

                    isJob = true;
                }
                else if (reader.ValueTextEquals("deploymentId"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        deploymentId = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        deploymentId = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("graphDigest"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        graphDigest = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        graphDigest = reader.ValueTextEquals("0000000000000000000000000000000000000000000000000000000000000000"u8)
                            ? EmptyGraphDigest
                            : reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("workflowScope"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        workflowScope = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        workflowScope = reader.ValueTextEquals("jobs:default"u8) ? "jobs:default" : reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("generation"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        generation = 1L;
                    }
                    else if (reader.TokenType != JsonTokenType.Number || !reader.TryGetInt64(out generation))
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("jobName"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        jobName = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        jobName = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("jobVersion"u8))
                {
                    if (!reader.Read() || reader.TokenType != JsonTokenType.Number || !reader.TryGetInt32(out jobVersion))
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("operationKey"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        operationKey = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        operationKey = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("requestSchemaId"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        requestSchemaId = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        requestSchemaId = reader.GetString();
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("effectScope"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    if (reader.TokenType == JsonTokenType.Null)
                    {
                        effectScope = null;
                    }
                    else if (reader.TokenType == JsonTokenType.String)
                    {
                        if (reader.ValueTextEquals("00000000000000000000000000000000"u8))
                        {
                            effectScope = ZeroEffectScope;
                            parsedEffectId = Guid.Empty;
                            hasParsedEffectId = true;
                        }
                        else
                        {
                            effectScope = reader.GetString();
                            if (Guid.TryParse(effectScope, out Guid parsedGuid))
                            {
                                parsedEffectId = parsedGuid;
                                hasParsedEffectId = true;
                            }
                        }
                    }
                    else
                    {
                        return false;
                    }
                }
                else if (reader.ValueTextEquals("hydratePriorMemos"u8))
                {
                    if (!reader.Read() || reader.TokenType is not (JsonTokenType.True or JsonTokenType.False))
                    {
                        return false;
                    }

                    hydratePriorMemos = reader.TokenType == JsonTokenType.True;
                }
                else if (reader.ValueTextEquals("input"u8))
                {
                    if (!reader.Read())
                    {
                        return false;
                    }

                    input = reader.TokenType == JsonTokenType.Null ? default : JsonElement.ParseValue(ref reader);
                }
                else
                {
                    return false;
                }
            }

            return false;
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    internal static string SerializeCarrierStubPayload(string workflowName, int workflowVersion)
    {
        _ = workflowName;
        _ = workflowVersion;
        return string.Empty;
    }

    internal static string SerializeStoredStateEnvelope(StateEnvelopeV1 state)
    {
        JsonElement payloadEl = UnwrapOrSerializeJsonElement(state.Payload);
        bool isCompactInline = string.Equals(state.Encoding, "inline", StringComparison.Ordinal) &&
            state.MaxInlineBytes == 262_144 &&
            MatchesPrefixedSha256(JsonMarshal.GetRawUtf8Value(payloadEl), state.Digest);
        return SerializeStoredStateEnvelope(state, payloadEl, isCompactInline);
    }

    internal static string SerializeStoredStateEnvelope(StateEnvelopeV1 state, JsonElement payloadEl, bool isCompactInline)
    {
        if (isCompactInline)
        {
            return HttpStepExecutor.SerializeToString(
                new CompactStoredStateEnvelope
                {
                    SchemaId = state.SchemaId,
                    SchemaVersion = state.SchemaVersion,
                    Payload = payloadEl,
                },
                ServerWireJson.CompactStoredStateEnvelope);
        }

        return HttpStepExecutor.SerializeToString(state, ServerWireJson.StateEnvelopeV1);
    }

    internal static StateEnvelopeV1? DeserializeStoredStateEnvelope(string json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        if (root.TryGetProperty("digest", out _))
        {
            return JsonSerializer.Deserialize(json, ServerWireJson.StateEnvelopeV1);
        }

        string schemaId = root.GetProperty("schemaId").GetString()!;
        int schemaVersion = root.TryGetProperty("schemaVersion", out var verProp) ? verProp.GetInt32() : 1;
        JsonElement payload = root.TryGetProperty("payload", out var pProp) ? pProp.Clone() : default;
        return new StateEnvelopeV1
        {
            SchemaId = schemaId,
            SchemaVersion = schemaVersion,
            Digest = ComputeFastPrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };
    }

    internal static string SerializeStoredStagedDispatch(StagedDispatchIntentV1 staged) =>
        HttpStepExecutor.SerializeToString(
            new CompactStoredStagedDispatch
            {
                JobName = staged.JobName,
                JobVersion = staged.JobVersion != 1 ? staged.JobVersion : null,
                OperationKey = staged.OperationKey,
                RequestSchemaId = staged.RequestSchemaId,
                DeadlineUtc = staged.DeadlineUtc,
                Request = UnwrapOrSerializeJsonElement(staged.Request),
                FairnessKey = string.IsNullOrEmpty(staged.FairnessKey) ? null : staged.FairnessKey,
                Pool = string.IsNullOrEmpty(staged.Pool) ? null : staged.Pool,
            },
            ServerWireJson.CompactStoredStagedDispatch);

    private static string ComputePayloadSha256Hex(string payloadJson)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(Encoding.UTF8.GetBytes(payloadJson), hash);
        return Convert.ToHexStringLower(hash);
    }

    internal async ValueTask<WorkflowInspectedApproval?> DecideServerApprovalAsync(
        Guid approvalId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken)
    {
        if (approvalId == Guid.Empty || decisionId == Guid.Empty || string.IsNullOrWhiteSpace(actor))
        {
            return null;
        }

        return await this.DecideApprovalThroughKernelAsync(approvalId, decisionId, actor, approved, grants, cancellationToken);
    }

    internal void ArmLocalWakeTimer(DateTimeOffset wakeAtUtc, bool notifyPeers, string? pool = null)
    {
        if (notifyPeers)
        {
            PostgresWakeNotifier.SharedFor(this.dataSource).ScheduleNotify(pool ?? this.options.DefaultPool);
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

            DateTimeOffset now = this.clock.GetUtcNow();
            TimeSpan due = wakeAtUtc > now ? wakeAtUtc - now : TimeSpan.Zero;
            if (due > TimeSpan.FromDays(1))
            {
                due = TimeSpan.FromDays(1);
            }

            this.armedWakeUtcTicks = targetTicks;
            if (this.wakeTimer is null)
            {
                this.wakeTimer = this.clock.CreateTimer(
                    static s => ((ServerWorkflowRuntime)s!).OnWakeTimerFired(),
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
        bool alreadyDisposed;
        lock (this.wakeTimerGate)
        {
            alreadyDisposed = this.timersDisposed;
            Volatile.Write(ref this.timersDisposed, true);
            this.armedWakeUtcTicks = long.MaxValue;
            timer = this.wakeTimer;
            this.wakeTimer = null;
        }

        if (!alreadyDisposed)
        {
            await this.timerStopCts.CancelAsync();
        }

        if (timer is not null)
        {
            await timer.DisposeAsync();
        }

        await this.timedSweepGate.WaitAsync();
        this.timedSweepGate.Release();
    }

    private void OnWakeTimerFired()
    {
        CancellationToken stopToken;
        lock (this.wakeTimerGate)
        {
            this.armedWakeUtcTicks = long.MaxValue;
            if (this.timersDisposed)
            {
                return;
            }

            stopToken = this.timerStopCts.Token;
        }

        this.Detached.Run(() => this.ServeDueWaitsAsync(stopToken));
    }

    /// <summary>Serves the due waits of a wake timer. Nothing awaits this task, so it logs a failure. The recovery sweep serves the wait later.</summary>
    private async Task ServeDueWaitsAsync(CancellationToken stopToken)
    {
        try
        {
            await this.DrainDueTimedWaitsAsync(stopToken);
        }
        catch (Exception error) when (error is DueWaitNotServedException or NpgsqlException or InvalidOperationException or TimeoutException)
        {
            WakeTimerFaulted(this.Logger, error);
        }
    }

    internal static StagedDispatchIntentV1? DeserializeStoredStagedDispatch(string json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        if (root.TryGetProperty("jobName", out _))
        {
            return JsonSerializer.Deserialize(json, ServerWireJson.StagedDispatchIntentV1);
        }

        if (!root.TryGetProperty("j", out _))
        {
            return null;
        }

        return HydrateCompactStagedDispatchElement(root);
    }

    private static StagedDispatchIntentV1 HydrateCompactStagedDispatchElement(JsonElement el) =>
        new()
        {
            JobName = el.GetProperty("j").GetString()!,
            JobVersion = el.TryGetProperty("v", out var vProp) && vProp.ValueKind == JsonValueKind.Number ? vProp.GetInt32() : 1,
            OperationKey = el.GetProperty("k").GetString()!,
            RequestSchemaId = el.GetProperty("s").GetString()!,
            DeadlineUtc = el.GetProperty("u").GetString()!,
            Request = el.TryGetProperty("q", out var qProp) ? qProp.Clone() : default(JsonElement),
            FairnessKey = el.TryGetProperty("f", out var fProp) && fProp.ValueKind == JsonValueKind.String ? fProp.GetString() : null,
            Pool = el.TryGetProperty("o", out var oProp) && oProp.ValueKind == JsonValueKind.String ? oProp.GetString() : null,
        };

    /// <summary>The binding of a workflow to the deployment or program that a new run pins.</summary>
    /// <param name="DeploymentId">The deployment id that the run stores.</param>
    /// <param name="GraphDigest">The digest that the run pins.</param>
    /// <param name="Table">
    /// The node table, or null when the host has none: no deployment and no registration declares the workflow, or the
    /// caller named a deployment that does not declare it. Only a binding with no table can belong to a published program.
    /// </param>
    private sealed record RegisteredWorkflowBinding(
        string DeploymentId,
        string GraphDigest,
        WorkflowTransitionTable? Table);

    /// <summary>The longest delay of a timer of <see cref="TimeProvider"/>.</summary>
    private static readonly TimeSpan LongestTimer = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    internal sealed record DispatchedGrantPayload
    {
        [JsonPropertyName("kind")]
        public required string Kind { get; init; }

        [JsonIgnore]
        internal Guid ParsedEffectId { get; init; }

        [JsonIgnore]
        internal bool HasParsedEffectId { get; init; }

        [JsonPropertyName("deploymentId")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? DeploymentId { get; init; }

        /// <summary>Gets the signed handler contract selected for a standalone job at admission.</summary>
        [JsonPropertyName("fetchBindingDigest")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? FetchBindingDigest { get; init; }

        [JsonPropertyName("graphDigest")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? GraphDigest { get; init; }

        [JsonPropertyName("workflowName")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? WorkflowName { get; init; }

        [JsonPropertyName("workflowVersion")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public int? WorkflowVersion { get; init; }

        [JsonPropertyName("workflowScope")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? WorkflowScope { get; init; }

        [JsonPropertyName("generation")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public long? Generation { get; init; }

        [JsonPropertyName("jobName")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? RawJobName { get; init; }

        [JsonIgnore]
        public string JobName
        {
            get => this.RawJobName ?? string.Empty;
            init => this.RawJobName = string.IsNullOrEmpty(value) ? null : value;
        }

        [JsonPropertyName("jobVersion")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public int JobVersion { get; init; } = 1;

        [JsonPropertyName("operationKey")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? RawOperationKey { get; init; }

        [JsonIgnore]
        public string OperationKey
        {
            get => this.RawOperationKey ?? string.Empty;
            init => this.RawOperationKey = string.IsNullOrEmpty(value) ? null : value;
        }

        [JsonPropertyName("requestSchemaId")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? RequestSchemaId { get; init; }

        [JsonPropertyName("effectScope")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? EffectScope { get; init; }

        [JsonPropertyName("hydratePriorMemos")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public bool HydratePriorMemos { get; init; }

        [JsonPropertyName("input")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public JsonElement Input { get; init; }

        [JsonPropertyName("continuationContext")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public StepContinuationContextV1? ContinuationContext { get; init; }

        [JsonPropertyName("workflowStart")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public ServerWorkflowStartRequest? WorkflowStart { get; init; }

        /// <summary>
        /// Gets the deadline that a published program states for the dispatch, or null for a step of a worker graph. The
        /// step does not begin when its admission is at this instant or later.
        /// </summary>
        [JsonPropertyName("admissionDeadlineUtc")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? AdmissionDeadlineUtc { get; init; }

        /// <summary>Gets the rollback step whose compensation job this is, or null for the job of a node.</summary>
        [JsonPropertyName("rollback")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public EmbeddedKernelStagedDispatch? Rollback { get; init; }

        [JsonIgnore]
        public string EffectiveGraphDigest => string.IsNullOrEmpty(this.GraphDigest) ? EmptyGraphDigest : this.GraphDigest;

        [JsonIgnore]
        public int EffectiveWorkflowVersion => this.WorkflowVersion ?? 1;

        [JsonIgnore]
        public long EffectiveGeneration => Math.Max(1L, this.Generation ?? 1L);
    }
}

/// <summary>
/// PostgreSQL <see cref="IWorkflowInspectionSource"/> reading <c>bifrost_server.workflow_run</c> cursors
/// and <c>bifrost_allocation</c> pool slices for <c>Bifrost.Server</c> hosts.
/// </summary>
internal sealed class ServerPostgresInspectionSource(
    NpgsqlDataSource dataSource,
    ServerWorkflowRuntime runtime) : IWorkflowInspectionSource
{
    public ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsAsync(
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default) =>
        runtime.ReadServerInspectedRunsAsync(null, workflow, maxRuns, cancellationToken);

    public ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsForTenantAsync(
        string tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default) =>
        runtime.ReadServerInspectedRunsAsync(tenant, workflow, maxRuns, cancellationToken);

    public ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(CancellationToken cancellationToken = default) =>
        ServerWorkflowStore.ReadPoolStoreAsync(dataSource, cancellationToken);

    public ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsAsync(
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default) =>
        this.ReadApprovalsCoreAsync(tenant: null, includeResolved, maxApprovals, cancellationToken);

    public ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsForTenantAsync(
        string tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        return this.ReadApprovalsCoreAsync(tenant, includeResolved, maxApprovals, cancellationToken);
    }

    private ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsCoreAsync(
        string? tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxApprovals);
        return ServerWorkflowStore.ReadApprovalsAsync(dataSource, tenant, includeResolved, maxApprovals, cancellationToken);
    }

    public ValueTask<WorkflowInspectedApproval?> FindApprovalAsync(
        Guid cursorId,
        CancellationToken cancellationToken = default)
    {
        if (cursorId == Guid.Empty)
        {
            return ValueTask.FromResult<WorkflowInspectedApproval?>(null);
        }

        return ServerWorkflowStore.FindApprovalAsync(dataSource, cursorId, cancellationToken);
    }

    public ValueTask<WorkflowInspectedApproval?> DecideApprovalAsync(
        Guid cursorId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken = default) =>
        runtime.DecideServerApprovalAsync(cursorId, decisionId, actor, approved, grants, cancellationToken);
}

internal sealed record CompactStoredStateEnvelope
{
    [JsonPropertyName("schemaId")]
    public required string SchemaId { get; init; }

    [JsonPropertyName("schemaVersion")]
    public required int SchemaVersion { get; init; }

    [JsonPropertyName("payload")]
    public required JsonElement Payload { get; init; }
}

internal sealed record CompactStoredStagedDispatch
{
    [JsonPropertyName("j")]
    public required string JobName { get; init; }

    [JsonPropertyName("v")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? JobVersion { get; init; }

    [JsonPropertyName("k")]
    public required string OperationKey { get; init; }

    [JsonPropertyName("s")]
    public required string RequestSchemaId { get; init; }

    [JsonPropertyName("u")]
    public required string DeadlineUtc { get; init; }

    [JsonPropertyName("q")]
    public required JsonElement Request { get; init; }

    [JsonPropertyName("f")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? FairnessKey { get; init; }

    [JsonPropertyName("o")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Pool { get; init; }
}
