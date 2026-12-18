// =============================================================================
// <copyright file="ServerWorkflowRuntime.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Concurrent;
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
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Stateless PostgreSQL-backed coordinator and dispatcher runtime for <c>LevelUp.Bifrost.Server</c>,
/// driving standalone jobs and multi-step workflows over <see cref="PostgresWorkDispatcher"/>,
/// <see cref="HttpStepExecutor"/>, and <see cref="HttpRemoteContinuationBindings"/>.
/// </summary>
public sealed partial class ServerWorkflowRuntime
{
    internal const string EmptyGraphDigest = "0000000000000000000000000000000000000000000000000000000000000000";

    private const string ZeroEffectScope = "00000000000000000000000000000000";

    private const int ResidentPayloadRingMask = 0xFFFF;

    private static readonly IReadOnlyDictionary<string, int> EmptyLoopIterations = new Dictionary<string, int>(StringComparer.Ordinal);

    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private readonly ServerKernel kernel;
    private readonly NpgsqlDataSource dataSource;
    private readonly BifrostServerOptions options;
    private readonly HttpStepExecutor stepExecutor;
    private readonly HttpRemoteContinuationBindings remoteBindings;
    private readonly PostgresWorkDispatcher dispatcher;
    private readonly ServerDeploymentRegistry? deploymentRegistry;
    private readonly ServerDirectClaimSession? directClaimSession;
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
        ServerDirectClaimSession? directClaimSession,
        TimeProvider? clock = null)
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
        this.kernel = new ServerKernel(this);
    }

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
        string? expectedSystem = null)
    {
        var allocator = new PostgresAllocator();
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        if (expectedSystem is not null)
        {
            await using var identity = new NpgsqlCommand("SELECT system_identifier::text FROM pg_control_system()", connection);
            if (!string.Equals(await identity.ExecuteScalarAsync(cancellationToken) as string, expectedSystem, StringComparison.Ordinal))
                throw new InvalidOperationException("PostgreSQL workload identity mismatch.");
        }

        await using (var allocatorTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await allocator.InitializeAsync(allocatorTx, cancellationToken);
            await allocatorTx.CommitAsync(cancellationToken);
        }

        await using (var effectsTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), effectsTx, cancellationToken);
            await effectsTx.CommitAsync(cancellationToken);
        }

        await using (var workflowTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), workflowTx, cancellationToken);
            await workflowTx.CommitAsync(cancellationToken);
        }

        if (!string.IsNullOrWhiteSpace(defaultPool))
        {
            AllocationLimits poolLimits = limits ?? new AllocationLimits
            {
                Pool = 128,
                PerTenant = 128,
                FirstInFirstOut = true,
            };
            var topology = poolLimits.RelaxedPriority?.Bind();
            int relaxedVersion = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion;
            int relaxedSizingInput = topology?.SizingInput ?? 0;
            bool relaxedExplicit = topology?.ExplicitSizing ?? false;
            int relaxedStripes = topology?.StripeCount ?? 0;
            string? virtualPolicy = string.IsNullOrEmpty(poolLimits.OrderingIdentity) ? null : poolLimits.OrderingIdentity;
            object fairnessPending = poolLimits.FairnessKey is { } fkPending ? fkPending.Pending : DBNull.Value;
            object fairnessConcurrency = poolLimits.FairnessKey is { } fkConc ? fkConc.Concurrency : DBNull.Value;

            await using var poolSeed = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.pool
                    (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy, relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes, fairness_pending, fairness_concurrency)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (pool) DO UPDATE
                SET workflow_capacity = EXCLUDED.workflow_capacity,
                    workflow_tenant_capacity = EXCLUDED.workflow_tenant_capacity,
                    virtual_policy = EXCLUDED.virtual_policy,
                    relaxed_version = EXCLUDED.relaxed_version,
                    relaxed_sizing_input = EXCLUDED.relaxed_sizing_input,
                    relaxed_explicit = EXCLUDED.relaxed_explicit,
                    relaxed_stripes = EXCLUDED.relaxed_stripes,
                    fairness_pending = EXCLUDED.fairness_pending,
                    fairness_concurrency = EXCLUDED.fairness_concurrency
                WHERE bifrost_allocation.pool.workflow_capacity IS NULL
                """,
                connection);
            poolSeed.Parameters.AddWithValue(defaultPool);
            poolSeed.Parameters.AddWithValue(pendingCapacity);
            poolSeed.Parameters.AddWithValue(tenantPendingCapacity);
            poolSeed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)virtualPolicy ?? DBNull.Value });
            poolSeed.Parameters.AddWithValue(relaxedVersion);
            poolSeed.Parameters.AddWithValue(relaxedSizingInput);
            poolSeed.Parameters.AddWithValue(relaxedExplicit);
            poolSeed.Parameters.AddWithValue(relaxedStripes);
            poolSeed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = fairnessPending });
            poolSeed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = fairnessConcurrency });
            if (await poolSeed.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                poolSeed.CommandText = """
                    SELECT (virtual_policy, relaxed_version, relaxed_sizing_input, relaxed_explicit,
                            relaxed_stripes, fairness_pending, fairness_concurrency)
                        IS NOT DISTINCT FROM ($4, $5, $6, $7, $8, $9, $10)
                    FROM bifrost_allocation.pool WHERE pool = $1
                    """;
                if (await poolSeed.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    throw new InvalidOperationException(
                        $"Pool '{defaultPool}' has a different stored dispatch topology. Restore the configured limits or use a new pool.");
                }
            }
        }
    }

    internal static PostgresWorkDispatcher CreateCommittedPoolDispatcher(
        NpgsqlDataSource dataSource,
        string pool,
        AllocationLimits limits,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        PostgresWorkDispatcherOptions options)
    {
        options.RequireCommittedLease = true;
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
    public void RegisterCompiledService(string deploymentId, CompiledService service)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);
        ArgumentNullException.ThrowIfNull(service);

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

    private async ValueTask<bool> IsIdempotentStandaloneJobReplayAsync(
        string tenant,
        string jobScope,
        Guid invocationId,
        string operationKey,
        byte[] expectedFingerprint,
        string? fairnessKey,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1
                FROM bifrost_allocation.intent
                WHERE tenant = $1
                  AND invocation_id = $2
                  AND scope = $3
                  AND generation = 1
                  AND pool = $4
                  AND operation_key = $5
                  AND request_fingerprint = $6
                  AND fairness_key IS NOT DISTINCT FROM $7
            )
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(invocationId);
        cmd.Parameters.AddWithValue(jobScope);
        cmd.Parameters.AddWithValue(this.options.DefaultPool);
        cmd.Parameters.AddWithValue(operationKey);
        cmd.Parameters.AddWithValue(expectedFingerprint);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)fairnessKey ?? DBNull.Value });
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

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
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT i.invocation_id,
                   COALESCE(i.work_id, i.invocation_id),
                   i.payload,
                   i.outcome_kind,
                   COALESCE(
                       i.result_reference,
                       (SELECT o.result_reference
                        FROM bifrost_allocation.outcome AS o
                        WHERE o.tenant = i.tenant AND o.work_id = i.work_id
                        ORDER BY o.revision DESC
                        LIMIT 1)),
                   COALESCE(
                       i.outcome_reason,
                       (SELECT o.reason
                        FROM bifrost_allocation.outcome AS o
                        WHERE o.tenant = i.tenant AND o.work_id = i.work_id
                        ORDER BY o.revision DESC
                        LIMIT 1)),
                   i.lease_id,
                   i.lease_expires_at > clock_timestamp()
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = $1
              AND (i.invocation_id = $2 OR i.work_id = $2)
              AND (i.scope LIKE 'job:%' OR i.scope LIKE 'jobs:%')
              AND i.payload <> ''
            LIMIT 1
            """,
            connection);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(id);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        Guid invocationId = reader.GetGuid(0);
        Guid workId = reader.GetGuid(1);
        string payloadText = reader.GetString(2);
        short? outcomeKind = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetInt16(3);
        string? resultRef = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
        string? reason = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
        bool hasLease = !await reader.IsDBNullAsync(6, cancellationToken) && !await reader.IsDBNullAsync(7, cancellationToken) && reader.GetBoolean(7);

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

    private async ValueTask<ServerWorkflowSnapshot> StartWorkflowPreValidatedAsync(
        string tenant,
        ServerWorkflowStartRequest request,
        ValidatedStateEnvelope validatedInitial,
        CancellationToken cancellationToken)
    {
        if (this.knownStartedRuns.ContainsKey((tenant, request.WorkflowName, request.WorkflowVersion, request.Scope)))
        {
            var existing = await this.QueryWorkflowStateAsync(tenant, request.WorkflowName, request.WorkflowVersion, request.Scope, cancellationToken);
            if (existing is not null)
            {
                return existing;
            }
        }

        var binding = await this.ResolveWorkflowBindingAsync(tenant, request.WorkflowName, request.WorkflowVersion, request.DeploymentId, cancellationToken);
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

    // Bind this endpoint's key to the immutable input as well as the unique tenant/workflow/scope.
    // The caller can choose a fresh transport deadline when reconciling an ambiguous result.
    internal async ValueTask<ServerWorkflowSnapshot> StartWithDeadlineAsync(
        string tenant, ServerWorkflowStartRequest request, DateTimeOffset deadline, CancellationToken cancellationToken)
    {
        string identity = "start-v1:" + Convert.ToHexStringLower(
            SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(request, WireOptions)));
        var snapshot = await this.StartWorkflowAsync(
            tenant, request with { OperationKey = identity, AdmissionDeadline = deadline }, cancellationToken);
        await using var command = this.dataSource.CreateCommand("""
            SELECT operation_key FROM bifrost_server.workflow_run WHERE tenant = $1 AND run_id = $2
            """);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(snapshot.RunId);
        if (!string.Equals(await command.ExecuteScalarAsync(cancellationToken) as string, identity, StringComparison.Ordinal))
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

            var signal = new ServerWorkflowSignalRequest
            {
                SignalName = request.SignalName,
                DeduplicationId = request.SignalDeduplicationId,
                Payload = request.SignalPayload,
            };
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

        ServerWorkflowRunStatus lockedStatus;
        await using (var connection = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            long lockedGeneration;
            await using (var lockRunCmd = new NpgsqlCommand(
                """
                SELECT status, generation
                FROM bifrost_server.workflow_run
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                FOR NO KEY UPDATE
                """,
                connection,
                tx))
            {
                lockRunCmd.Parameters.AddWithValue(tenant);
                lockRunCmd.Parameters.AddWithValue(workflowName);
                lockRunCmd.Parameters.AddWithValue(workflowVersion);
                lockRunCmd.Parameters.AddWithValue(scope);
                await using var reader = await lockRunCmd.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken))
                {
                    throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");
                }

                lockedStatus = Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(0), ignoreCase: true);
                lockedGeneration = reader.GetInt64(1);
            }

            JsonElement incomingPayloadElement = ToJsonElement(signal.Payload);
            string incomingPayloadText = incomingPayloadElement.GetRawText();
            string incomingPayloadSha = ComputePayloadSha256Hex(incomingPayloadText);
            bool alreadyRecorded = false;
            await using (var existsSigCmd = new NpgsqlCommand(
                """
                SELECT signal_name = $6 AND payload = $7::jsonb
                FROM bifrost_server.workflow_signal
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                  AND deduplication_id = $5
                """,
                connection,
                tx))
            {
                existsSigCmd.Parameters.AddWithValue(tenant);
                existsSigCmd.Parameters.AddWithValue(workflowName);
                existsSigCmd.Parameters.AddWithValue(workflowVersion);
                existsSigCmd.Parameters.AddWithValue(scope);
                existsSigCmd.Parameters.AddWithValue(signal.DeduplicationId);
                existsSigCmd.Parameters.AddWithValue(signal.SignalName);
                existsSigCmd.Parameters.AddWithValue(incomingPayloadText);
                if (await existsSigCmd.ExecuteScalarAsync(cancellationToken) is bool matches)
                {
                    if (!matches)
                    {
                        throw new InvalidOperationException("The signal delivery identity already exists with a different payload or schema.");
                    }

                    alreadyRecorded = true;
                }
            }

            if (!alreadyRecorded)
            {
                if (requiredAwakeableGeneration.HasValue && lockedGeneration != requiredAwakeableGeneration.Value)
                {
                    throw new InvalidOperationException(
                        $"Awakeable generation {requiredAwakeableGeneration.Value} was superseded by generation {lockedGeneration} on '{scope}'.");
                }

                if (IsTerminal(lockedStatus))
                {
                    throw new InvalidOperationException(
                        $"Workflow run '{workflowName}@{workflowVersion}/{scope}' is already terminal ({lockedStatus}).");
                }

                await using var insertSignal = new NpgsqlCommand(
                    """
                    INSERT INTO bifrost_server.workflow_signal AS saved
                        (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload, consumed, awakeable_generation, payload_sha256)
                    VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, false, $8, $9)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO UPDATE
                    SET payload = saved.payload
                    WHERE saved.payload = EXCLUDED.payload AND saved.signal_name = EXCLUDED.signal_name
                    """,
                    connection,
                    tx);
                insertSignal.Parameters.AddWithValue(tenant);
                insertSignal.Parameters.AddWithValue(workflowName);
                insertSignal.Parameters.AddWithValue(workflowVersion);
                insertSignal.Parameters.AddWithValue(scope);
                insertSignal.Parameters.AddWithValue(signal.DeduplicationId);
                insertSignal.Parameters.AddWithValue(signal.SignalName);
                insertSignal.Parameters.AddWithValue(incomingPayloadText);
                insertSignal.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)requiredAwakeableGeneration ?? DBNull.Value });
                insertSignal.Parameters.AddWithValue(incomingPayloadSha);
                if (await insertSignal.ExecuteNonQueryAsync(cancellationToken) != 1)
                {
                    throw new InvalidOperationException("The signal delivery identity already exists with a different payload or schema.");
                }
            }
            else if (requiredAwakeableGeneration.HasValue && lockedGeneration != requiredAwakeableGeneration.Value)
            {
                throw new InvalidOperationException(
                    $"Awakeable generation {requiredAwakeableGeneration.Value} was superseded by generation {lockedGeneration} on '{scope}'.");
            }

            await tx.CommitAsync(cancellationToken);
        }

        var snapshot = (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
        if (IsTerminal(snapshot.Status) || snapshot.Status == ServerWorkflowRunStatus.Paused)
        {
            return snapshot;
        }

        return await this.DrainBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken)
            ?? snapshot;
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
    public async ValueTask<ServerWorkflowSnapshot?> QueryWorkflowStateAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.deployment_id, wr.graph_digest, wr.generation, wr.revision, wr.status, wr.current_node,
                   COALESCE(cp.state_envelope::text, '{}'), wr.started_at, wr.updated_at
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
            """,
            connection);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        Guid runId = reader.GetGuid(0);
        string deploymentId = reader.GetString(1);
        string graphDigest = reader.GetString(2);
        long generation = reader.GetInt64(3);
        int revision = reader.GetInt32(4);
        var status = Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(5), ignoreCase: true);
        string? currentNode = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
        string stateJson = reader.GetString(7);
        DateTimeOffset startedAt = await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);
        DateTimeOffset updatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken);

        var envelope = DeserializeStoredStateEnvelope(stateJson)
            ?? throw new InvalidOperationException("Stored workflow state_envelope could not be deserialized.");

        return new ServerWorkflowSnapshot
        {
            RunId = runId,
            Tenant = tenant,
            WorkflowName = workflowName,
            WorkflowVersion = workflowVersion,
            Scope = scope,
            DeploymentId = deploymentId,
            GraphDigest = graphDigest,
            Generation = generation,
            Revision = revision,
            Status = status,
            CurrentNode = currentNode,
            State = envelope,
            StartedAtUtc = startedAt,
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

    internal async ValueTask<AllocationOutcome> ExecuteDispatchedGrantAsync(
        AllocatedWorkGrant grant,
        CancellationToken cancellationToken,
        bool fromDispatcherWorker = true)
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
                payload = await this.TryHydrateCarrierStepPayloadFromRunAsync(
                    grant.Tenant,
                    grant.InvocationId,
                    grant.WorkId,
                    grant.KernelLease,
                    stub: null,
                    cancellationToken);
                if (payload is null)
                {
                    await this.LeaveLanesAsync(grant, grant, lease, fromDispatcherWorker);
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
                    await this.LeaveLanesAsync(grant, grant, lease, fromDispatcherWorker);
                    return new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "MalformedLeasePayload");
                }
            }
        }

        if (payload is null)
        {
            await this.LeaveLanesAsync(grant, grant, lease, fromDispatcherWorker);
            return new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "NullLeasePayload");
        }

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
                await this.LeaveLanesAsync(grant, grant, lease, fromDispatcherWorker);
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
        var attempt = new HttpStepExecutor.AttemptArtifacts();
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

                Guid effectGuid = currentPayload.ParsedEffectId != Guid.Empty
                    ? currentPayload.ParsedEffectId
                    : (currentPayload.HasParsedEffectId
                        ? Guid.Empty
                        : (string.IsNullOrEmpty(currentPayload.EffectScope)
                            ? currentGrant.InvocationId
                            : (Guid.TryParse(currentPayload.EffectScope, out Guid parsedEffect) ? parsedEffect : currentGrant.InvocationId)));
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
                string? effectiveDeploymentId = !string.IsNullOrWhiteSpace(currentPayload.DeploymentId)
                    ? currentPayload.DeploymentId
                    : this.deploymentRegistry is not null
                        ? await this.deploymentRegistry.TryResolveJobDeploymentForNewStartAsync(
                            currentGrant.Tenant,
                            currentPayload.JobName,
                            currentPayload.JobVersion,
                            null,
                            cancellationToken)
                        : null;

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
                    AttemptId = Guid.Empty,
                    EffectId = effectGuid,
                    ActivationId = effectiveDeploymentId ?? "server-v1",
                    GraphDigest = effectiveGraphDigest,
                    Executable = cachedExecutable,
                    OperationKey = currentPayload.OperationKey,
                    InputSchema = currentPayload.RequestSchemaId ?? "bifrost.json",
                    InputUtf8 = ReadOnlyMemory<byte>.Empty,
                    ResultSchema = "bifrost.json",
                    ExecutionDeadline = currentLease.ExpiresAt,
                    ExpectedRunRevision = currentPayload.ContinuationContext?.ExpectedRunRevision,
                };

                bool workflowStep = string.Equals(currentPayload.Kind, "workflow-step", StringComparison.Ordinal) &&
                    currentPayload.WorkflowName is not null &&
                    currentPayload.WorkflowScope is not null;
                bool checkSuccessInBatch = !workflowStep && fromDispatcherWorker;
                bool checkSuccessInLane = (workflowStep && currentGrant.KernelLease) || checkSuccessInBatch;
                attempt.Reset();

                if (openSession is not null &&
                    (!workflowStep ||
                     currentPayload.ContinuationContext is null ||
                     !string.Equals(openSession.DeploymentId, effectiveDeploymentId, StringComparison.Ordinal)))
                {
                    await openSession.DisposeAsync();
                    openSession = null;
                    omitSpeculativeEchoOnContinue = false;
                }

                StepExecutionOutcome stepOutcome;
                if (openSession is not null)
                {
                    bool omitEcho = omitSpeculativeEchoOnContinue &&
                        attemptNumber == 1 &&
                        !currentPayload.HydratePriorMemos;
                    omitSpeculativeEchoOnContinue = false;
                    (stepOutcome, bool keepOpen) = await openSession.ContinueAsync(
                        stepRequest,
                        attemptNumber,
                        currentPayload.ContinuationContext!,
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
                    if (canReuseSession ||
                        (workflowStep &&
                         this.stepExecutor.CanUseFusedStepSession(
                             currentGrant.Tenant,
                             effectiveDeploymentId,
                             currentPayload.ContinuationContext)))
                    {
                        (stepOutcome, openSession) = await this.stepExecutor.ExecuteOrOpenSessionAsync(
                            stepRequest,
                            attemptNumber,
                            effectiveDeploymentId,
                            workflowStep ? currentPayload.ContinuationContext : null,
                            currentPayload.Input,
                            checkSuccessInLane,
                            attempt,
                            cancellationToken,
                            hydratePriorMemos: currentPayload.HydratePriorMemos,
                            preFormattedEffectScope: preFormattedEffectScope,
                            reusableSession: canReuseSession);
                    }
                    else
                    {
                        stepOutcome = await this.stepExecutor.ExecuteCoreInternalAsync(
                            stepRequest,
                            attemptNumber,
                            effectiveDeploymentId,
                            currentPayload.ContinuationContext,
                            currentPayload.Input,
                            checkSuccessInLane,
                            attempt,
                            cancellationToken,
                            hydratePriorMemos: currentPayload.HydratePriorMemos,
                            preFormattedEffectScope: preFormattedEffectScope);
                    }
                }

                var speculative = attempt.Continuation;

                if (stepOutcome.Outcome.Kind == AllocationOutcomeKind.Superseded)
                {
                    await this.LeaveLanesAsync(grant, currentGrant, currentLease, fromDispatcherWorker);
                    return stepOutcome.Outcome;
                }

                if (attempt.Retryable &&
                    stepOutcome.Outcome.Kind == AllocationOutcomeKind.Failed &&
                    attemptNumber < 4)
                {
                    if (openSession is not null)
                    {
                        await openSession.ReleaseToPoolOrDisposeAsync();
                        openSession = null;
                    }

                    AllocationLease? rotatedLease = null;
                    if (currentGrant.KernelLease)
                    {
                        rotatedLease = await this.kernel.TryRotateKernelLeaseForRetryAsync(currentGrant, currentLease, DescribeRun(currentPayload), cancellationToken);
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

                        await Task.Delay(TimeSpan.FromMilliseconds(25), cancellationToken);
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
                        await this.kernel.TryYieldKernelLeaseAsync(currentGrant, currentLease, DescribeRun(currentPayload), recheckAt, cancellationToken))
                    {
                        return new AllocationOutcome(AllocationOutcomeKind.None, Reason: stepOutcome.YieldReason);
                    }

                    await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
                    await using var releaseCmd = new NpgsqlCommand(
                        """
                        UPDATE bifrost_allocation.intent
                        SET lease_id = NULL,
                            lease_expires_at = NULL,
                            first_grant_after = $4
                        WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND outcome_kind IS NULL
                        """,
                        conn);
                    releaseCmd.Parameters.AddWithValue(currentGrant.Tenant);
                    releaseCmd.Parameters.AddWithValue(currentGrant.WorkId);
                    releaseCmd.Parameters.AddWithValue(currentLease.LeaseId);
                    releaseCmd.Parameters.AddWithValue(recheckAt);
                    await releaseCmd.ExecuteNonQueryAsync(cancellationToken);
                    return new AllocationOutcome(AllocationOutcomeKind.None, Reason: stepOutcome.YieldReason);
                }

                string? resultText = workflowStep
                    ? null
                    : stepOutcome.Outcome.Kind == AllocationOutcomeKind.Succeeded
                        ? FormatStandaloneSucceededResult(stepOutcome.Result)
                        : null;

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
                        var fused = await this.kernel.EnqueueFusedStepHandoffAsync(
                            currentGrant,
                            currentLease,
                            DescribeRun(currentPayload),
                            new ServerTransition(this, speculative!, validatedNext),
                            cancellationToken);
                        if (fused is { } nextStep)
                        {
                            grant.ActiveLeaseOverride = (nextStep.NextGrant.WorkId, nextStep.NextLease.LeaseId);
                            currentGrant = nextStep.NextGrant;
                            currentLease = nextStep.NextLease;
                            currentPayload = nextStep.NextPayload;
                            kernelAttemptNumber = 1;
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
                            (!fromDispatcherWorker || grant.DirectSingleSlotRunToken is not null || this.dispatcher.AvailableDirectSlots >= 0) &&
                            await this.kernel.EnqueueFusedTerminalStepAsync(
                                grant,
                                currentGrant,
                                currentLease,
                                DescribeRun(currentPayload),
                                resultText ?? string.Empty,
                                new ServerTransition(this, speculative, validatedNext),
                                fromDispatcherWorker,
                                cancellationToken))
                        {
                            grant.CompletedInline = true;
                            return new AllocationOutcome(
                                AllocationOutcomeKind.Succeeded,
                                ResultReference: resultText);
                        }
                    }

                    if (canFuse &&
                        speculative is { NextDispatch: null, NextNode: { Length: > 0 }, SleepDurationMs: { } } &&
                        !await this.stepExecutor.StepStore.HasUnconfirmedExternalEffectsAsync(
                            currentGrant.Tenant, currentGrant.InvocationId, currentGrant.WorkId, cancellationToken))
                    {
                        var sleepTransition = new ServerTransition(this, speculative, validatedNext);
                        if (sleepTransition.WakeAtUtc is { } fusedSleepWake &&
                            await this.kernel.TryParkSleepAsync(
                                currentGrant.Tenant,
                                DescribeRun(currentPayload),
                                sleepTransition.ExpectedRunRevision,
                                currentGrant.WorkId,
                                currentLease.LeaseId,
                                sleepTransition.PreparedInvocationId ?? Guid.CreateVersion7(),
                                this.options.DefaultPool,
                                fusedSleepWake,
                                sleepTransition.NextNode!,
                                Guid.CreateVersion7().ToString("N"),
                                sleepTransition.StateJson,
                                sleepTransition.LoopsJson,
                                sleepTransition.StagedJson,
                                cancellationToken))
                        {
                            grant.CompletedInline = true;
                            this.dispatcher.RecordInlineDispatcherCompletion(grant.DirectSingleSlotRunToken, fromDispatcherWorker);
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
                    this.dispatcher.RecordDirectSingleCompletion(directRunToken);
                    grant.CompletedInline = true;
                }

                await this.LeaveLanesAsync(grant, currentGrant, currentLease, fromDispatcherWorker);
                return new AllocationOutcome(
                    stepOutcome.Outcome.Kind,
                    ResultReference: resultText,
                    Reason: stepOutcome.Outcome.Reason);
            }
        }
        finally
        {
            if (openSession is not null)
            {
                await openSession.DisposeAsync();
            }
        }
    }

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

    private ActivatedJobExecutable GetOrCreateActivatedExecutable(string jobName, int jobVersion, string graphDigest) =>
        this.activatedExecutables.GetOrAdd(
            (jobName, jobVersion, graphDigest),
            static k => new ActivatedJobExecutable(
                new VersionedKey(k.JobName, k.JobVersion),
                k.JobName,
                k.GraphDigest,
                k.GraphDigest,
                k.GraphDigest,
                k.GraphDigest));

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
    private async ValueTask LeaveLanesAsync(
        AllocatedWorkGrant rootGrant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        bool fromDispatcherWorker)
    {
        if (currentGrant.KernelLease &&
            await this.kernel.ReleaseKernelSlotAsync(currentGrant.Tenant, currentGrant.WorkId, currentLease.LeaseId))
        {
            rootGrant.CompletedInline = true;
            this.dispatcher.RecordInlineDispatcherCompletion(rootGrant.DirectSingleSlotRunToken, fromDispatcherWorker);
        }
    }

    internal async ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadServerInspectedRunsAsync(
        string? tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken)
    {
        var runs = new List<WorkflowInspectedRun>();
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            WITH open_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text
                                 FROM bifrost_server.workflow_checkpoint AS cp
                                 WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL), '[]') AS visited_json,
                       wr.started_at, wr.updated_at
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.workflow_name = $1 AND wr.workflow_version = $2
                  AND ($4::text IS NULL OR wr.tenant = $4::text)
                  AND wr.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
            ),
            closed_runs AS (
                SELECT wr.run_id, wr.tenant, wr.scope, wr.generation, wr.status, wr.current_node,
                       COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text
                                 FROM bifrost_server.workflow_checkpoint AS cp
                                 WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL), '[]') AS visited_json,
                       wr.started_at, wr.updated_at
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.workflow_name = $1 AND wr.workflow_version = $2
                  AND ($4::text IS NULL OR wr.tenant = $4::text)
                  AND wr.status NOT IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
                ORDER BY wr.updated_at DESC
                LIMIT GREATEST(0, $3 - (SELECT count(*)::integer FROM open_runs))
            )
            SELECT run_id, tenant, scope, generation, status, current_node, visited_json, started_at, updated_at
            FROM (
                SELECT run_id, tenant, scope, generation, status, current_node, visited_json, started_at, updated_at
                FROM open_runs
                UNION ALL
                SELECT run_id, tenant, scope, generation, status, current_node, visited_json, started_at, updated_at
                FROM closed_runs
            ) AS combined
            ORDER BY (combined.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')) DESC, combined.updated_at DESC
            """,
            connection);
        cmd.Parameters.AddWithValue(workflow.Name);
        cmd.Parameters.AddWithValue(workflow.Version);
        cmd.Parameters.AddWithValue(maxRuns);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            Guid runId = reader.GetGuid(0);
            string runTenant = reader.GetString(1);
            string scope = reader.GetString(2);
            long generation = reader.GetInt64(3);
            var status = Enum.Parse<ServerWorkflowRunStatus>(reader.GetString(4), ignoreCase: true);
            string? currentNode = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
            string visitedJson = reader.GetString(6);
            DateTimeOffset startedAt = await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken);
            DateTimeOffset updatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);

            string[] visited = JsonSerializer.Deserialize<string[]>(visitedJson, WireOptions) ?? [];
            EdgeKind? terminal = status switch
            {
                ServerWorkflowRunStatus.Succeeded => EdgeKind.Success,
                ServerWorkflowRunStatus.Failed or ServerWorkflowRunStatus.Cancelled => EdgeKind.Failure,
                _ => null,
            };

            runs.Add(new WorkflowInspectedRun(
                RunId: runId,
                Workflow: workflow,
                Tenant: runTenant,
                Scope: scope,
                Generation: generation,
                NextNode: currentNode,
                TerminalOutcome: terminal,
                StartedAt: startedAt,
                UpdatedAt: updatedAt,
                VisitedNodes: visited));
        }

        return runs;
    }

    private async Task EnsureGenerationScopesAsync(
        string tenant,
        string[] scopes,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT $1, u.s, 1
            FROM unnest($2::text[]) AS u(s)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Returns whether a staged dispatch deadline is already in the past. The fused handoff grants a
    /// lease at once, so an expired successor takes the ordinary deadline path instead.
    /// </summary>
    private static bool IsStagedDeadlinePassed(StagedDispatchIntentV1 staged, DateTimeOffset now) =>
        DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var deadline) &&
        deadline <= now;

    private static bool IsTerminal(ServerWorkflowRunStatus status) =>
        status is ServerWorkflowRunStatus.Succeeded or ServerWorkflowRunStatus.Failed or ServerWorkflowRunStatus.Cancelled;

    private static bool IsSettledForAttach(ServerWorkflowRunStatus status) =>
        IsTerminal(status) || status == ServerWorkflowRunStatus.ReviewRequired;

    internal static string FormatWorkflowAllocatorScope(string workflowName, int workflowVersion, string scope) =>
        string.Create(CultureInfo.InvariantCulture, $"wf:{workflowName}@{workflowVersion}:{scope}");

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
        return new ServerTransition(this, continuation, validated);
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

    private ValueTask<RegisteredWorkflowBinding> ResolveWorkflowBindingAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string? deploymentOverride,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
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
        CancellationToken cancellationToken)
    {
        if (initialSignal is null)
        {
            var startedSnapshot = await this.kernel.EnqueueNewWorkflowRunCommitAsync(
                tenant,
                new WorkflowKernel.Run(workflowName, workflowVersion, scope, binding.DeploymentId, binding.GraphDigest, 1),
                operationKey,
                new ServerTransition(this, continuation, validatedNext) { AdmissionDeadline = admissionDeadline },
                cancellationToken);
            if (startedSnapshot.Status == ServerWorkflowRunStatus.Waiting &&
                continuation.NextDispatch is null &&
                continuation.SleepDurationMs is null &&
                !string.IsNullOrWhiteSpace(continuation.NextNode))
            {
                await this.EnsureServerWaitCursorRegisteredAsync(
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    binding,
                    generation: 1,
                    revision: startedSnapshot.Revision,
                    continuation.NextNode,
                    cancellationToken);
            }

            return startedSnapshot;
        }

        Guid runId = Guid.CreateVersion7();
        var status = DetermineStatusFromContinuation(continuation);
        string stateJson = JsonSerializer.Serialize(continuation.NextState, WireOptions);
        string loopsJson = JsonSerializer.Serialize(continuation.LoopIterations, WireOptions);
        Guid initialEffectScope = Guid.CreateVersion7();

        bool inserted;
        DateTimeOffset? initialWaitDue = null;
        await using (var connection = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            string allocatorScope = FormatWorkflowAllocatorScope(workflowName, workflowVersion, scope);
            await using (var genCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                VALUES ($1, $2, 1)
                ON CONFLICT (tenant, scope) DO NOTHING
                """,
                connection,
                tx))
            {
                genCmd.Parameters.AddWithValue(tenant);
                genCmd.Parameters.AddWithValue(allocatorScope);
                await genCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var insertCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id,
                    deployment_id, graph_digest, generation, revision, status, current_node,
                    operation_key, started_at, updated_at
                )
                VALUES (
                    $1, $2, $3, $4, $5,
                    $6, $7, 1, 1, $8, $9,
                    $10, clock_timestamp(), clock_timestamp()
                )
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                """,
                connection,
                tx);
            insertCmd.Parameters.AddWithValue(tenant);
            insertCmd.Parameters.AddWithValue(workflowName);
            insertCmd.Parameters.AddWithValue(workflowVersion);
            insertCmd.Parameters.AddWithValue(scope);
            insertCmd.Parameters.AddWithValue(runId);
            insertCmd.Parameters.AddWithValue(binding.DeploymentId);
            insertCmd.Parameters.AddWithValue(binding.GraphDigest);
            insertCmd.Parameters.AddWithValue(status.ToString());
            insertCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)continuation.NextNode ?? DBNull.Value });
            insertCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)operationKey ?? DBNull.Value });
            inserted = await insertCmd.ExecuteNonQueryAsync(cancellationToken) == 1;

            if (inserted)
            {
                string? initialSleepStagedJson = null;
                DateTimeOffset? initialSleepWakeAt = null;
                Guid initialSleepCursorId = Guid.Empty;
                if (continuation.NextDispatch is null &&
                    !string.IsNullOrWhiteSpace(continuation.NextNode) &&
                    continuation.SleepDurationMs is { } initialSleepMs)
                {
                    DateTimeOffset now = this.clock.GetUtcNow();
                    TimeSpan dur = TimeSpan.FromMilliseconds(Math.Max(0, initialSleepMs));
                    initialSleepWakeAt = dur < DateTimeOffset.MaxValue - now ? now + dur : DateTimeOffset.MaxValue;
                    initialSleepCursorId = Guid.CreateVersion7();
                    initialSleepStagedJson = SerializeStoredSleepTicket(initialSleepCursorId, initialSleepWakeAt.Value, dur);
                }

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
                    cancellationToken,
                    rawStagedJsonOverride: initialSleepStagedJson);

                if (initialSleepWakeAt is { } startWakeAt)
                {
                    await UpsertSleepQueueRowInTransactionAsync(
                        tx,
                        this.options.DefaultPool,
                        tenant,
                        workflowName,
                        workflowVersion,
                        scope,
                        initialSleepCursorId,
                        startWakeAt,
                        cancellationToken);
                }
                else if (status == ServerWorkflowRunStatus.Waiting && continuation.NextNode is { } waitNode)
                {
                    initialWaitDue = await this.RegisterServerWaitInTransactionAsync(
                        tx, tenant, workflowName, workflowVersion, scope, binding, 1, 1, waitNode, cancellationToken);
                }
            }

            if (initialSignal is not null)
            {
                await using var sigCmd = new NpgsqlCommand(
                    """
                    INSERT INTO bifrost_server.workflow_signal AS saved
                        (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload, consumed)
                    VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, false)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO UPDATE
                    SET payload = saved.payload
                    WHERE saved.payload = EXCLUDED.payload AND saved.signal_name = EXCLUDED.signal_name
                    """,
                    connection,
                    tx);
                sigCmd.Parameters.AddWithValue(tenant);
                sigCmd.Parameters.AddWithValue(workflowName);
                sigCmd.Parameters.AddWithValue(workflowVersion);
                sigCmd.Parameters.AddWithValue(scope);
                sigCmd.Parameters.AddWithValue(initialSignal.DeduplicationId);
                sigCmd.Parameters.AddWithValue(initialSignal.SignalName);
                sigCmd.Parameters.AddWithValue(ToJsonElement(initialSignal.Payload).GetRawText());
                if (await sigCmd.ExecuteNonQueryAsync(cancellationToken) != 1)
                {
                    throw new InvalidOperationException("The signal delivery identity already exists with a different payload or schema.");
                }
            }

            await tx.CommitAsync(cancellationToken);
        }

        if (initialWaitDue is { } waitDue)
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(waitDue, notifyPeers: true);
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
                cancellationToken);
        }
        else if (inserted && IsSettledForAttach(status))
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }
        else if (inserted && continuation.NextDispatch is null && !string.IsNullOrWhiteSpace(continuation.NextNode) && continuation.SleepDurationMs is { } sigStartSleepMs)
        {
            DateTimeOffset now = this.clock.GetUtcNow();
            TimeSpan dur = TimeSpan.FromMilliseconds(Math.Max(0, sigStartSleepMs));
            DateTimeOffset wakeAt = dur < DateTimeOffset.MaxValue - now ? now + dur : DateTimeOffset.MaxValue;
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(wakeAt, notifyPeers: true);
        }

        return (await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken))!;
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
            await this.QuarantineWorkflowStepLeaseAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                payload.EffectiveGeneration,
                grant.WorkId,
                lease.LeaseId,
                cancellationToken);
            return stepOutcome;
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
                return stepOutcome;
            }

            if (await this.stepExecutor.StepStore.HasUnconfirmedExternalEffectsAsync(
                tenant,
                grant.InvocationId,
                grant.WorkId,
                cancellationToken))
            {
                await this.QuarantineWorkflowStepLeaseAsync(
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    payload.EffectiveGeneration,
                    grant.WorkId,
                    lease.LeaseId,
                    cancellationToken);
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
                await this.MarkWorkflowFailedAsync(
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    payload.EffectiveGeneration,
                    grant.WorkId,
                    lease.LeaseId,
                    cancellationToken);
                return stepOutcome;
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

        return stepOutcome;
    }

    private async Task QuarantineWorkflowStepLeaseAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var quarantineCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = $5,
                revision = revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $6
              AND ((active_work_id = $7 AND lease_id = $8 AND lease_expires_at > clock_timestamp())
                   OR EXISTS (
                       SELECT 1 FROM bifrost_allocation.intent AS ai
                       WHERE ai.tenant = $1 AND ai.work_id = $7 AND ai.lease_id = $8
                         AND ai.outcome_kind IS NULL AND ai.lease_expires_at > clock_timestamp()))
            """,
            conn);
        quarantineCmd.Parameters.AddWithValue(tenant);
        quarantineCmd.Parameters.AddWithValue(workflowName);
        quarantineCmd.Parameters.AddWithValue(workflowVersion);
        quarantineCmd.Parameters.AddWithValue(scope);
        quarantineCmd.Parameters.AddWithValue(ServerWorkflowRunStatus.ReviewRequired.ToString());
        quarantineCmd.Parameters.AddWithValue(expectedGeneration);
        quarantineCmd.Parameters.AddWithValue(requiredWorkId);
        quarantineCmd.Parameters.AddWithValue(requiredLeaseId);
        int rows = await quarantineCmd.ExecuteNonQueryAsync(cancellationToken);
        if (rows > 0)
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }
    }

    private async ValueTask<bool> IsStepLeaseStillActiveAsync(
        string tenant,
        Guid workId,
        Guid leaseId,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1 FROM bifrost_server.workflow_run
                WHERE tenant = $1 AND active_work_id = $2 AND lease_id = $3
                  AND lease_expires_at > clock_timestamp()
                UNION ALL
                SELECT 1
                FROM bifrost_allocation.intent
                WHERE tenant = $1
                  AND work_id = $2
                  AND lease_id = $3
                  AND outcome_kind IS NULL
                  AND lease_expires_at > clock_timestamp()
            )
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workId);
        cmd.Parameters.AddWithValue(leaseId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private async ValueTask<ServerWorkflowSnapshot?> DrainBufferedSignalsAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        SemaphoreSlim drainGate = this.signalDrainLocks[(HashCode.Combine(tenant, workflowName, workflowVersion, scope) & 0x7FFFFFFF) & 63];
        await drainGate.WaitAsync(cancellationToken);
        try
        {
            return await this.DrainBufferedSignalsCoreAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
        }
        finally
        {
            drainGate.Release();
        }
    }

    private async ValueTask<ServerWorkflowSnapshot?> DrainBufferedSignalsCoreAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        int observedRevision = -1;
        long lastTriedSequence = 0;

        while (true)
        {
            var current = await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
            if (current is null || current.Status != ServerWorkflowRunStatus.Waiting)
            {
                return current;
            }

            if (current.Revision != observedRevision)
            {
                observedRevision = current.Revision;
                lastTriedSequence = 0;
            }

            long signalSequence = 0;
            string? dedupId = null;
            string? signalName = null;
            long? awakeableGeneration = null;
            string? loopsJson = null;
            JsonElement signalPayload = default;
            await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
            {
                await using var nextSigCmd = new NpgsqlCommand(
                    """
                    SELECT s.signal_sequence, s.deduplication_id, s.signal_name, s.payload::text, s.awakeable_generation,
                           CASE WHEN r.run_id IS NOT NULL THEN COALESCE(cp.loop_iterations::text, '{}') END
                    FROM bifrost_server.workflow_signal AS s
                    LEFT JOIN bifrost_server.workflow_run AS r
                      ON r.tenant = s.tenant
                     AND r.workflow_name = s.workflow_name
                     AND r.workflow_version = s.workflow_version
                     AND r.scope = s.scope
                     AND r.revision = $5
                    LEFT JOIN LATERAL (
                        SELECT wc.loop_iterations
                        FROM bifrost_server.workflow_checkpoint AS wc
                        WHERE wc.run_id = r.run_id
                        ORDER BY wc.revision DESC
                        LIMIT 1
                    ) AS cp ON r.run_id IS NOT NULL
                    WHERE s.tenant = $1
                      AND s.workflow_name = $2
                      AND s.workflow_version = $3
                      AND s.scope = $4
                      AND NOT s.consumed
                      AND s.signal_sequence > $6
                    ORDER BY s.signal_sequence
                    LIMIT 1
                    """,
                    conn);
                nextSigCmd.Parameters.AddWithValue(tenant);
                nextSigCmd.Parameters.AddWithValue(workflowName);
                nextSigCmd.Parameters.AddWithValue(workflowVersion);
                nextSigCmd.Parameters.AddWithValue(scope);
                nextSigCmd.Parameters.AddWithValue(current.Revision);
                nextSigCmd.Parameters.AddWithValue(lastTriedSequence);

                await using var reader = await nextSigCmd.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken))
                {
                    signalSequence = reader.GetInt64(0);
                    dedupId = reader.GetString(1);
                    signalName = reader.GetString(2);
                    using var doc = JsonDocument.Parse(reader.GetString(3));
                    signalPayload = doc.RootElement.Clone();
                    awakeableGeneration = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetInt64(4);
                    loopsJson = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
                }
            }

            if (dedupId is null || signalName is null)
            {
                return current;
            }

            if (loopsJson is null)
            {
                continue;
            }

            if (awakeableGeneration.HasValue && awakeableGeneration.Value != current.Generation)
            {
                await this.MarkSignalConsumedAsync(tenant, workflowName, workflowVersion, scope, dedupId, cancellationToken);
                continue;
            }

            var committedLoops = JsonSerializer.Deserialize<Dictionary<string, int>>(loopsJson, WireOptions)
                ?? new Dictionary<string, int>(StringComparer.Ordinal);

            var evaluated = await this.remoteBindings.EvaluateItemAsync(
                tenant,
                current.DeploymentId,
                current.GraphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = Guid.CreateVersion7().ToString("N"),
                    EvaluateKind = BindingEvaluateKindV1.SignalDelivered,
                    WorkflowName = workflowName,
                    WorkflowVersion = workflowVersion,
                    CurrentNode = current.CurrentNode,
                    ExpectedRunRevision = current.Revision,
                    CurrentState = current.State,
                    Arguments = [JsonSerializer.SerializeToElement(new { signalName, payload = signalPayload }, WireOptions)],
                    LoopIterations = committedLoops,
                    EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);
            if (!evaluated.Succeeded || evaluated.Continuation is null)
            {
                if (evaluated.ErrorCode is "InvalidSignal" or "RejectedSignal")
                {
                    await this.MarkSignalConsumedAsync(tenant, workflowName, workflowVersion, scope, dedupId, cancellationToken);
                }
                else
                {
                    lastTriedSequence = signalSequence;
                }

                continue;
            }

            bool applied = await this.TryCommitContinuationCasAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                current.DeploymentId,
                current.GraphDigest,
                current.Generation,
                current.Revision,
                evaluated.Continuation,
                cancellationToken,
                consumedSignalDedupId: dedupId);
            if (!applied)
            {
                continue;
            }
        }
    }

    private async Task MarkSignalConsumedAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deduplicationId,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var markCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_signal
            SET consumed = true
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4 AND deduplication_id = $5
            """,
            conn);
        markCmd.Parameters.AddWithValue(tenant);
        markCmd.Parameters.AddWithValue(workflowName);
        markCmd.Parameters.AddWithValue(workflowVersion);
        markCmd.Parameters.AddWithValue(scope);
        markCmd.Parameters.AddWithValue(deduplicationId);
        await markCmd.ExecuteNonQueryAsync(cancellationToken);
    }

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
        string? consumedSignalDedupId = null,
        Guid? requiredWorkId = null,
        Guid? requiredLeaseId = null)
    {
        if (consumedSignalDedupId is null)
        {
            bool hasStagedDispatch = continuation.NextDispatch is not null && continuation.NextNode is not null;
            if (hasStagedDispatch)
            {
                Interlocked.Increment(ref nonFusedStagedCheckpointEpoch);
            }

            try
            {
                var casTransition = this.ValidatedTransition(continuation);
                bool casApplied = await this.kernel.EnqueueContinuationCasCommitAsync(
                    tenant,
                    new WorkflowKernel.Run(workflowName, workflowVersion, scope, deploymentId, graphDigest, expectedGeneration),
                    expectedRevision,
                    casTransition,
                    requiredWorkId,
                    requiredLeaseId,
                    cancellationToken);
                if (casApplied && casTransition.WakeAtUtc is { } casSleepWake)
                {
                    await this.UpsertSleepQueueRowAsync(
                        tenant,
                        workflowName,
                        workflowVersion,
                        scope,
                        expectedGeneration,
                        expectedRevision + 1,
                        casTransition.PreparedInvocationId ?? Guid.CreateVersion7(),
                        casSleepWake,
                        cancellationToken);
                }
                else if (casApplied &&
                         continuation.NextDispatch is null &&
                         continuation.SleepDurationMs is null &&
                         !string.IsNullOrWhiteSpace(continuation.NextNode))
                {
                    var waitBinding = await this.ReadWorkflowBindingAsync(tenant, workflowName, workflowVersion, deploymentId, cancellationToken);
                    await this.EnsureServerWaitCursorRegisteredAsync(
                        tenant,
                        workflowName,
                        workflowVersion,
                        scope,
                        waitBinding,
                        expectedGeneration,
                        expectedRevision + 1,
                        continuation.NextNode,
                        cancellationToken);
                    _ = await this.DrainBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
                }

                return casApplied;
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

        this.ValidateStateEnvelope(continuation.NextState);
        var nextStatus = DetermineStatusFromContinuation(continuation);
        string stateJson = JsonSerializer.Serialize(continuation.NextState, WireOptions);
        string loopsJson = JsonSerializer.Serialize(continuation.LoopIterations, WireOptions);
        Guid nextEffectScope = Guid.CreateVersion7();
        int nextRevision = expectedRevision + 1;

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);

        await using var updateCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET revision = $7,
                status = $8,
                current_node = $9,
                lease_id = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND revision = $6
              AND status IN ('Running', 'Waiting')
              AND ($10::uuid IS NULL OR EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.intent AS ai
                  WHERE ai.tenant = $1
                    AND ai.work_id = $10::uuid
                    AND ai.lease_id = $11::uuid
                    AND ai.outcome_kind IS NULL
                    AND ai.lease_expires_at > clock_timestamp()
              ))
            RETURNING run_id
            """,
            conn,
            tx);
        updateCmd.Parameters.AddWithValue(tenant);
        updateCmd.Parameters.AddWithValue(workflowName);
        updateCmd.Parameters.AddWithValue(workflowVersion);
        updateCmd.Parameters.AddWithValue(scope);
        updateCmd.Parameters.AddWithValue(expectedGeneration);
        updateCmd.Parameters.AddWithValue(expectedRevision);
        updateCmd.Parameters.AddWithValue(nextRevision);
        updateCmd.Parameters.AddWithValue(nextStatus.ToString());
        updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)continuation.NextNode ?? DBNull.Value });
        updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = (object?)requiredWorkId ?? DBNull.Value });
        updateCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = (object?)requiredLeaseId ?? DBNull.Value });

        if (await updateCmd.ExecuteScalarAsync(cancellationToken) is not Guid updatedRunId)
        {
            await tx.RollbackAsync(cancellationToken);
            return false;
        }

        if (consumedSignalDedupId is not null)
        {
            await using var markSig = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_signal
                SET consumed = true
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4 AND deduplication_id = $5
                """,
                conn,
                tx);
            markSig.Parameters.AddWithValue(tenant);
            markSig.Parameters.AddWithValue(workflowName);
            markSig.Parameters.AddWithValue(workflowVersion);
            markSig.Parameters.AddWithValue(scope);
            markSig.Parameters.AddWithValue(consumedSignalDedupId);
            await markSig.ExecuteNonQueryAsync(cancellationToken);

            await using var retire = new NpgsqlCommand(
                """
                WITH retired AS (
                    UPDATE bifrost_server.workflow_signal_cursor
                    SET status = 'Consumed', delivery_id = $7, resolved_at = clock_timestamp()
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND revision = $6 AND status = 'Pending'
                    RETURNING cursor_id
                )
                DELETE FROM bifrost_server.workflow_queue
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                  AND invocation_id IN (SELECT cursor_id FROM retired)
                """,
                conn,
                tx);
            retire.Parameters.AddWithValue(tenant);
            retire.Parameters.AddWithValue(workflowName);
            retire.Parameters.AddWithValue(workflowVersion);
            retire.Parameters.AddWithValue(scope);
            retire.Parameters.AddWithValue(expectedGeneration);
            retire.Parameters.AddWithValue(expectedRevision);
            retire.Parameters.AddWithValue(consumedSignalDedupId);
            await retire.ExecuteNonQueryAsync(cancellationToken);
        }

        string? signalSleepStagedJson = null;
        DateTimeOffset? signalSleepWakeAt = null;
        Guid signalSleepCursorId = Guid.Empty;
        if (continuation.NextDispatch is null &&
            !string.IsNullOrWhiteSpace(continuation.NextNode) &&
            continuation.SleepDurationMs is { } signalSleepMs)
        {
            DateTimeOffset now = this.clock.GetUtcNow();
            TimeSpan dur = TimeSpan.FromMilliseconds(Math.Max(0, signalSleepMs));
            signalSleepWakeAt = dur < DateTimeOffset.MaxValue - now ? now + dur : DateTimeOffset.MaxValue;
            signalSleepCursorId = Guid.CreateVersion7();
            signalSleepStagedJson = SerializeStoredSleepTicket(signalSleepCursorId, signalSleepWakeAt.Value, dur);
        }

        await RecordCheckpointAsync(
            tx,
            updatedRunId,
            expectedGeneration,
            nextRevision,
            continuation.NextNode,
            continuation.NextNode is not null ? nextEffectScope.ToString("N") : null,
            stateJson,
            loopsJson,
            continuation.NextDispatch,
            cancellationToken,
            rawStagedJsonOverride: signalSleepStagedJson);

        if (signalSleepWakeAt is { } sigWakeAt)
        {
            await UpsertSleepQueueRowInTransactionAsync(
                tx,
                this.options.DefaultPool,
                tenant,
                workflowName,
                workflowVersion,
                scope,
                signalSleepCursorId,
                sigWakeAt,
                cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);

        if (continuation.NextDispatch is { } nextDispatch && continuation.NextNode is not null)
        {
            await this.EnqueueWorkflowDispatchAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                deploymentId,
                graphDigest,
                expectedGeneration,
                nextRevision,
                continuation.NextNode,
                nextEffectScope.ToString("N"),
                continuation.NextState,
                continuation.LoopIterations,
                nextDispatch,
                cancellationToken);
        }
        else if (IsSettledForAttach(nextStatus))
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }
        else if (signalSleepWakeAt is { } scheduledWakeAt)
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(scheduledWakeAt, notifyPeers: true);
        }
        else if (nextStatus == ServerWorkflowRunStatus.Waiting && consumedSignalDedupId is null)
        {
            if (!string.IsNullOrWhiteSpace(continuation.NextNode))
            {
                var waitBinding = await this.ReadWorkflowBindingAsync(tenant, workflowName, workflowVersion, deploymentId, cancellationToken);
                await this.EnsureServerWaitCursorRegisteredAsync(
                    tenant,
                    workflowName,
                    workflowVersion,
                    scope,
                    waitBinding,
                    expectedGeneration,
                    nextRevision,
                    continuation.NextNode,
                    cancellationToken);
            }

            _ = await this.DrainBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
        }
        else if (nextStatus == ServerWorkflowRunStatus.Waiting && consumedSignalDedupId is not null && !string.IsNullOrWhiteSpace(continuation.NextNode))
        {
            var waitBinding = await this.ReadWorkflowBindingAsync(tenant, workflowName, workflowVersion, deploymentId, cancellationToken);
            await this.EnsureServerWaitCursorRegisteredAsync(
                tenant,
                workflowName,
                workflowVersion,
                scope,
                waitBinding,
                expectedGeneration,
                nextRevision,
                continuation.NextNode,
                cancellationToken);
        }

        return true;
    }

    private async Task MarkWorkflowFailedAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        Guid requiredWorkId,
        Guid requiredLeaseId,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = 'Failed',
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                revision = revision + 1,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
              AND generation = $5
              AND ((active_work_id = $6 AND lease_id = $7 AND lease_expires_at > clock_timestamp())
                   OR EXISTS (
                       SELECT 1 FROM bifrost_allocation.intent AS ai
                       WHERE ai.tenant = $1 AND ai.work_id = $6 AND ai.lease_id = $7
                         AND ai.outcome_kind IS NULL AND ai.lease_expires_at > clock_timestamp()))
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(expectedGeneration);
        cmd.Parameters.AddWithValue(requiredWorkId);
        cmd.Parameters.AddWithValue(requiredLeaseId);
        int rows = await cmd.ExecuteNonQueryAsync(cancellationToken);
        if (rows > 0)
        {
            this.PulseAttachWaiters(tenant, workflowName, workflowVersion, scope);
        }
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
        CancellationToken cancellationToken,
        string? rawStagedJsonOverride = null)
    {
        if (stagedDispatch is not null)
        {
            Interlocked.Increment(ref nonFusedStagedCheckpointEpoch);
        }

        string? stagedJson = rawStagedJsonOverride ?? (stagedDispatch is not null
            ? JsonSerializer.Serialize(stagedDispatch, WireOptions)
            : null);
        await using var cmd = new NpgsqlCommand(
            """
            WITH upserted AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
                VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb)
                ON CONFLICT (run_id, revision) DO UPDATE
                SET generation = EXCLUDED.generation,
                    node_key = EXCLUDED.node_key,
                    effect_scope = EXCLUDED.effect_scope,
                    state_envelope = EXCLUDED.state_envelope,
                    loop_iterations = EXCLUDED.loop_iterations,
                    staged_dispatch = EXCLUDED.staged_dispatch
                RETURNING (staged_dispatch IS NOT NULL) AS has_staged
            )
            SELECT CASE WHEN u.has_staged THEN pg_notify('bifrost_pool_wake', 'bifrost_unadmitted_checkpoint') END
            FROM upserted AS u
            """,
            tx.Connection,
            tx);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue(revision);
        cmd.Parameters.AddWithValue(generation);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)nodeKey ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)effectScope ?? DBNull.Value });
        cmd.Parameters.AddWithValue(stateJson);
        cmd.Parameters.AddWithValue(loopsJson);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)stagedJson ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(cancellationToken);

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
        bool hydratePriorMemos = false)
    {
        Guid invocationId = Guid.CreateVersion7();
        DateTimeOffset deadline = DateTimeOffset.TryParse(staged.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline)
            ? parsedDeadline
            : DateTimeOffset.UtcNow.AddHours(1);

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
            intentScope: scope);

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
            Pool: this.options.DefaultPool,
            OperationKey: allocatorOperationKey,
            Payload: JsonSerializer.Serialize(grantPayload, WireOptions),
            Deadline: deadline)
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
            await this.dispatcher.StartAndClaimAsync([allocation], this.pendingLimits, cancellationToken);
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
        if (!this.residentPayloadsByInvocation.TryAdd(invocationId, hydratedPayload))
        {
            this.residentPayloadsByInvocation[invocationId] = hydratedPayload;
            return;
        }

        Interlocked.Increment(ref this.residentPayloadCount);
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
        if (this.residentPayloadsByInvocation.TryRemove(invocationId, out hydratedPayload))
        {
            Interlocked.Decrement(ref this.residentPayloadCount);
            return true;
        }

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
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            kernelLease
                ? """
                  SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                         COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'), r.staged_dispatch::text,
                         r.scope, r.workflow_name, r.workflow_version
                  FROM bifrost_server.workflow_slot AS s
                  JOIN bifrost_server.workflow_run AS r
                    ON r.tenant = s.tenant
                   AND r.workflow_name = s.workflow_name
                   AND r.workflow_version = s.workflow_version
                   AND r.scope = s.scope
                  LEFT JOIN LATERAL (
                      SELECT wc.state_envelope, wc.loop_iterations
                      FROM bifrost_server.workflow_checkpoint AS wc
                      WHERE wc.run_id = r.run_id
                      ORDER BY wc.revision DESC
                      LIMIT 1
                  ) AS cp ON TRUE
                  WHERE s.tenant = $1
                    AND s.work_id = $2
                    AND r.status = 'Running'
                  """
                : lookupByIntent
                    ? """
                      SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                             COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                             COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text),
                             r.scope, r.workflow_name, r.workflow_version
                      FROM bifrost_allocation.intent AS i
                      JOIN bifrost_server.workflow_run AS r
                        ON r.tenant = i.tenant
                       AND ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) = i.scope
                       AND r.generation = i.generation
                      LEFT JOIN LATERAL (
                          SELECT wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
                          FROM bifrost_server.workflow_checkpoint AS wc
                          WHERE wc.run_id = r.run_id
                          ORDER BY wc.revision DESC
                          LIMIT 1
                      ) AS cp ON TRUE
                      WHERE i.tenant = $1
                        AND i.work_id = $2
                        AND r.status = 'Running'
                      """
                    : """
                      SELECT r.deployment_id, r.graph_digest, r.generation, r.revision, r.current_node, r.current_effect_scope,
                             COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                             COALESCE(r.staged_dispatch::text, cp.staged_dispatch::text),
                             r.scope, r.workflow_name, r.workflow_version
                      FROM bifrost_server.workflow_run AS r
                      LEFT JOIN LATERAL (
                          SELECT wc.state_envelope, wc.loop_iterations, wc.staged_dispatch
                          FROM bifrost_server.workflow_checkpoint AS wc
                          WHERE wc.run_id = r.run_id
                          ORDER BY wc.revision DESC
                          LIMIT 1
                      ) AS cp ON TRUE
                      WHERE r.tenant = $1
                        AND r.workflow_name = $2
                        AND r.workflow_version = $3
                        AND r.scope = $4
                        AND r.status = 'Running'
                      """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        if (kernelLease || lookupByIntent)
        {
            cmd.Parameters.AddWithValue(workId);
        }
        else
        {
            cmd.Parameters.AddWithValue(stub!.WorkflowName!);
            cmd.Parameters.AddWithValue(stub.EffectiveWorkflowVersion);
            cmd.Parameters.AddWithValue(stub.WorkflowScope!);
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        string deploymentId = reader.GetString(0);
        string graphDigest = reader.GetString(1);
        long generation = reader.GetInt64(2);
        int revision = reader.GetInt32(3);
        if (await reader.IsDBNullAsync(4, cancellationToken) || await reader.IsDBNullAsync(8, cancellationToken))
        {
            return null;
        }

        string currentNode = reader.GetString(4);
        string effectScope = await reader.IsDBNullAsync(5, cancellationToken) ? invocationId.ToString("N") : reader.GetString(5);
        var state = DeserializeStoredStateEnvelope(reader.GetString(6));
        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(reader.GetString(7), WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var staged = DeserializeStoredStagedDispatch(reader.GetString(8));
        string resolvedScope = reader.GetString(9);
        string resolvedWfName = reader.GetString(10);
        int resolvedWfVer = reader.GetInt32(11);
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

    internal static string SerializeStoredSleepTicket(Guid cursorId, DateTimeOffset wakeAtUtc, TimeSpan duration) =>
        JsonSerializer.Serialize(
            new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["c"] = cursorId.ToString("D", CultureInfo.InvariantCulture),
                ["w"] = wakeAtUtc.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                ["d"] = duration.ToString("c", CultureInfo.InvariantCulture),
            },
            WireOptions);

    internal static bool TryParseStoredSleepTicket(string? json, out Guid cursorId, out DateTimeOffset wakeAtUtc)
    {
        cursorId = Guid.Empty;
        wakeAtUtc = default;
        if (string.IsNullOrWhiteSpace(json))
        {
            return false;
        }

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        if (root.ValueKind != JsonValueKind.Object ||
            !root.TryGetProperty("w", out var wProp) ||
            wProp.ValueKind != JsonValueKind.String ||
            !DateTimeOffset.TryParse(wProp.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out wakeAtUtc))
        {
            return false;
        }

        if (root.TryGetProperty("c", out var cProp) &&
            cProp.ValueKind == JsonValueKind.String &&
            Guid.TryParse(cProp.GetString(), out var parsedCursor))
        {
            cursorId = parsedCursor;
        }
        else
        {
            cursorId = Guid.CreateVersion7();
        }

        return true;
    }

    internal static async Task UpsertSleepQueueRowInTransactionAsync(
        NpgsqlTransaction tx,
        string pool,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid cursorId,
        DateTimeOffset wakeAtUtc,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), $7, 2)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = EXCLUDED.not_before,
                queue_kind = 2
            """,
            tx.Connection,
            tx);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(cursorId);
        cmd.Parameters.AddWithValue(wakeAtUtc);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task UpsertSleepQueueRowAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long expectedGeneration,
        int expectedRevision,
        Guid cursorId,
        DateTimeOffset wakeAtUtc,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT $1, $2, $3, $4, $5, $8, clock_timestamp(), $9, 2
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $2
              AND wr.workflow_name = $3
              AND wr.workflow_version = $4
              AND wr.scope = $5
              AND wr.generation = $6
              AND wr.revision = $7
              AND wr.status = 'Waiting'
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = EXCLUDED.not_before,
                queue_kind = 2
            """,
            conn);
        cmd.Parameters.AddWithValue(this.options.DefaultPool);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(expectedGeneration);
        cmd.Parameters.AddWithValue(expectedRevision);
        cmd.Parameters.AddWithValue(cursorId);
        cmd.Parameters.AddWithValue(wakeAtUtc);
        if (await cmd.ExecuteNonQueryAsync(cancellationToken) > 0)
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(wakeAtUtc, notifyPeers: true);
        }
    }

    private static string ComputePayloadSha256Hex(string payloadJson)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(Encoding.UTF8.GetBytes(payloadJson), hash);
        return Convert.ToHexStringLower(hash);
    }

    internal async Task EnsureServerWaitCursorRegisteredAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string deploymentId,
        long generation,
        int revision,
        string nodeKey,
        CancellationToken cancellationToken)
    {
        var binding = await this.ReadWorkflowBindingAsync(tenant, workflowName, workflowVersion, deploymentId, cancellationToken);
        await this.EnsureServerWaitCursorRegisteredAsync(
            tenant,
            workflowName,
            workflowVersion,
            scope,
            binding,
            generation,
            revision,
            nodeKey,
            cancellationToken);
    }

    private async Task EnsureServerWaitCursorRegisteredAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        RegisteredWorkflowBinding binding,
        long generation,
        int revision,
        string nodeKey,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var due = await this.RegisterServerWaitInTransactionAsync(
            tx, tenant, workflowName, workflowVersion, scope, binding, generation, revision, nodeKey, cancellationToken);
        await tx.CommitAsync(cancellationToken);
        if (due is { } wake)
        {
            this.kernel.RecordTimedWaitParked();
            this.ArmLocalWakeTimer(wake, notifyPeers: true);
        }
    }

    private async Task<DateTimeOffset?> RegisterServerWaitInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        RegisteredWorkflowBinding binding,
        long generation,
        int revision,
        string nodeKey,
        CancellationToken cancellationToken)
    {
        if (binding.Table is null || !binding.Table.Nodes.TryGetValue(nodeKey, out var nodeDef))
        {
            return null;
        }

        var conn = tx.Connection!;
        await using var acknowledge = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET wait_recovery_due = NULL
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
              AND generation = $5 AND revision = $6 AND current_node = $7 AND status = 'Waiting'
              AND wait_recovery_due IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM bifrost_server.workflow_approval
                  WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                    AND generation = $5 AND revision = $6 AND status IN ('Approved', 'Rejected'))
            """,
            conn,
            tx);
        acknowledge.Parameters.AddWithValue(tenant);
        acknowledge.Parameters.AddWithValue(workflowName);
        acknowledge.Parameters.AddWithValue(workflowVersion);
        acknowledge.Parameters.AddWithValue(scope);
        acknowledge.Parameters.AddWithValue(generation);
        acknowledge.Parameters.AddWithValue(revision);
        acknowledge.Parameters.AddWithValue(nodeKey);
        if (await acknowledge.ExecuteNonQueryAsync(cancellationToken) == 0)
        {
            return null;
        }

        DateTimeOffset now = this.clock.GetUtcNow();
        if (nodeDef.Kind == Bifrost.Services.NodeKind.Approval)
        {
            Guid approvalId = Guid.CreateVersion7();
            DateTimeOffset? timeoutAt = nodeDef.Timeout is { } appTimeout
                ? (appTimeout < DateTimeOffset.MaxValue - now ? now + appTimeout : DateTimeOffset.MaxValue)
                : null;
            Guid? wakeToken = timeoutAt.HasValue ? Guid.CreateVersion7() : null;

            await using var appCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_approval
                    (approval_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                     node_key, required_grant, prompt, status, wake_token, opened_at, timeout_at)
                SELECT $1, '', $2, $3, $4, $5, $6, $7, $8, $9, NULL, 'Pending', $10, clock_timestamp(), $11
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = $2
                  AND wr.workflow_name = $3
                  AND wr.workflow_version = $4
                  AND wr.scope = $5
                  AND wr.generation = $6
                  AND wr.revision = $7
                  AND wr.status = 'Waiting'
                ON CONFLICT (tenant, workflow_name, workflow_version, scope, generation, revision) DO NOTHING
                """,
                conn,
                tx);
            appCmd.Parameters.AddWithValue(approvalId);
            appCmd.Parameters.AddWithValue(tenant);
            appCmd.Parameters.AddWithValue(workflowName);
            appCmd.Parameters.AddWithValue(workflowVersion);
            appCmd.Parameters.AddWithValue(scope);
            appCmd.Parameters.AddWithValue(generation);
            appCmd.Parameters.AddWithValue(revision);
            appCmd.Parameters.AddWithValue(nodeKey);
            appCmd.Parameters.AddWithValue(nodeDef.ApprovalGrant ?? string.Empty);
            appCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = wakeToken is { } w ? w : DBNull.Value });
            appCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = timeoutAt is { } d ? d : DBNull.Value });
            bool inserted = await appCmd.ExecuteNonQueryAsync(cancellationToken) > 0;
            if (inserted && timeoutAt is { } dueAt)
            {
                await using var qCmd = new NpgsqlCommand(
                    """
                    INSERT INTO bifrost_server.workflow_queue
                        (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                    VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), $7, 5)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                    SET pool = EXCLUDED.pool,
                        invocation_id = EXCLUDED.invocation_id,
                        queued_at = EXCLUDED.queued_at,
                        not_before = EXCLUDED.not_before,
                        queue_kind = 5
                    """,
                    conn,
                    tx);
                qCmd.Parameters.AddWithValue(this.options.DefaultPool);
                qCmd.Parameters.AddWithValue(tenant);
                qCmd.Parameters.AddWithValue(workflowName);
                qCmd.Parameters.AddWithValue(workflowVersion);
                qCmd.Parameters.AddWithValue(scope);
                qCmd.Parameters.AddWithValue(approvalId);
                qCmd.Parameters.AddWithValue(dueAt);
                await qCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            return inserted ? timeoutAt : null;
        }
        else if (nodeDef.Kind == Bifrost.Services.NodeKind.Signal && nodeDef.Signal is { } sigDef && nodeDef.Timeout is { } sigTimeout)
        {
            Guid cursorId = Guid.CreateVersion7();
            DateTimeOffset dueAt = sigTimeout < DateTimeOffset.MaxValue - now ? now + sigTimeout : DateTimeOffset.MaxValue;
            Guid wakeToken = Guid.CreateVersion7();

            await using var existsCmd = new NpgsqlCommand(
                """
                SELECT EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_signal_cursor
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND revision = $6
                )
                """,
                conn,
                tx);
            existsCmd.Parameters.AddWithValue(tenant);
            existsCmd.Parameters.AddWithValue(workflowName);
            existsCmd.Parameters.AddWithValue(workflowVersion);
            existsCmd.Parameters.AddWithValue(scope);
            existsCmd.Parameters.AddWithValue(generation);
            existsCmd.Parameters.AddWithValue(revision);
            bool alreadyExists = await existsCmd.ExecuteScalarAsync(cancellationToken) is true;
            if (!alreadyExists)
            {
                await using var sigCurCmd = new NpgsqlCommand(
                    """
                    INSERT INTO bifrost_server.workflow_signal_cursor
                        (cursor_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                         node_key, signal_name, payload_schema, opened_at, timeout_at, wake_token, status)
                    SELECT $1, '', $2, $3, $4, $5, $6, $7, $8, $9, $10, clock_timestamp(), $11, $12, 'Pending'
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = $2 AND wr.workflow_name = $3 AND wr.workflow_version = $4 AND wr.scope = $5
                      AND wr.generation = $6 AND wr.revision = $7 AND wr.status = 'Waiting'
                    """,
                    conn,
                    tx);
                sigCurCmd.Parameters.AddWithValue(cursorId);
                sigCurCmd.Parameters.AddWithValue(tenant);
                sigCurCmd.Parameters.AddWithValue(workflowName);
                sigCurCmd.Parameters.AddWithValue(workflowVersion);
                sigCurCmd.Parameters.AddWithValue(scope);
                sigCurCmd.Parameters.AddWithValue(generation);
                sigCurCmd.Parameters.AddWithValue(revision);
                sigCurCmd.Parameters.AddWithValue(nodeKey);
                sigCurCmd.Parameters.AddWithValue(sigDef.SignalName);
                sigCurCmd.Parameters.AddWithValue(sigDef.PayloadSchema);
                sigCurCmd.Parameters.AddWithValue(dueAt);
                sigCurCmd.Parameters.AddWithValue(wakeToken);
                if (await sigCurCmd.ExecuteNonQueryAsync(cancellationToken) > 0)
                {
                    await using var qCmd = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_server.workflow_queue
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                        VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), $7, 4)
                        ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                        SET pool = EXCLUDED.pool,
                            invocation_id = EXCLUDED.invocation_id,
                            queued_at = EXCLUDED.queued_at,
                            not_before = EXCLUDED.not_before,
                            queue_kind = 4
                        """,
                        conn,
                        tx);
                    qCmd.Parameters.AddWithValue(this.options.DefaultPool);
                    qCmd.Parameters.AddWithValue(tenant);
                    qCmd.Parameters.AddWithValue(workflowName);
                    qCmd.Parameters.AddWithValue(workflowVersion);
                    qCmd.Parameters.AddWithValue(scope);
                    qCmd.Parameters.AddWithValue(cursorId);
                    qCmd.Parameters.AddWithValue(dueAt);
                    await qCmd.ExecuteNonQueryAsync(cancellationToken);
                    return dueAt;
                }
            }
        }

        return null;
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

        string outcomeText = approved ? "Approved" : "Rejected";
        string? tenant = null;
        string? wfName = null;
        int wfVer = 0;
        string? scope = null;
        long generation = 0;
        Guid runId = Guid.Empty;

        await using (var probeConn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var probeCmd = new NpgsqlCommand(
                """
                SELECT wa.tenant, wa.workflow_name, wa.workflow_version, wa.scope, wa.generation, wr.run_id
                FROM bifrost_server.workflow_approval AS wa
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = wa.tenant
                 AND wr.workflow_name = wa.workflow_name
                 AND wr.workflow_version = wa.workflow_version
                 AND wr.scope = wa.scope
                WHERE wa.approval_id = $1
                  AND wa.service_schema = ''
                LIMIT 1
                """,
                probeConn);
            probeCmd.Parameters.AddWithValue(approvalId);
            await using var probeReader = await probeCmd.ExecuteReaderAsync(cancellationToken);
            if (!await probeReader.ReadAsync(cancellationToken))
            {
                return null;
            }

            tenant = probeReader.GetString(0);
            wfName = probeReader.GetString(1);
            wfVer = probeReader.GetInt32(2);
            scope = probeReader.GetString(3);
            generation = probeReader.GetInt64(4);
            runId = probeReader.GetGuid(5);
        }

        short statusCode;
        int currentRev;
        string? nodeKey;
        string? stateText;
        string? loopsText;
        string? depId;
        string? graphDigest;
        string? savedStatus;
        Guid? savedDecisionId;
        string? savedActor;
        DateTimeOffset? openedAt;
        DateTimeOffset? decidedAt;

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await using var decCmd = new NpgsqlCommand(
                "SELECT o_status, o_revision, o_node_key, o_state_text, o_loops_text, o_origin_text, o_deployment_id, o_graph_digest, " +
                "o_saved_status, o_saved_decision_id, o_saved_actor, o_opened_at, o_timeout_at, o_saved_wake_token, o_decided_at, o_successor_inv " +
                "FROM bifrost_server.decide_approval_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NULL, false)",
                conn,
                tx);
            decCmd.Parameters.AddWithValue(approvalId);
            decCmd.Parameters.AddWithValue(tenant);
            decCmd.Parameters.AddWithValue(wfName);
            decCmd.Parameters.AddWithValue(wfVer);
            decCmd.Parameters.AddWithValue(scope);
            decCmd.Parameters.AddWithValue(generation);
            decCmd.Parameters.AddWithValue(outcomeText);
            decCmd.Parameters.AddWithValue(decisionId);
            decCmd.Parameters.AddWithValue(actor);
            decCmd.Parameters.Add(new NpgsqlParameter<string[]>
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
                TypedValue = [.. grants],
            });

            await using var reader = await decCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                await tx.RollbackAsync(cancellationToken);
                return null;
            }

            statusCode = reader.GetInt16(0);
            currentRev = reader.GetInt32(1);
            nodeKey = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2);
            stateText = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            loopsText = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
            depId = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
            graphDigest = await reader.IsDBNullAsync(7, cancellationToken) ? null : reader.GetString(7);
            savedStatus = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8);
            savedDecisionId = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
            savedActor = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10);
            openedAt = await reader.IsDBNullAsync(11, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(11, cancellationToken);
            decidedAt = await reader.IsDBNullAsync(14, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(14, cancellationToken);
            await reader.CloseAsync();

            if (statusCode == -2)
            {
                await tx.RollbackAsync(cancellationToken);
                throw new UnauthorizedAccessException("The actor does not have the declared approval grant.");
            }

            if (statusCode == -1)
            {
                await tx.RollbackAsync(cancellationToken);
                throw new InvalidOperationException("The approval decision identity already has different evidence.");
            }

            if (statusCode is 0 or 3)
            {
                await tx.RollbackAsync(cancellationToken);
                return null;
            }

            if (statusCode == 1)
            {
                await using var pending = new NpgsqlCommand(
                    """
                    UPDATE bifrost_server.workflow_run SET wait_recovery_due = clock_timestamp()
                    WHERE run_id = $1 AND generation = $2 AND revision = $3 AND status = 'Waiting'
                    """,
                    conn,
                    tx);
                pending.Parameters.AddWithValue(runId);
                pending.Parameters.AddWithValue(generation);
                pending.Parameters.AddWithValue(currentRev);
                await pending.ExecuteNonQueryAsync(cancellationToken);
            }

            await tx.CommitAsync(cancellationToken);
        }

        if (statusCode is 1 or 2 && stateText is not null && depId is not null && graphDigest is not null && nodeKey is not null)
        {
            await this.ContinueSavedApprovalAsync(
                tenant, wfName, wfVer, scope, depId, graphDigest, generation, currentRev, nodeKey,
                stateText, loopsText, outcomeText, actor, decisionId, cancellationToken);
        }

        return new WorkflowInspectedApproval(
            CursorId: approvalId,
            RunId: runId,
            Workflow: new Bifrost.Services.VersionedKey(wfName, wfVer),
            NodeKey: nodeKey ?? string.Empty,
            Tenant: tenant,
            Scope: scope,
            Generation: generation,
            OpenedAt: openedAt ?? DateTimeOffset.UtcNow,
            Status: savedStatus ?? outcomeText,
            DecisionId: savedDecisionId ?? decisionId,
            Actor: savedActor ?? actor,
            DecidedAt: decidedAt);
    }

    private async Task ContinueSavedApprovalAsync(
        string tenant,
        string wfName,
        int wfVer,
        string scope,
        string depId,
        string graphDigest,
        long generation,
        int currentRev,
        string nodeKey,
        string stateText,
        string? loopsText,
        string outcomeText,
        string actor,
        Guid decisionId,
        CancellationToken cancellationToken)
    {
        var currentState = DeserializeStoredStateEnvelope(stateText);
        if (currentState is not null)
        {
            var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(loopsText ?? "{}", WireOptions)
                ?? new Dictionary<string, int>(StringComparer.Ordinal);
            var evaluated = await this.remoteBindings.EvaluateItemAsync(
                tenant,
                depId,
                graphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = Guid.CreateVersion7().ToString("N"),
                    EvaluateKind = BindingEvaluateKindV1.ApprovalDecided,
                    WorkflowName = wfName,
                    WorkflowVersion = wfVer,
                    CurrentNode = nodeKey,
                    ExpectedRunRevision = currentRev,
                    CurrentState = currentState,
                    Arguments = [JsonSerializer.SerializeToElement(new { outcome = outcomeText, actor, decisionId = decisionId.ToString("N") }, WireOptions)],
                    LoopIterations = loops,
                    EvaluatedAtUtc = this.clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);
            if (evaluated.Succeeded && evaluated.Continuation is not null)
            {
                _ = await this.TryCommitContinuationCasAsync(
                    tenant,
                    wfName,
                    wfVer,
                    scope,
                    depId,
                    graphDigest,
                    generation,
                    currentRev,
                    evaluated.Continuation,
                    cancellationToken);
            }
        }
    }

    internal void ArmLocalWakeTimer(DateTimeOffset wakeAtUtc, bool notifyPeers)
    {
        if (notifyPeers)
        {
            PostgresWakeNotifier.SharedFor(this.dataSource).ScheduleNotify(this.options.DefaultPool);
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

        _ = Task.Run(() => this.DrainDueTimedWaitsAsync(stopToken), CancellationToken.None);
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

    private sealed record RegisteredWorkflowBinding(
        string DeploymentId,
        string GraphDigest,
        WorkflowTransitionTable? Table);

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
    private const string PoolConfigSql = """
        SELECT p.pool, p.workflow_capacity, p.workflow_tenant_capacity, p.relaxed_stripes
        FROM bifrost_allocation.pool p;
        """;

    // A step with a kernel lease has a slot row and no intent row (#533 DR-10); it counts as active work of its pool.
    private const string PoolSlicesSql = """
        SELECT w.pool, w.tenant, w.fairness_key,
               SUM(w.active)::integer, SUM(w.pending)::integer, SUM(w.completed)::bigint, SUM(w.failed)::bigint
        FROM (
            SELECT
                i.pool,
                i.tenant,
                COALESCE(i.fairness_key, '(unkeyed)') AS fairness_key,
                CASE WHEN i.outcome_kind IS NULL AND i.lease_id IS NOT NULL AND i.lease_expires_at > clock_timestamp() THEN 1 ELSE 0 END AS active,
                CASE WHEN i.outcome_kind IS NULL AND (i.lease_id IS NULL OR i.lease_expires_at <= clock_timestamp()) THEN 1 ELSE 0 END AS pending,
                CASE WHEN i.outcome_kind = 1 THEN 1::bigint ELSE 0::bigint END AS completed,
                CASE WHEN i.outcome_kind IN (2, 4, 5) THEN 1::bigint ELSE 0::bigint END AS failed
            FROM bifrost_allocation.intent i
            WHERE i.pruned_at IS NULL
            UNION ALL
            SELECT s.pool, s.tenant, '(unkeyed)', 1, 0, 0::bigint, 0::bigint
            FROM bifrost_server.workflow_slot s
        ) AS w
        GROUP BY w.pool, w.tenant, w.fairness_key
        ORDER BY w.pool, w.tenant, w.fairness_key;
        """;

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

    public async ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(CancellationToken cancellationToken = default)
    {
        var configs = new Dictionary<string, WorkflowInspectedPoolConfig>(StringComparer.Ordinal);
        var slices = new List<WorkflowInspectedPoolSlice>();

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var cfgCmd = new NpgsqlCommand(PoolConfigSql, conn))
        await using (var reader = await cfgCmd.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                string pool = reader.GetString(0);
                int? cap = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetInt32(1);
                int? tenantCap = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetInt32(2);
                int stripes = reader.GetInt32(3);
                configs[pool] = new WorkflowInspectedPoolConfig(cap, tenantCap, stripes);
            }
        }

        await using (var sliceCmd = new NpgsqlCommand(PoolSlicesSql, conn))
        await using (var reader = await sliceCmd.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                slices.Add(new WorkflowInspectedPoolSlice(
                    PoolKey: reader.GetString(0),
                    Tenant: reader.GetString(1),
                    FairnessKey: reader.GetString(2),
                    Active: reader.GetInt32(3),
                    Pending: reader.GetInt32(4),
                    Completed: reader.GetInt64(5),
                    Failed: reader.GetInt64(6)));
            }
        }

        return new WorkflowInspectedPoolStore(configs, slices);
    }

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

    private async ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsCoreAsync(
        string? tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxApprovals);
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.approval_id, wr.run_id, wa.workflow_name, wa.workflow_version, wa.node_key,
                   wa.tenant, wa.scope, wa.generation, wa.opened_at, wa.status,
                   wa.decision_id, wa.actor, wa.decided_at
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.service_schema = ''
              AND ($1::text IS NULL OR wa.tenant = $1)
              AND ($2::boolean OR wa.status = 'Pending')
            ORDER BY wa.opened_at DESC
            LIMIT $3
            """,
            conn);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
        cmd.Parameters.AddWithValue(includeResolved);
        cmd.Parameters.AddWithValue(maxApprovals);

        var items = new List<WorkflowInspectedApproval>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(await ReadInspectedServerApprovalRowAsync(reader, cancellationToken));
        }

        return items;
    }

    public async ValueTask<WorkflowInspectedApproval?> FindApprovalAsync(
        Guid cursorId,
        CancellationToken cancellationToken = default)
    {
        if (cursorId == Guid.Empty)
        {
            return null;
        }

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.approval_id, wr.run_id, wa.workflow_name, wa.workflow_version, wa.node_key,
                   wa.tenant, wa.scope, wa.generation, wa.opened_at, wa.status,
                   wa.decision_id, wa.actor, wa.decided_at
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.approval_id = $1
              AND wa.service_schema = ''
            LIMIT 1
            """,
            conn);
        cmd.Parameters.AddWithValue(cursorId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? await ReadInspectedServerApprovalRowAsync(reader, cancellationToken)
            : null;
    }

    public ValueTask<WorkflowInspectedApproval?> DecideApprovalAsync(
        Guid cursorId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken = default) =>
        runtime.DecideServerApprovalAsync(cursorId, decisionId, actor, approved, grants, cancellationToken);

    private static async Task<WorkflowInspectedApproval> ReadInspectedServerApprovalRowAsync(
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        Guid cursorId = reader.GetGuid(0);
        Guid runId = reader.GetGuid(1);
        string wfName = reader.GetString(2);
        int wfVer = reader.GetInt32(3);
        string nodeKey = reader.GetString(4);
        string tenant = reader.GetString(5);
        string scope = reader.GetString(6);
        long generation = reader.GetInt64(7);
        DateTimeOffset openedAt = await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);
        string status = reader.GetString(9);
        Guid? decisionId = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetGuid(10);
        string? actor = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetString(11);
        DateTimeOffset? decidedAt = await reader.IsDBNullAsync(12, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(12, cancellationToken);

        return new WorkflowInspectedApproval(
            CursorId: cursorId,
            RunId: runId,
            Workflow: new Bifrost.Services.VersionedKey(wfName, wfVer),
            NodeKey: nodeKey,
            Tenant: tenant,
            Scope: scope,
            Generation: generation,
            OpenedAt: openedAt,
            Status: status,
            DecisionId: decisionId,
            Actor: actor,
            DecidedAt: decidedAt);
    }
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
