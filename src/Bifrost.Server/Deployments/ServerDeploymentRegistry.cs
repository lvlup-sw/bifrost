// =============================================================================
// <copyright file="ServerDeploymentRegistry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using BitFaster.Caching;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Thrown when a deployment registration fails <see cref="ServiceCompiler.CompileJson"/> validation,
/// protocol compatibility negotiation, or <c>IWorkflowStateUpcaster</c> chain preflight.
/// </summary>
public sealed class DeploymentPreflightException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="DeploymentPreflightException"/> class.</summary>
    public DeploymentPreflightException()
        : base("Deployment failed preflight validation.")
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DeploymentPreflightException"/> class.</summary>
    /// <param name="message">The validation diagnostic message.</param>
    public DeploymentPreflightException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DeploymentPreflightException"/> class.</summary>
    /// <param name="message">The validation diagnostic message.</param>
    /// <param name="innerException">The underlying exception.</param>
    public DeploymentPreflightException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Thrown when attempting to mutate an existing immutable deployment ID or start new runs against a draining deployment.
/// </summary>
public sealed class DeploymentConflictException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="DeploymentConflictException"/> class.</summary>
    public DeploymentConflictException()
        : base("Deployment operation conflicted with immutable deployment state.")
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DeploymentConflictException"/> class.</summary>
    /// <param name="message">The conflict description.</param>
    public DeploymentConflictException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="DeploymentConflictException"/> class.</summary>
    /// <param name="message">The conflict description.</param>
    /// <param name="innerException">The underlying exception.</param>
    public DeploymentConflictException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>Request body for <c>POST /bifrost/v1/deployments</c>.</summary>
public sealed record ServerRegisterDeploymentRequest
{
    /// <summary>Gets the HTTP/2 base URI of the Handler SDK worker deployment to discover and register.</summary>
    [JsonPropertyName("baseUri")]
    public required Uri BaseUri { get; init; }

    /// <summary>Gets an optional immutable deployment identifier; defaults to a content-addressed identifier.</summary>
    [JsonPropertyName("deploymentId")]
    public string? DeploymentId { get; init; }

    /// <summary>Gets optional explicit target schema versions keyed by portable state <c>schemaId</c>.</summary>
    [JsonPropertyName("stateSchemaVersions")]
    public IReadOnlyDictionary<string, int>? StateSchemaVersions { get; init; }
}

/// <summary>Status and live drain counters for an immutable deployment registered with <c>Bifrost.Server</c>.</summary>
public sealed record ServerDeploymentStatus
{
    /// <summary>Gets the immutable deployment identifier.</summary>
    [JsonPropertyName("deploymentId")]
    public required string DeploymentId { get; init; }

    /// <summary>Gets the owning tenant identifier.</summary>
    [JsonPropertyName("tenant")]
    public required string Tenant { get; init; }

    /// <summary>Gets the logical deployment name advertised by the worker.</summary>
    [JsonPropertyName("deploymentName")]
    public required string DeploymentName { get; init; }

    /// <summary>Gets the HTTP/2 base URI of the worker deployment.</summary>
    [JsonPropertyName("baseUri")]
    public required Uri BaseUri { get; init; }

    /// <summary>Gets the 64-hex canonical service graph digest.</summary>
    [JsonPropertyName("graphDigest")]
    public required string GraphDigest { get; init; }

    /// <summary>Gets a value indicating whether the deployment is draining and no longer accepts new activations.</summary>
    [JsonPropertyName("draining")]
    public required bool Draining { get; init; }

    /// <summary>Gets the count of non-terminal workflow runs still pinned to this deployment.</summary>
    [JsonPropertyName("activeWorkflowRuns")]
    public required long ActiveWorkflowRuns { get; init; }

    /// <summary>Gets the count of open allocator step or job intents targeting this deployment.</summary>
    [JsonPropertyName("activeLeasedSteps")]
    public required long ActiveLeasedSteps { get; init; }

    /// <summary>Gets a value indicating whether the deployment is draining and all pinned work has settled.</summary>
    [JsonPropertyName("isSafeToRetire")]
    public required bool IsSafeToRetire { get; init; }

    /// <summary>Gets the UTC timestamp when the deployment was registered.</summary>
    [JsonPropertyName("registeredAtUtc")]
    public required DateTimeOffset RegisteredAtUtc { get; init; }

    /// <summary>Gets the UTC timestamp when draining started, if draining.</summary>
    [JsonPropertyName("drainedAtUtc")]
    public DateTimeOffset? DrainedAtUtc { get; init; }

    /// <summary>Gets the state schema versions served by this deployment.</summary>
    [JsonPropertyName("stateSchemaVersions")]
    public required IReadOnlyDictionary<string, int> StateSchemaVersions { get; init; }
}

/// <summary>Why the router found no deployment for a step of a run (DR-11).</summary>
internal enum JobRouteRefusal
{
    /// <summary>The deployment that the run is pinned to does not compile on this host.</summary>
    DeploymentQuarantined,

    /// <summary>No deployment serves the job.</summary>
    NoDeployment,

    /// <summary>Deployments serve the job, but none states the contract that the run pins.</summary>
    ContractMismatch,
}

/// <summary>
/// The deployment that serves one step of a run. A closed type: decide with <see cref="Match{T}"/> (U-19). A route
/// comes only from deployment rows and the pinned contract, never from the default handler address (DR-11, U-15).
/// </summary>
internal abstract class JobRoute
{
    private JobRoute()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <param name="routed">The step goes to the deployment, and the flag is true when it is the deployment of the run.</param>
    /// <param name="unregistered">The run names no stored deployment: the server runs it from its own catalog.</param>
    /// <param name="refused">No deployment can serve the step.</param>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(Func<string, bool, T> routed, Func<T> unregistered, Func<JobRouteRefusal, T> refused);

    /// <summary>The step goes to one deployment. Each stored deployment keeps one instance for each flag, so a warm route allocates nothing.</summary>
    internal sealed class Routed(string deploymentId, bool runDeployment) : JobRoute
    {
        /// <summary>Gets the deployment that serves the step.</summary>
        internal string DeploymentId { get; } = deploymentId;

        /// <summary>Gets a value indicating whether the step routes to the run's own pinned deployment.</summary>
        internal bool IsRunDeployment => runDeployment;

        internal override T Match<T>(Func<string, bool, T> routed, Func<T> unregistered, Func<JobRouteRefusal, T> refused) =>
            routed(this.DeploymentId, runDeployment);
    }

    /// <summary>The run names no stored deployment. The host keeps the routing of its own catalog for it.</summary>
    internal sealed class Unregistered : JobRoute
    {
        /// <summary>The one instance.</summary>
        internal static readonly Unregistered Instance = new();

        private Unregistered()
        {
        }

        internal override T Match<T>(Func<string, bool, T> routed, Func<T> unregistered, Func<JobRouteRefusal, T> refused) =>
            unregistered();
    }

    /// <summary>No deployment can serve the step. The host writes no business outcome for it.</summary>
    internal sealed class Refused : JobRoute
    {
        /// <summary>The refusal for a run whose deployment is quarantined.</summary>
        internal static readonly Refused Quarantined = new(JobRouteRefusal.DeploymentQuarantined);

        /// <summary>The refusal for a job that no deployment serves.</summary>
        internal static readonly Refused NoDeployment = new(JobRouteRefusal.NoDeployment);

        /// <summary>The refusal for a job whose deployments state another contract.</summary>
        internal static readonly Refused ContractMismatch = new(JobRouteRefusal.ContractMismatch);

        private readonly JobRouteRefusal reason;

        private Refused(JobRouteRefusal reason)
        {
            this.reason = reason;
        }

        internal override T Match<T>(Func<string, bool, T> routed, Func<T> unregistered, Func<JobRouteRefusal, T> refused) =>
            refused(this.reason);
    }
}

/// <summary>
/// PostgreSQL-backed registry of immutable Handler SDK deployments (<c>B3</c>), performing HTTP/2 worker discovery,
/// <see cref="ServiceCompiler.CompileJson"/> graph verification, contiguous <c>IWorkflowStateUpcaster</c> chain preflight,
/// activation pinning across rollouts, and active-run drain accounting.
/// </summary>
public sealed class ServerDeploymentRegistry : IDisposable
{
    private const string TenantFingerprintSql =
        "SELECT (count(*)::bigint << 48) # COALESCE(bit_xor(hashtextextended(deployment_id, CASE WHEN draining THEN 1 ELSE 0 END)), 0) FROM bifrost_server.deployment WHERE tenant = $1";
    private const string DeploymentWakePrefix = "deployment:";
    private const string PortableJobsCapability = "portable-jobs.v1";
    private const int NegativeCacheCapacity = 4_096;
    private const int VersionedKeyCacheCapacity = 4_096;
    private static readonly TimeSpan SmallPoolFallbackTtl = TimeSpan.FromMilliseconds(100);
    private static readonly string[] UnfinishedRunStatuses = ["Running", "Waiting", "Paused", "ReviewRequired"];
    private static readonly Action<ILogger, string, string, string, Exception?> QuarantinedLog = LoggerMessage.Define<string, string, string>(
        LogLevel.Warning,
        new EventId(5401, "DeploymentQuarantined"),
        "Stored deployment '{DeploymentId}' of tenant '{Tenant}' does not compile and is quarantined; it serves no start and no step: {Reason}");

    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private readonly NpgsqlDataSource dataSource;
    private readonly ServerHandlerEndpointRegistry endpointRegistry;
    private readonly HttpRemoteContinuationBindings remoteBindings;
    internal FetchHandlerBinding? FetchHandler { get; init; }

    private readonly HttpClient discoveryClient;
    private readonly bool ownsClient;
    private readonly TimeSpan unaryTimeout;

    internal TimeProvider DiscoveryClock { get; init; } = TimeProvider.System;
    private readonly bool canRetainSyncConnection;
    private readonly PostgresWakeNotifier? wakeNotifier;
    private readonly object routingGate = new();
    private readonly Lock refreshGate = new();
    private readonly Dictionary<string, TenantRefreshState> tenantRefreshes = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Tenant, string DeploymentId), CachedDeployment> byId = new();
    private readonly HashSet<(string Tenant, string DeploymentId)> drainedIds = new();
    private readonly HashSet<string> dirtyEndpointTenants = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Tenant, string WorkflowKey), List<string>> workflowDeployments = new();
    private readonly Dictionary<(string Tenant, string JobKey), List<string>> jobDeployments = new();
    private readonly Dictionary<string, long> tenantDbFingerprints = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> tenantLocalEpochs = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TenantCleanSyncState> tenantCleanSync = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> tenantLastSyncedTicks = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Tenant, string DeploymentId), string> quarantined = new();
    private readonly Dictionary<(string Tenant, string Key), long> negativeKeys = new();
    private readonly Dictionary<string, long> tenantSyncGenerations = new(StringComparer.Ordinal);
    private readonly ICache<(string Name, int Version), string> versionedKeys =
        BoundedCache.Lru<(string Name, int Version), string>(VersionedKeyCacheCapacity);
    private readonly AsyncMutex syncConnGate = new();
    private int fingerprintUsers = 1;
    private readonly Lock wakeScopeGate = new();
    private PostgresWakeNotifier.ListenerScope wakeListenerScope;
    private bool wakeScopeAcquired;
    private NpgsqlConnection? retainedSyncConn;
    private NpgsqlCommand? retainedFingerprintCmd;
    private NpgsqlParameter<string>? retainedTenantParam;
    private int disposed;
    private long endpointRebuildCount;
    private long databaseSyncQueryCount;

    private ServerProgramPlanner? fallbackPrograms;

    internal Func<long> TimestampProvider { get; set; } = Stopwatch.GetTimestamp;

    /// <summary>Gets or sets the logger that reports a quarantined deployment. The server registration sets it.</summary>
    internal ILogger Logger { get; set; } = NullLogger.Instance;

    /// <summary>Gets the planner of published format 4 programs, or null when not wired by DI.</summary>
    internal ServerProgramPlanner? Programs { get; init; }

    /// <summary>Gets the optional <see cref="HybridCache"/> for Class D.1 <c>ptr:deploy:</c> post-commit invalidation.</summary>
    internal HybridCache? Cache { get; init; }

    /// <summary>Formats the Class D.1 pointer cache key for a single tenant deployment.</summary>
    internal static string DeploymentPointerKey(string tenant, string deploymentId) =>
        $"ptr:deploy:v1:{tenant.Length}:{tenant}:{deploymentId}";

    /// <summary>Formats the Class D.1 pointer cache key for a tenant deployment catalog.</summary>
    internal static string TenantDeploymentsPointerKey(string tenant) =>
        $"ptr:deploy:v1:{tenant.Length}:{tenant}:catalog";

    /// <summary>Initializes a new instance of the <see cref="ServerDeploymentRegistry"/> class.</summary>
    /// <param name="dataSource">The PostgreSQL data source.</param>
    /// <param name="endpointRegistry">The HTTP/2 endpoint registry.</param>
    /// <param name="remoteBindings">The batched remote binding evaluator.</param>
    /// <param name="discoveryClient">The HTTP/2 client used to query <c>GET /bifrost/v1/discovery</c>.</param>
    /// <param name="unaryTimeout">Optional per-request timeout for <c>/discovery</c> requests (defaults to 30 seconds).</param>
    public ServerDeploymentRegistry(
        NpgsqlDataSource dataSource,
        ServerHandlerEndpointRegistry endpointRegistry,
        HttpRemoteContinuationBindings remoteBindings,
        HttpClient discoveryClient,
        TimeSpan? unaryTimeout = null)
        : this(dataSource, endpointRegistry, remoteBindings, discoveryClient, ownsClient: false, unaryTimeout ?? TimeSpan.FromSeconds(30))
    {
    }

    internal ServerDeploymentRegistry(
        NpgsqlDataSource dataSource,
        ServerHandlerEndpointRegistry endpointRegistry,
        HttpRemoteContinuationBindings remoteBindings,
        HttpClient discoveryClient,
        bool ownsClient,
        TimeSpan unaryTimeout)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(endpointRegistry);
        ArgumentNullException.ThrowIfNull(remoteBindings);
        ArgumentNullException.ThrowIfNull(discoveryClient);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(unaryTimeout, TimeSpan.Zero);

        this.dataSource = dataSource;
        this.endpointRegistry = endpointRegistry;
        this.remoteBindings = remoteBindings;
        this.discoveryClient = discoveryClient;
        this.ownsClient = ownsClient;
        this.unaryTimeout = unaryTimeout;
        this.canRetainSyncConnection = CanRetainSyncConnection(dataSource);
        this.wakeNotifier = this.canRetainSyncConnection ? PostgresWakeNotifier.SharedFor(dataSource) : null;
        this.endpointRegistry.SetTenantSyncCallback(this.SyncTenantFromDatabaseAsync);
    }

    /// <summary>Hydrates all persisted deployments from <c>bifrost_server.deployment</c> on server startup.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when in-memory routing tables match PostgreSQL.</returns>
    public async Task HydrateFromDatabaseAsync(CancellationToken cancellationToken = default)
    {
        await this.EnsureListenerReadyAsync();
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant, deployment_id, deployment_name, base_uri, graph_digest, manifest::text, state_schema_versions::text, draining, registered_at
            FROM bifrost_server.deployment
            ORDER BY registered_at ASC
            """,
            conn);

        HashSet<string>? hydratedTenants = null;
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string tenant = reader.GetString(0);
            string deploymentId = reader.GetString(1);
            string deploymentName = reader.GetString(2);
            Uri baseUri = new(reader.GetString(3), UriKind.Absolute);
            string graphDigest = reader.GetString(4);
            string manifestJson = reader.GetString(5);
            string schemasJson = reader.GetString(6);
            bool draining = reader.GetBoolean(7);
            DateTimeOffset registeredAt = await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);

            this.ActivateStoredOrQuarantine(tenant, deploymentId, deploymentName, baseUri, graphDigest, manifestJson, schemasJson, draining, registeredAt);
            (hydratedTenants ??= new HashSet<string>(StringComparer.Ordinal)).Add(tenant);
        }

        if (hydratedTenants is null)
        {
            return;
        }

        foreach (string hydratedTenant in hydratedTenants)
        {
            this.RebuildTenantActiveJobEndpoints(hydratedTenant);
        }
    }

    /// <summary>
    /// Discovers a Handler SDK worker at <c>GET {BaseUri}/bifrost/v1/discovery</c>, validates its portable service graphs
    /// and state-upcaster chains, and durably registers it as an immutable deployment.
    /// </summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="request">The deployment registration request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The registered deployment status and drain counters.</returns>
    public async ValueTask<ServerDeploymentStatus> RegisterDeploymentAsync(
        string tenant,
        ServerRegisterDeploymentRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.BaseUri);
        if (!request.BaseUri.IsAbsoluteUri)
        {
            throw new DeploymentPreflightException("Deployment BaseUri must be an absolute handler URI.");
        }

        HandlerDiscoveryManifestV1 manifest = await this.FetchDiscoveryManifestAsync(request.BaseUri, cancellationToken);
        ValidateProtocolVersion(manifest);
        FetchHandlerBinding.Validate(this.FetchHandler, tenant, request.BaseUri, manifest);

        var jobContracts = ReadJobContracts(manifest);
        bool hasServices = manifest.ServiceDefinitionsJson is { Count: > 0 };
        if (!hasServices && jobContracts.Count == 0)
        {
            throw new DeploymentPreflightException(
                $"Handler discovery manifest must advertise at least one portable ServiceDefinition JSON document, or state job contracts with the capability '{PortableJobsCapability}'.");
        }

        var compiledServices = CompileAllServices(manifest.ServiceDefinitionsJson ?? [], out string combinedDigest);
        if (!hasServices)
        {
            combinedDigest = DigestOfJobContracts(jobContracts);
        }

        var upcasterMap = ValidateUpcasterGraph(manifest.Upcasters);
        var effectiveSchemas = BuildEffectiveSchemaVersions(compiledServices, manifest.Upcasters, request.StateSchemaVersions);

        string deploymentId = !string.IsNullOrWhiteSpace(request.DeploymentId)
            ? request.DeploymentId.Trim()
            : $"dep-{SanitizeIdSegment(manifest.DeploymentName)}-{combinedDigest[..12]}";
        if (ServerProgramPlanner.IsProgramDeployment(deploymentId))
        {
            throw new DeploymentPreflightException($"A deployment id must not start with '{ServerProgramPlanner.DeploymentPrefix}', which names a published program.");
        }

        string normalizedBaseUri = NormalizeBaseUri(request.BaseUri);
        string manifestJson = JsonSerializer.Serialize(manifest, WireOptions);
        string schemasJson = JsonSerializer.Serialize(effectiveSchemas, WireOptions);
        string activatedName = manifest.DeploymentName;
        HandlerDiscoveryManifestV1 activatedManifest = manifest;
        IReadOnlyList<CompiledService> activatedServices = compiledServices;
        Dictionary<string, int> activatedSchemas = effectiveSchemas;
        DateTimeOffset registeredAt;
        bool draining = false;

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken))
        await using (var tx = await connScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            var conn = connScope.Connection;
            await using (var lockCmd = new NpgsqlCommand(
                "SELECT pg_advisory_xact_lock(hashtext('bifrost_server.deployment'), hashtext($1))",
                conn,
                tx))
            {
                PgParamBuilder.For(lockCmd.Parameters).Text(tenant);
                await lockCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            await ValidateStateCompatibilityAgainstExistingAsync(tx, tenant, effectiveSchemas, upcasterMap, cancellationToken);
            await ValidateJobContractsAgainstTenantAsync(tx, tenant, deploymentId, jobContracts, cancellationToken);

            await using var existingCmd = new NpgsqlCommand(
                """
                SELECT base_uri, graph_digest, draining, registered_at,
                       manifest = $3::jsonb AND state_schema_versions = $4::jsonb,
                       deployment_name, manifest::text, state_schema_versions::text
                FROM bifrost_server.deployment
                WHERE tenant = $1 AND deployment_id = $2
                FOR UPDATE
                """,
                conn,
                tx);
            PgParamBuilder.For(existingCmd.Parameters)
                .Text(tenant)
                .Text(deploymentId)
                .Text(manifestJson)
                .Text(schemasJson);

            if (await ReadDeploymentAsync(existingCmd, cancellationToken) is { } stored)
            {
                string existingUri = stored.BaseUri;
                string existingDigest = stored.Digest;
                draining = stored.Draining;
                if (!string.Equals(existingUri, normalizedBaseUri, StringComparison.Ordinal) ||
                    !string.Equals(existingDigest, combinedDigest, StringComparison.Ordinal))
                {
                    throw new DeploymentConflictException(
                        $"Deployment '{deploymentId}' is immutable and is already bound to '{existingUri}' (digest {existingDigest?[..12]}). Mint a new deployment ID for a new rollout.");
                }

                if (!stored.SameMetadata)
                {
                    throw new DeploymentConflictException(
                        $"Deployment '{deploymentId}' is immutable and already advertises a different manifest or state schema set. Mint a new deployment ID for a new rollout.");
                }

                registeredAt = stored.RegisteredAt;
                RestoreDeployment(effectiveSchemas, stored, ref activatedName, ref activatedManifest, ref activatedServices, ref activatedSchemas);
            }
            else
            {
                await using var insertCmd = new NpgsqlCommand(
                    """
                    WITH inserted AS (
                        INSERT INTO bifrost_server.deployment (
                            tenant, deployment_id, deployment_name, base_uri, protocol_version,
                            graph_digest, manifest, state_schema_versions, draining, registered_at
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, false, clock_timestamp())
                        RETURNING registered_at
                    )
                    SELECT i.registered_at,
                           pg_notify('bifrost_pool_wake', 'deployment:' || $1),
                           pg_notify('bifrost_deployment_changed', $1)
                    FROM inserted AS i
                    """,
                    conn,
                    tx);
                PgParamBuilder.For(insertCmd.Parameters)
                    .Text(tenant)
                    .Text(deploymentId)
                    .Text(manifest.DeploymentName)
                    .Text(normalizedBaseUri)
                    .Text(manifest.ProtocolVersion)
                    .Text(combinedDigest)
                    .Text(manifestJson)
                    .Text(schemasJson);
                await using var insertedReader = await insertCmd.ExecuteReaderAsync(cancellationToken);
                _ = await insertedReader.ReadAsync(cancellationToken);
                registeredAt = await insertedReader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
            }

            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        }

        this.ActivateInMemory(
            tenant,
            deploymentId,
            activatedName,
            new Uri(normalizedBaseUri, UriKind.Absolute),
            combinedDigest,
            activatedManifest,
            activatedServices,
            activatedSchemas,
            draining,
            registeredAt);

        lock (this.routingGate)
        {
            this.tenantLocalEpochs[tenant] = this.GetTenantLocalEpochLocked(tenant) + 1;
            this.tenantDbFingerprints.Remove(tenant);
            this.tenantCleanSync.Remove(tenant);
            this.tenantLastSyncedTicks.Remove(tenant);
        }

        this.wakeNotifier?.PulseLocal(GetDeploymentWakeKey(tenant));
        await this.InvalidateDeploymentPointersAsync(tenant, deploymentId);
        return (await this.GetDeploymentStatusAsync(tenant, deploymentId, cancellationToken))!;

        static async ValueTask<StoredDeployment?> ReadDeploymentAsync(NpgsqlCommand command, CancellationToken token)
        {
            await using var reader = await command.ExecuteReaderAsync(token);
            if (!await reader.ReadAsync(token)) return null;
            return new StoredDeployment(reader.GetString(0), reader.GetString(1), reader.GetBoolean(2),
                await reader.GetFieldValueAsync<DateTimeOffset>(3, token), reader.GetBoolean(4),
                reader.GetString(5), reader.GetString(6), reader.GetString(7));
        }

        static void RestoreDeployment(
            Dictionary<string, int> effectiveSchemas,
            StoredDeployment stored,
            ref string activatedName,
            ref HandlerDiscoveryManifestV1 activatedManifest,
            ref IReadOnlyList<CompiledService> activatedServices,
            ref Dictionary<string, int> activatedSchemas)
        {
            var loadedManifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(stored.ManifestJson, WireOptions);
            if (loadedManifest is null)
            {
                return;
            }

            activatedName = stored.Name;
            activatedManifest = loadedManifest;
            activatedServices = CompileAllServices(loadedManifest.ServiceDefinitionsJson, out _);
            activatedSchemas = JsonSerializer.Deserialize<Dictionary<string, int>>(stored.SchemasJson, WireOptions)
                ?? effectiveSchemas;
        }
    }

    private sealed record StoredDeployment(
        string BaseUri, string Digest, bool Draining, DateTimeOffset RegisteredAt,
        bool SameMetadata, string Name, string ManifestJson, string SchemasJson);

    /// <summary>Marks an immutable deployment as draining so new starts route away while in-flight pinned runs finish.</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="deploymentId">The deployment identifier to drain.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated deployment status, or <see langword="null"/> if not found.</returns>
    public async ValueTask<ServerDeploymentStatus?> MarkDrainingAsync(
        string tenant,
        string deploymentId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken))
        {
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand(
                """
                WITH updated AS (
                    UPDATE bifrost_server.deployment
                    SET draining = true,
                        drained_at = COALESCE(drained_at, clock_timestamp())
                    WHERE tenant = $1 AND deployment_id = $2
                    RETURNING 1
                )
                SELECT count(*)::int,
                       CASE WHEN count(*) > 0 THEN pg_notify('bifrost_pool_wake', 'deployment:' || $1) END,
                       CASE WHEN count(*) > 0 THEN pg_notify('bifrost_deployment_changed', $1) END
                FROM updated
                """,
                conn);
            PgParamBuilder.For(cmd.Parameters)
                .Text(tenant)
                .Text(deploymentId);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            int updated = await reader.ReadAsync(cancellationToken) ? reader.GetInt32(0) : 0;
            if (updated == 0)
            {
                return null;
            }
        }

        lock (this.routingGate)
        {
            this.tenantLocalEpochs[tenant] = this.GetTenantLocalEpochLocked(tenant) + 1;
            this.tenantDbFingerprints.Remove(tenant);
            this.tenantCleanSync.Remove(tenant);
            this.tenantLastSyncedTicks.Remove(tenant);
            this.drainedIds.Add((tenant, deploymentId));
            this.dirtyEndpointTenants.Add(tenant);
            if (this.byId.TryGetValue((tenant, deploymentId), out var cached))
            {
                this.byId[(tenant, deploymentId)] = cached with { Draining = true };
            }
        }

        this.wakeNotifier?.PulseLocal(GetDeploymentWakeKey(tenant));
        await this.InvalidateDeploymentPointersAsync(tenant, deploymentId);

        this.RebuildTenantActiveJobEndpoints(tenant);
        return await this.GetDeploymentStatusAsync(tenant, deploymentId, cancellationToken);
    }

    private async ValueTask InvalidateDeploymentPointersAsync(string tenant, string deploymentId)
    {
        if (this.Cache is not { } cache)
        {
            return;
        }

        await cache.RemoveAsync(DeploymentPointerKey(tenant, deploymentId), CancellationToken.None);
        await cache.RemoveAsync(TenantDeploymentsPointerKey(tenant), CancellationToken.None);
    }

    /// <summary>Reads the status and live PostgreSQL drain counters for <paramref name="deploymentId"/>.</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="deploymentId">The deployment identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The deployment status, or <see langword="null"/> if absent.</returns>
    public async ValueTask<ServerDeploymentStatus?> GetDeploymentStatusAsync(
        string tenant,
        string deploymentId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(deploymentId);

        var list = new List<ServerDeploymentStatus>(1);
        await using (var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken))
        await using (var cmd = new NpgsqlCommand(
            """
            SELECT d.deployment_id,
                   d.deployment_name,
                   d.base_uri,
                   d.graph_digest,
                   d.draining,
                   d.registered_at,
                   d.drained_at,
                   d.state_schema_versions::text,
                   (SELECT COUNT(*)
                    FROM bifrost_server.workflow_run AS r
                    WHERE r.tenant = d.tenant
                      AND r.deployment_id = d.deployment_id
                      AND r.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')),
                   (SELECT COUNT(*)
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = d.tenant
                      AND i.outcome_kind IS NULL
                      AND i.payload IS NOT NULL
                      AND i.payload LIKE '%"deploymentId"%'
                      AND CASE WHEN pg_input_is_valid(i.payload, 'jsonb')
                               THEN i.payload::jsonb ->> 'deploymentId'
                          END = d.deployment_id)
            FROM bifrost_server.deployment AS d
            WHERE d.tenant = $1 AND d.deployment_id = $2
            """,
            connScope.Connection))
        {
            PgParamBuilder.For(cmd.Parameters)
                .Text(tenant)
                .Text(deploymentId);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            list.Add(await ReadDeploymentStatusRowAsync(tenant, reader, cancellationToken));
        }

        await this.CompleteStatusesAsync(tenant, list, cancellationToken);
        return list[0];
    }

    /// <summary>Lists all registered deployments and their live drain counters for <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The authorized tenant.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The ordered list of deployments.</returns>
    public async ValueTask<IReadOnlyList<ServerDeploymentStatus>> ListDeploymentsAsync(
        string tenant,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var list = new List<ServerDeploymentStatus>();

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken))
        await using (var cmd = new NpgsqlCommand(
            """
            SELECT d.deployment_id,
                   d.deployment_name,
                   d.base_uri,
                   d.graph_digest,
                   d.draining,
                   d.registered_at,
                   d.drained_at,
                   d.state_schema_versions::text,
                   (SELECT COUNT(*)
                    FROM bifrost_server.workflow_run AS r
                    WHERE r.tenant = d.tenant
                      AND r.deployment_id = d.deployment_id
                      AND r.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')),
                   (SELECT COUNT(*)
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = d.tenant
                      AND i.outcome_kind IS NULL
                      AND i.payload IS NOT NULL
                      AND i.payload LIKE '%"deploymentId"%'
                      AND CASE WHEN pg_input_is_valid(i.payload, 'jsonb')
                               THEN i.payload::jsonb ->> 'deploymentId'
                          END = d.deployment_id)
            FROM bifrost_server.deployment AS d
            WHERE d.tenant = $1
            ORDER BY d.registered_at DESC
            """,
            connScope.Connection))
        {
            PgParamBuilder.For(cmd.Parameters).Text(tenant);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                list.Add(await ReadDeploymentStatusRowAsync(tenant, reader, cancellationToken));
            }
        }

        await this.CompleteStatusesAsync(tenant, list, cancellationToken);
        return list;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        using var owner = new FingerprintUse(this, releaseOwner: true);
        lock (this.routingGate)
        {
            this.tenantCleanSync.Clear();
            this.tenantLastSyncedTicks.Clear();
        }

        PostgresWakeNotifier.ListenerScope scopeToRelease = default;
        bool hasScopeToRelease = false;
        lock (this.wakeScopeGate)
        {
            if (this.wakeScopeAcquired)
            {
                scopeToRelease = this.wakeListenerScope;
                this.wakeListenerScope = default;
                this.wakeScopeAcquired = false;
                hasScopeToRelease = true;
            }
        }

        if (hasScopeToRelease)
        {
            _ = scopeToRelease.DisposeAsync().AsTask();
        }

        if (this.ownsClient)
        {
            this.discoveryClient.Dispose();
        }

        using var deadline = DeadlineScope.Start(CancellationToken.None, TimeSpan.FromSeconds(2));
        try
        {
            using var drained = this.syncConnGate.AcquireSynchronously(deadline.Token);
        }
        catch (OperationCanceledException error)
        {
            if (deadline.Translate(error) is not TimeoutException) throw;
        }
    }

    internal async ValueTask<(bool Found, string DeploymentId, string GraphDigest, WorkflowTransitionTable? Table)> TryResolveWorkflowForNewStartAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string? deploymentOverride,
        CancellationToken cancellationToken)
    {
        bool synced = false;
        if (this.ShouldSyncTenantFromDatabase() &&
            (!this.IsTenantFreshForCachedResolution(tenant) ||
             !this.HasCachedWorkflowTarget(tenant, workflowName, workflowVersion, deploymentOverride)))
        {
            await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
            synced = true;
        }

        bool found = this.TryResolveWorkflowForNewStart(
            tenant,
            workflowName,
            workflowVersion,
            deploymentOverride,
            out string deploymentId,
            out string graphDigest,
            out var table);
        if (!found && !synced && this.ShouldSyncTenantFromDatabase())
        {
            await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
            found = this.TryResolveWorkflowForNewStart(
                tenant,
                workflowName,
                workflowVersion,
                deploymentOverride,
                out deploymentId,
                out graphDigest,
                out table);
        }

        return (found, deploymentId, graphDigest, table);
    }

    internal async ValueTask<string?> TryResolveJobDeploymentForNewStartAsync(
        string tenant,
        string jobName,
        int jobVersion,
        string? deploymentOverride,
        CancellationToken cancellationToken)
    {
        if (this.ShouldSyncTenantFromDatabase() &&
            (!this.IsTenantFreshForCachedResolution(tenant) ||
             !this.HasCachedJobTarget(tenant, jobName, jobVersion, deploymentOverride)))
        {
            string negativeKey = string.Concat("job\n", this.VersionedKey(jobName, jobVersion), "\n", deploymentOverride);
            if (!this.IsNegativeEntryFresh(tenant, negativeKey))
            {
                await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
                RecordMissIfUnavailable(tenant, jobName, jobVersion, deploymentOverride, negativeKey);
            }
        }

        return this.TryResolveJobDeploymentForNewStart(tenant, jobName, jobVersion, deploymentOverride);

        void RecordMissIfUnavailable(
            string tenant,
            string jobName,
            int jobVersion,
            string? deploymentOverride,
            string negativeKey)
        {
            if (!this.HasCachedJobTarget(tenant, jobName, jobVersion, deploymentOverride))
            {
                this.RecordNegativeEntry(tenant, negativeKey);
            }
        }
    }

    /// <summary>Persist the selected binding with the grant so losing its registry row cannot enable fallback.</summary>
    internal string? FetchDigestFor(string tenant, string? deploymentId)
    {
        if (this.FetchHandler is not { } binding || binding.Tenant != tenant || deploymentId is null) return null;
        lock (this.routingGate)
        {
            return this.byId.TryGetValue((tenant, deploymentId), out var deployment) && binding.Matches(deployment.BaseUri)
                ? binding.Digest
                : null;
        }
    }

    /// <summary>Read the routed deployment's verified contract even while that deployment drains.</summary>
    internal (string RequestSchemaId, string RequestSchemaDigest, string ResultSchemaId, string ResultSchemaDigest)?
        FetchJobContract(string tenant, string deploymentId, string jobName, int jobVersion)
    {
        if (this.FetchHandler is not { } binding || binding.Tenant != tenant) return null;
        lock (this.routingGate)
        {
            if (!this.byId.TryGetValue((tenant, deploymentId), out var deployment) ||
                !binding.Matches(deployment.BaseUri) ||
                !deployment.Contracts.TryGetValue(FormatVersionedKey(jobName, jobVersion), out var contract))
            {
                return null;
            }

            return (contract.RequestSchemaId, contract.RequestSchemaDigest, contract.ResultSchemaId, contract.ResultSchemaDigest);
        }
    }

    /// <summary>
    /// Routes one step of a run to the deployment that serves its job (DR-11). A warm route reads only memory and
    /// allocates nothing. A miss reads the catalog once, and then the miss is cached for as long as the tenant stays
    /// fresh, so an unknown key does not query at each step.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="runDeploymentId">The deployment that the run is pinned to.</param>
    /// <param name="jobName">The job of the step.</param>
    /// <param name="jobVersion">The version of the job.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The route. It never names the default handler address.</returns>
    internal ValueTask<JobRoute> RouteStepAsync(
        string tenant,
        string runDeploymentId,
        string jobName,
        int jobVersion,
        CancellationToken cancellationToken)
    {
        string jobKey = this.VersionedKey(jobName, jobVersion);
        var route = this.RouteStep(tenant, runDeploymentId, jobKey);
        if (route is JobRoute.Routed { IsRunDeployment: true } || !this.ShouldSyncTenantFromDatabase())
        {
            return new ValueTask<JobRoute>(route ?? JobRoute.Unregistered.Instance);
        }

        if (route is JobRoute.Routed && this.IsTenantFreshForCachedResolution(tenant))
        {
            return new ValueTask<JobRoute>(route);
        }

        return this.RouteStepAfterMissAsync(tenant, runDeploymentId, jobKey, route, cancellationToken);
    }

    private async ValueTask<JobRoute> RouteStepAfterMissAsync(
        string tenant,
        string runDeploymentId,
        string jobKey,
        JobRoute? cached,
        CancellationToken cancellationToken)
    {
        string negativeKey = cached is null ? runDeploymentId : string.Concat("step\n", runDeploymentId, "\n", jobKey);
        if (cached is not JobRoute.Routed && this.IsNegativeEntryFresh(tenant, negativeKey))
        {
            return cached ?? JobRoute.Unregistered.Instance;
        }

        await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
        var route = this.RouteStep(tenant, runDeploymentId, jobKey) ?? JobRoute.Unregistered.Instance;
        if (route is not JobRoute.Routed)
        {
            this.RecordNegativeEntry(tenant, negativeKey);
        }

        return route;
    }

    /// <summary>
    /// Picks the deployment for a step from memory. A run whose deployment states no contract for the job keeps its
    /// own deployment. Otherwise the run's deployment serves the step when it serves the job, and else the newest
    /// deployment that serves the job with exactly the pinned contract, one that is not draining first. A draining
    /// one is used only when no other matches, because it is not safe to retire while such a run can reach it.
    /// </summary>
    /// <returns>The route, or <see langword="null"/> when the run names a deployment that this host does not know.</returns>
    private JobRoute? RouteStep(string tenant, string runDeploymentId, string jobKey)
    {
        lock (this.routingGate)
        {
            if (this.quarantined.ContainsKey((tenant, runDeploymentId)))
            {
                return JobRoute.Refused.Quarantined;
            }

            if (!this.byId.TryGetValue((tenant, runDeploymentId), out var run))
            {
                return null;
            }

            if (!run.Contracts.TryGetValue(jobKey, out var pinned) || run.ServedJobs.Contains(jobKey))
            {
                return run.RunRoute;
            }

            return this.RouteByContractLocked(tenant, jobKey, pinned);
        }
    }

    /// <summary>
    /// Routes one step of a run of a published program (DR-11). The program pins the contract of each job, so the step
    /// goes to the newest deployment that serves the job with exactly that contract, one that is not draining first. A
    /// warm route reads only memory. A miss reads the catalog once and is then cached until the tenant syncs again.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="jobName">The job of the step.</param>
    /// <param name="jobVersion">The version of the job.</param>
    /// <param name="contract">The request and result schemas, with their digests, that the program pins for the job.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The route. It never names the default handler address.</returns>
    internal ValueTask<JobRoute> RoutePortableStepAsync(
        string tenant,
        string jobName,
        int jobVersion,
        (string RequestSchemaId, string RequestSchemaDigest, string ResultSchemaId, string ResultSchemaDigest) contract,
        CancellationToken cancellationToken)
    {
        string jobKey = this.VersionedKey(jobName, jobVersion);
        var pinned = new JobContract(contract.RequestSchemaId, contract.RequestSchemaDigest, contract.ResultSchemaId, contract.ResultSchemaDigest);
        JobRoute route;
        lock (this.routingGate)
        {
            route = this.RouteByContractLocked(tenant, jobKey, pinned);
        }

        if (!this.ShouldSyncTenantFromDatabase() || (route is JobRoute.Routed && this.IsTenantFreshForCachedResolution(tenant)))
        {
            return new ValueTask<JobRoute>(route);
        }

        return this.RoutePortableStepAfterMissAsync(tenant, jobKey, pinned, route, cancellationToken);
    }

    private async ValueTask<JobRoute> RoutePortableStepAfterMissAsync(
        string tenant,
        string jobKey,
        JobContract pinned,
        JobRoute cached,
        CancellationToken cancellationToken)
    {
        string negativeKey = string.Concat("program\n", jobKey, "\n", pinned.RequestSchemaDigest, "\n", pinned.ResultSchemaDigest);
        if (cached is not JobRoute.Routed && this.IsNegativeEntryFresh(tenant, negativeKey))
        {
            return cached;
        }

        await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
        JobRoute route;
        lock (this.routingGate)
        {
            route = this.RouteByContractLocked(tenant, jobKey, pinned);
        }

        if (route is not JobRoute.Routed)
        {
            this.RecordNegativeEntry(tenant, negativeKey);
        }

        return route;
    }

    /// <summary>Picks the newest deployment that serves a job with exactly the pinned contract. The caller holds the routing gate.</summary>
    private JobRoute RouteByContractLocked(string tenant, string jobKey, JobContract pinned)
    {
        CachedDeployment? bestReady = null;
        CachedDeployment? bestDraining = null;
        bool served = false;
        if (this.jobDeployments.TryGetValue((tenant, jobKey), out var candidates))
        {
            for (int i = candidates.Count - 1; i >= 0; i--)
            {
                ConsiderServingDeployment(tenant, jobKey, pinned, ref bestReady, ref bestDraining, candidates, i, ref served);
            }
        }

        if (bestReady is not null)
        {
            return bestReady.OtherRoute;
        }

        return (JobRoute?)bestDraining?.OtherRoute ?? (served ? JobRoute.Refused.ContractMismatch : JobRoute.Refused.NoDeployment);

        void ConsiderServingDeployment(
            string tenant,
            string jobKey,
            JobContract pinned,
            ref CachedDeployment? bestReady,
            ref CachedDeployment? bestDraining,
            List<string> candidates,
            int i,
            ref bool served)
        {
            if (!this.byId.TryGetValue((tenant, candidates[i]), out var candidate) ||
                !candidate.ServedJobs.Contains(jobKey))
            {
                return;
            }

            served = true;
            if (!candidate.Contracts.TryGetValue(jobKey, out var stated) || stated != pinned)
            {
                return;
            }

            if (!candidate.Draining)
            {
                if (IsNewerDeployment(candidate, bestReady))
                {
                    bestReady = candidate;
                }

                return;
            }

            if (!IsNewerDeployment(candidate, bestDraining))
            {
                return;
            }

            bestDraining = candidate;
        }
    }

    private bool IsNegativeEntryFresh(string tenant, string key)
    {
        if (!this.IsTenantFreshForCachedResolution(tenant))
        {
            return false;
        }

        lock (this.routingGate)
        {
            return this.negativeKeys.TryGetValue((tenant, key), out long recordedAt) &&
                this.tenantSyncGenerations.TryGetValue(tenant, out long generation) &&
                recordedAt == generation;
        }
    }

    /// <summary>
    /// Caches a miss until the next completed sync of the tenant. The cache holds at most
    /// <see cref="NegativeCacheCapacity"/> keys and is cleared when it is full.
    /// </summary>
    private void RecordNegativeEntry(string tenant, string key)
    {
        lock (this.routingGate)
        {
            if (!this.tenantSyncGenerations.TryGetValue(tenant, out long generation))
            {
                return;
            }

            if (this.negativeKeys.Count >= NegativeCacheCapacity)
            {
                this.negativeKeys.Clear();
            }

            this.negativeKeys[(tenant, key)] = generation;
        }
    }

    private string VersionedKey(string name, int version) =>
        this.versionedKeys.GetOrAdd((name, version), static key => FormatVersionedKey(key.Name, key.Version));

    internal async ValueTask<(string DeploymentId, string GraphDigest, int TargetSchemaVersion)> ValidateMigrationTargetAsync(
        string tenant,
        string targetDeploymentId,
        string workflowName,
        int workflowVersion,
        string? currentNode,
        StateEnvelopeV1 currentState,
        CancellationToken cancellationToken)
    {
        await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
        return this.ValidateMigrationTarget(tenant, targetDeploymentId, workflowName, workflowVersion, currentNode, currentState);
    }

    internal long EndpointRebuildCount => Interlocked.Read(ref this.endpointRebuildCount);

    internal long DatabaseSyncQueryCount => Interlocked.Read(ref this.databaseSyncQueryCount);

    internal Func<string, Task>? AfterTenantSyncSnapshotForTesting { get; set; }

    internal Task SyncTenantFromDatabaseAsync(string tenant, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        TaskCompletionSource<bool> waiterTcs;
        TenantRefreshState? startLoopState = null;
        lock (this.refreshGate)
        {
            if (this.tenantRefreshes.TryGetValue(tenant, out var activeState) && activeState.Active)
            {
                UpdateWaiterTcs(activeState, out waiterTcs);
            }
            else
            {
                waiterTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                startLoopState = new TenantRefreshState
                {
                    Active = true,
                    Collecting = true,
                    ActiveGeneration = waiterTcs,
                };
                this.tenantRefreshes[tenant] = startLoopState;
            }
        }

        if (startLoopState is not null)
        {
            _ = this.RunTenantRefreshLoopAsync(tenant, startLoopState);
        }

        return waiterTcs.Task.WaitAsync(cancellationToken);

        static void UpdateWaiterTcs(TenantRefreshState activeState, out TaskCompletionSource<bool> waiterTcs)
        {
            if (activeState.Collecting)
            {
                waiterTcs = activeState.ActiveGeneration!;
            }
            else
            {
                waiterTcs = activeState.NextGeneration
                    ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }
    }

    // Publish the refresh state before waking a resolver. Otherwise its
    // next cache hit can join a refresh that has already completed.
    private async Task RunTenantRefreshLoopAsync(
        string tenant,
        TenantRefreshState state)
    {
        while (true)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

            TaskCompletionSource<bool> currentTcs;
            lock (this.refreshGate)
            {
                state.Collecting = false;
                currentTcs = state.ActiveGeneration!;
            }

            Exception? failure = null;
            try
            {
                await this.SyncTenantOnceFromDatabaseAsync(tenant);
            }
            catch (Exception error)
            {
                failure = error;
            }

            bool repeat;
            AdvanceRefreshGeneration(tenant, state, out repeat);

            if (failure is null)
            {
                currentTcs.TrySetResult(true);
            }
            else
            {
                currentTcs.TrySetException(failure);
                _ = currentTcs.Task.Exception;
            }

            if (!repeat) return;
        }

        void AdvanceRefreshGeneration(string tenant, TenantRefreshState state, out bool repeat)
        {
            lock (this.refreshGate)
            {
                if (state.NextGeneration is { } nextGen)
                {
                    state.ActiveGeneration = nextGen;
                    state.NextGeneration = null;
                    state.Collecting = true;
                    repeat = true;
                }
                else
                {
                    state.Active = false;
                    this.tenantRefreshes.Remove(tenant);
                    repeat = false;
                }
            }
        }
    }

    private async Task SyncTenantOnceFromDatabaseAsync(string tenant)
    {
        await this.EnsureListenerReadyAsync();
        Interlocked.Increment(ref this.databaseSyncQueryCount);

        string wakeKey = GetDeploymentWakeKey(tenant);
        bool preSyncListening = this.wakeNotifier?.IsListening == true;
        long preSyncWakeEpoch = preSyncListening ? this.wakeNotifier!.ReadEpoch(wakeKey) : 0;

        long expectedFingerprint = 0;
        bool hasExpectedFingerprint;
        bool isDirty;
        long preSyncLocalEpoch;
        lock (this.routingGate)
        {
            isDirty = this.dirtyEndpointTenants.Contains(tenant);
            hasExpectedFingerprint = !isDirty && this.tenantDbFingerprints.TryGetValue(tenant, out expectedFingerprint);
            preSyncLocalEpoch = this.GetTenantLocalEpochLocked(tenant);
        }

        if (hasExpectedFingerprint &&
            this.AfterTenantSyncSnapshotForTesting is null &&
            Volatile.Read(ref this.disposed) == 0 &&
            await this.TryVerifyUnchangedTenantFingerprintAsync(tenant, expectedFingerprint))
        {
            long verifiedTicks = this.TimestampProvider();
            lock (this.routingGate)
            {
                this.RecordCompletedTenantSyncLocked(
                    tenant,
                    verifiedTicks,
                    preSyncListening,
                    preSyncWakeEpoch,
                    preSyncLocalEpoch);
            }

            return;
        }

        List<string>? missingIds = null;
        bool stateChanged = false;
        long rowCount = 0;
        long xorHash = 0;
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, CancellationToken.None);
        var conn = connScope.Connection;
        await using (var headCmd = new NpgsqlCommand(
            """
            SELECT deployment_id, draining, hashtextextended(deployment_id, CASE WHEN draining THEN 1 ELSE 0 END)
            FROM bifrost_server.deployment
            WHERE tenant = $1
            ORDER BY registered_at ASC
            """,
            conn))
        {
            PgParamBuilder.For(headCmd.Parameters).Text(tenant);
            await using var reader = await headCmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                ApplyTenantSnapshotRow(tenant, ref missingIds, ref rowCount, ref xorHash, reader, ref stateChanged);
            }
        }

        if (this.AfterTenantSyncSnapshotForTesting is { } afterSnapshotHook)
        {
            await afterSnapshotHook(tenant);
        }

        bool loadedAllMissing = true;
        if (missingIds is { Count: > 0 })
        {
            int loadedCount = 0;
            await using var loadCmd = new NpgsqlCommand(
                """
                SELECT deployment_id, deployment_name, base_uri, graph_digest, manifest::text, state_schema_versions::text, draining, registered_at
                FROM bifrost_server.deployment
                WHERE tenant = $1 AND deployment_id = ANY($2::text[])
                ORDER BY registered_at ASC
                """,
                conn);
            PgParamBuilder.For(loadCmd.Parameters)
                .Text(tenant)
                .TextArray(missingIds.ToArray());
            await using var reader = await loadCmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                string depId = reader.GetString(0);
                string depName = reader.GetString(1);
                Uri baseUri = new(reader.GetString(2), UriKind.Absolute);
                string graphDigest = reader.GetString(3);
                string manifestJson = reader.GetString(4);
                string schemasJson = reader.GetString(5);
                bool draining = reader.GetBoolean(6);
                DateTimeOffset registeredAt = await reader.GetFieldValueAsync<DateTimeOffset>(7, CancellationToken.None);

                this.ActivateStoredOrQuarantine(tenant, depId, depName, baseUri, graphDigest, manifestJson, schemasJson, draining, registeredAt);
                loadedCount++;
            }

            loadedAllMissing = loadedCount == missingIds.Count;
        }

        bool shouldRebuild;
        lock (this.routingGate)
        {
            shouldRebuild = stateChanged || this.dirtyEndpointTenants.Contains(tenant);
        }

        if (shouldRebuild)
        {
            this.RebuildTenantActiveJobEndpoints(tenant);
        }

        if (!loadedAllMissing)
        {
            return;
        }

        long snapshotFingerprint = (rowCount << 48) ^ xorHash;
        long syncedTicks = this.TimestampProvider();
        lock (this.routingGate)
        {
            this.tenantDbFingerprints[tenant] = snapshotFingerprint;
            this.RecordCompletedTenantSyncLocked(
                tenant,
                syncedTicks,
                preSyncListening,
                preSyncWakeEpoch,
                preSyncLocalEpoch);
        }

        void ApplyTenantSnapshotRow(
            string tenant,
            ref List<string>? missingIds,
            ref long rowCount,
            ref long xorHash,
            NpgsqlDataReader reader,
            ref bool stateChanged)
        {
            string depId = reader.GetString(0);
            bool draining = reader.GetBoolean(1);
            long rowHash = reader.GetInt64(2);
            rowCount++;
            xorHash ^= rowHash;
            lock (this.routingGate)
            {
                if (this.quarantined.ContainsKey((tenant, depId)))
                {
                    return;
                }

                UpdateKnownDeployment(tenant, ref missingIds, depId, draining, ref stateChanged);
            }

            void UpdateKnownDeployment(string tenant, ref List<string>? missingIds, string depId, bool draining, ref bool stateChanged)
            {
                if (this.byId.TryGetValue((tenant, depId), out var cached))
                {
                    if (draining && !cached.Draining)
                    {
                        this.drainedIds.Add((tenant, depId));
                        this.byId[(tenant, depId)] = cached with { Draining = true };
                        this.dirtyEndpointTenants.Add(tenant);
                        stateChanged = true;
                    }
                }
                else
                {
                    (missingIds ??= []).Add(depId);
                    stateChanged = true;
                }
            }
        }
    }

    private bool ShouldSyncTenantFromDatabase() => this.dataSource is not null;

    private void RebuildTenantActiveJobEndpoints(string tenant)
    {
        Interlocked.Increment(ref this.endpointRebuildCount);
        lock (this.routingGate)
        {
            UpdateLockedState(tenant);
        }

        void UpdateLockedState(string tenant)
        {
            foreach (var ((jobTenant, jobKey), candidates) in this.jobDeployments)
            {
                if (!string.Equals(jobTenant, tenant, StringComparison.Ordinal))
                {
                    continue;
                }

                for (int i = candidates.Count - 1; i >= 0; i--)
                {
                    if (!this.byId.TryGetValue((tenant, candidates[i]), out var dep) || dep.Draining)
                    {
                        continue;
                    }

                    this.endpointRegistry.RegisterJob(tenant, jobKey, dep.BaseUri);
                    break;
                }
            }

            this.dirtyEndpointTenants.Remove(tenant);
        }
    }

    internal bool TryResolveWorkflowForNewStart(
        string tenant,
        string workflowName,
        int workflowVersion,
        string? deploymentOverride,
        out string deploymentId,
        out string graphDigest,
        out WorkflowTransitionTable? transitionTable)
    {
        string wfKey = FormatVersionedKey(workflowName, workflowVersion);
        lock (this.routingGate)
        {
            if (!string.IsNullOrWhiteSpace(deploymentOverride))
            {
                return ResolveExplicitDeployment(tenant, deploymentOverride, wfKey, out deploymentId, out graphDigest, out transitionTable);
            }

            IReadOnlyList<string> candidates = this.workflowDeployments.TryGetValue((tenant, wfKey), out var registered)
                ? registered
                : Array.Empty<string>();
            for (int i = candidates.Count - 1; i >= 0; i--)
            {
                string candidateId = candidates[i];
                if (!this.byId.TryGetValue((tenant, candidateId), out var dep) || dep.Draining)
                {
                    continue;
                }

                dep.Workflows.TryGetValue(wfKey, out transitionTable);
                deploymentId = dep.DeploymentId;
                graphDigest = dep.GraphDigest;
                return true;
            }

            if (candidates.Count > 0)
            {
                throw new DeploymentConflictException(
                    $"All registered deployments for workflow '{wfKey}' in tenant '{tenant}' are currently draining.");
            }
        }

        deploymentId = string.Empty;
        graphDigest = string.Empty;
        transitionTable = null;
        return false;

        bool ResolveExplicitDeployment(
            string tenant,
            string deploymentOverride,
            string wfKey,
            out string deploymentId,
            out string graphDigest,
            out WorkflowTransitionTable? transitionTable)
        {
            if (this.byId.TryGetValue((tenant, deploymentOverride), out var explicitDep))
            {
                if (explicitDep.Draining)
                {
                    throw new DeploymentConflictException(
                        $"Deployment '{deploymentOverride}' is draining and does not accept new workflow activations.");
                }

                explicitDep.Workflows.TryGetValue(wfKey, out transitionTable);
                deploymentId = explicitDep.DeploymentId;
                graphDigest = explicitDep.GraphDigest;
                return true;
            }

            deploymentId = string.Empty;
            graphDigest = string.Empty;
            transitionTable = null;
            return false;
        }
    }

    internal string? TryResolveJobDeploymentForNewStart(string tenant, string jobName, int jobVersion, string? deploymentOverride)
    {
        if (!string.IsNullOrWhiteSpace(deploymentOverride) && this.QuarantineReason(tenant, deploymentOverride) is { } quarantineReason)
        {
            throw new DeploymentConflictException(
                $"Deployment '{deploymentOverride}' is quarantined ({quarantineReason}) and does not accept new job admissions.");
        }

        string jobKey = FormatVersionedKey(jobName, jobVersion);
        lock (this.routingGate)
        {
            if (!string.IsNullOrWhiteSpace(deploymentOverride))
            {
                return ResolvePinnedJob(tenant, deploymentOverride, jobKey);
            }

            if (this.jobDeployments.TryGetValue((tenant, jobKey), out var candidates))
            {
                CachedDeployment? best = null;
                FindNewestReadyDeployment(tenant, candidates, ref best);

                if (best is not null)
                {
                    return best.DeploymentId;
                }

                if (candidates.Count > 0)
                {
                    throw new DeploymentConflictException(
                        $"All registered deployments for job '{jobKey}' in tenant '{tenant}' are currently draining.");
                }
            }
        }

        return deploymentOverride;

        string? ResolvePinnedJob(string tenant, string deploymentOverride, string jobKey)
        {
            if (this.quarantined.ContainsKey((tenant, deploymentOverride)))
            {
                throw new DeploymentConflictException(
                    $"Deployment '{deploymentOverride}' is quarantined and does not accept new job admissions.");
            }

            if (this.byId.TryGetValue((tenant, deploymentOverride), out var explicitDep))
            {
                if (explicitDep.Draining)
                {
                    throw new DeploymentConflictException(
                        $"Deployment '{deploymentOverride}' is draining and does not accept new job admissions.");
                }

                if (this.FetchHandler?.Matches(explicitDep.BaseUri) == true && !explicitDep.Contracts.ContainsKey(jobKey))
                {
                    throw new DeploymentConflictException(
                        $"Fetch deployment '{deploymentOverride}' does not serve job '{jobKey}'.");
                }
            }
            else if (this.FetchHandler?.Tenant == tenant)
            {
                throw new DeploymentConflictException(
                    $"Deployment '{deploymentOverride}' is not registered for tenant '{tenant}'.");
            }

            return deploymentOverride;
        }

        void FindNewestReadyDeployment(string tenant, List<string> candidates, ref CachedDeployment? best)
        {
            for (int i = candidates.Count - 1; i >= 0; i--)
            {
                string candidateId = candidates[i];
                if (this.byId.TryGetValue((tenant, candidateId), out var dep) && !dep.Draining &&
                    IsNewerDeployment(dep, best))
                {
                    best = dep;
                }
            }
        }
    }

    internal (string DeploymentId, string GraphDigest, int TargetSchemaVersion) ValidateMigrationTarget(
        string tenant,
        string targetDeploymentId,
        string workflowName,
        int workflowVersion,
        string? currentNode,
        StateEnvelopeV1 currentState)
    {
        string wfKey = FormatVersionedKey(workflowName, workflowVersion);
        lock (this.routingGate)
        {
            if (!this.byId.TryGetValue((tenant, targetDeploymentId), out var target))
            {
                throw new KeyNotFoundException(
                    $"Target deployment '{targetDeploymentId}' is not registered for tenant '{tenant}'.");
            }

            if (target.Draining)
            {
                throw new DeploymentConflictException(
                    $"Target deployment '{targetDeploymentId}' is draining and cannot receive migrated runs.");
            }

            if (!target.Workflows.TryGetValue(wfKey, out var table))
            {
                throw new DeploymentPreflightException(
                    $"Target deployment '{targetDeploymentId}' does not serve workflow '{wfKey}'.");
            }

            if (!string.IsNullOrWhiteSpace(currentNode) &&
                !table.Nodes.ContainsKey(currentNode))
            {
                throw new DeploymentPreflightException(
                    $"Target deployment '{targetDeploymentId}' workflow '{wfKey}' does not contain active node '{currentNode}'.");
            }

            int targetVersion = target.StateSchemaVersions.TryGetValue(currentState.SchemaId, out int declared)
                ? declared
                : currentState.SchemaVersion;
            if (targetVersion < currentState.SchemaVersion)
            {
                throw new DeploymentPreflightException(
                    $"Target deployment '{targetDeploymentId}' schema '{currentState.SchemaId}' v{targetVersion} is older than run state v{currentState.SchemaVersion}.");
            }

            if (targetVersion > currentState.SchemaVersion)
            {
                var upcasterMap = ValidateUpcasterGraph(target.Manifest.Upcasters);
                VerifyContiguousChain(upcasterMap, currentState.SchemaId, currentState.SchemaVersion, targetVersion);
            }

            return (target.DeploymentId, target.GraphDigest, targetVersion);
        }
    }

    private static async Task<ServerDeploymentStatus> ReadDeploymentStatusRowAsync(
        string tenant,
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        string deploymentId = reader.GetString(0);
        string deploymentName = reader.GetString(1);
        Uri baseUri = new(reader.GetString(2), UriKind.Absolute);
        string graphDigest = reader.GetString(3);
        bool draining = reader.GetBoolean(4);
        DateTimeOffset registeredAt = await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken);
        DateTimeOffset? drainedAt = PgRowReader.Over(reader).IsNull(6)
            ? null
            : await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken);
        string schemasJson = reader.GetString(7);
        long activeRuns = reader.GetInt64(8);
        long activeSteps = reader.GetInt64(9);

        var schemas = JsonSerializer.Deserialize<Dictionary<string, int>>(schemasJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);

        return new ServerDeploymentStatus
        {
            DeploymentId = deploymentId,
            Tenant = tenant,
            DeploymentName = deploymentName,
            BaseUri = baseUri,
            GraphDigest = graphDigest,
            Draining = draining,
            ActiveWorkflowRuns = activeRuns,
            ActiveLeasedSteps = activeSteps,
            IsSafeToRetire = draining && activeRuns == 0 && activeSteps == 0,
            RegisteredAtUtc = registeredAt,
            DrainedAtUtc = drainedAt,
            StateSchemaVersions = schemas,
        };
    }

    /// <summary>
    /// Adds the retirement rule of DR-11 to the stored status. A drained deployment with no run and no leased step is still not safe to retire while
    /// an unfinished run can reach a job that it serves and no other deployment serves that job with the pinned
    /// contract. The positions of the unfinished runs are read once, and only when a row would be safe to retire.
    /// </summary>
    private async Task CompleteStatusesAsync(
        string tenant,
        List<ServerDeploymentStatus> statuses,
        CancellationToken cancellationToken)
    {
        if (!statuses.Exists(static status => status.IsSafeToRetire))
        {
            return;
        }

        await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
        var positions = new List<RunPosition>();
        await using (var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken))
        await using (var cmd = new NpgsqlCommand(
            """
            SELECT DISTINCT deployment_id, graph_digest, workflow_name, workflow_version, current_node
            FROM bifrost_server.workflow_run
            WHERE tenant = $1 AND status = ANY($2)
            """,
            connScope.Connection))
        {
            PgParamBuilder.For(cmd.Parameters)
                .Text(tenant)
                .TextArray(UnfinishedRunStatuses);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                string wfName = reader.GetString(2);
                int wfVersion = reader.GetInt32(3);
                positions.Add(new RunPosition(
                    reader.GetString(0),
                    reader.GetString(1),
                    wfName,
                    wfVersion,
                    FormatVersionedKey(wfName, wfVersion),
                    PgRowReader.Over(reader).StringOrNull(4)));
            }
        }

        if (positions.Count == 0)
        {
            return;
        }

        Dictionary<(string DeploymentId, string GraphDigest), PinnedProgramContracts?>? programContracts = null;
        foreach (var position in positions)
        {
            if (!ServerProgramPlanner.IsProgramDeployment(position.DeploymentId))
            {
                continue;
            }

            programContracts ??= new();
            var key = (position.DeploymentId, position.GraphDigest);
            if (programContracts.ContainsKey(key))
            {
                continue;
            }

            var planner = this.Programs ?? (this.fallbackPrograms ??= new ServerProgramPlanner(new ProgramRegistry(this.dataSource, policy: null)));
            ServerProgram? program = planner.TryGetPinned(tenant, position.DeploymentId, position.GraphDigest, out var held)
                ? held
                : await planner.ResolvePinnedAsync(tenant, position.DeploymentId, position.GraphDigest, cancellationToken);
            programContracts[key] = program is null ? null : BuildPinnedProgramContracts(program);
        }

        lock (this.routingGate)
        {
            for (int i = 0; i < statuses.Count; i++)
            {
                if (!statuses[i].IsSafeToRetire || !this.BlocksRetirementLocked(tenant, statuses[i].DeploymentId, positions, programContracts))
                {
                    continue;
                }

                statuses[i] = statuses[i] with { IsSafeToRetire = false };
            }
        }
    }

    private static PinnedProgramContracts BuildPinnedProgramContracts(ServerProgram program)
    {
        var contracts = new Dictionary<string, JobContract>(StringComparer.Ordinal);
        foreach (var job in program.Activation.Coordinator.Jobs)
        {
            if (program.JobContract(job.Key.Name, job.Key.Version) is { } jc)
            {
                contracts[FormatVersionedKey(job.Key.Name, job.Key.Version)] =
                    new JobContract(jc.RequestSchemaId, jc.RequestSchemaDigest, jc.ResultSchemaId, jc.ResultSchemaDigest);
            }
        }

        return new PinnedProgramContracts(program, contracts);
    }

    /// <summary>
    /// Decides whether an unfinished run still needs the deployment: the run can reach a job that the deployment
    /// serves, the run pins a contract for it, the run's own deployment does not serve it, and no other deployment
    /// that is not draining serves it with the pinned contract.
    /// </summary>
    private bool BlocksRetirementLocked(
        string tenant,
        string deploymentId,
        List<RunPosition> positions,
        Dictionary<(string DeploymentId, string GraphDigest), PinnedProgramContracts?>? programContracts)
    {
        if (!this.byId.TryGetValue((tenant, deploymentId), out var retiring) || retiring.ServedJobs.Count == 0)
        {
            return false;
        }

        foreach (var position in positions)
        {
            if (string.Equals(position.DeploymentId, deploymentId, StringComparison.Ordinal))
            {
                continue;
            }

            if (ServerProgramPlanner.IsProgramDeployment(position.DeploymentId))
            {
                if (programContracts is null ||
                    !programContracts.TryGetValue((position.DeploymentId, position.GraphDigest), out var resolvedProgram) ||
                    resolvedProgram is null)
                {
                    return true;
                }

                if (this.RequiresProgramDeploymentLocked(tenant, retiring, position, resolvedProgram)) return true;

                continue;
            }

            if (!this.byId.TryGetValue((tenant, position.DeploymentId), out var run) ||
                run.Contracts.Count == 0)
            {
                continue;
            }

            run.Workflows.TryGetValue(position.WorkflowKey, out var runTable);
            foreach (string jobKey in ReachableJobs(runTable, run.Contracts.Keys, position.Node, isPublishedProgram: false))
            {
                if (retiring.ServedJobs.Contains(jobKey) &&
                    !run.ServedJobs.Contains(jobKey) &&
                    run.Contracts.TryGetValue(jobKey, out var pinned) &&
                    retiring.Contracts.TryGetValue(jobKey, out var retiringPinned) &&
                    retiringPinned == pinned &&
                    !this.HasOtherServingDeploymentLocked(tenant, jobKey, pinned, deploymentId))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private bool RequiresProgramDeploymentLocked(
        string tenant, CachedDeployment retiring, RunPosition position, PinnedProgramContracts resolvedProgram)
    {
        if (resolvedProgram.Contracts.Count == 0) return false;
        var table = resolvedProgram.Program.Table(position.WorkflowName, position.WorkflowVersion);
        foreach (string jobKey in ReachableJobs(table, resolvedProgram.Contracts.Keys, position.Node, isPublishedProgram: true))
        {
            if (retiring.ServedJobs.Contains(jobKey) &&
                resolvedProgram.Contracts.TryGetValue(jobKey, out var pinned) &&
                retiring.Contracts.TryGetValue(jobKey, out var retiringPinned) &&
                retiringPinned == pinned &&
                !this.HasOtherServingDeploymentLocked(tenant, jobKey, pinned, retiring.DeploymentId))
            {
                return true;
            }
        }

        return false;
    }

    private bool HasOtherServingDeploymentLocked(string tenant, string jobKey, JobContract pinned, string excludedDeploymentId)
    {
        if (!this.jobDeployments.TryGetValue((tenant, jobKey), out var candidates))
        {
            return false;
        }

        foreach (string candidateId in candidates)
        {
            if (!string.Equals(candidateId, excludedDeploymentId, StringComparison.Ordinal) &&
                this.byId.TryGetValue((tenant, candidateId), out var candidate) &&
                !candidate.Draining &&
                candidate.ServedJobs.Contains(jobKey) &&
                candidate.Contracts.TryGetValue(jobKey, out var stated) &&
                stated == pinned)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Lists the jobs that a run can still reach from its node: the dispatch of each node on a path from it, and the
    /// compensation of each node of the workflow, because a rollback can still run it. A node whose job the graph
    /// does not name (a step that its worker dispatches, or a child workflow), or a position that the graph does not
    /// know, can reach every job that the run pins, so all of them count.
    /// </summary>
    private static IEnumerable<string> ReachableJobs(
        WorkflowTransitionTable? table,
        ICollection<string> allPinnedJobs,
        string? currentNode,
        bool isPublishedProgram)
    {
        if (currentNode is not { } start ||
            table is null ||
            !table.Nodes.ContainsKey(start))
        {
            return allPinnedJobs;
        }

        var jobs = new HashSet<string>(StringComparer.Ordinal);
        foreach (var node in table.Nodes.Values)
        {
            if (node.Compensation?.Dispatch is { } compensation)
            {
                jobs.Add(FormatVersionedKey(compensation.Job.Name, compensation.Job.Version));
            }
        }

        using var pending = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, maxVisited: table.Nodes.Count);
        pending.TryEnqueue(start);
        while (pending.TryPopDfs(out string key))
        {
            if (!table.Nodes.TryGetValue(key, out var node))
            {
                continue;
            }

            if (node.Dispatch is { } dispatch)
            {
                jobs.Add(FormatVersionedKey(dispatch.Job.Name, dispatch.Job.Version));
            }
            else if (node.Kind == NodeKind.Subworkflow || (!isPublishedProgram && node.Kind == NodeKind.Step))
            {
                return allPinnedJobs;
            }

            pending.EnqueueTargets(node.Edges.AsSpan(), table.Nodes);
        }

        return jobs;
    }

    private static void ValidateProtocolVersion(HandlerDiscoveryManifestV1 manifest)
    {
        bool supportsV1 = string.Equals(manifest.ProtocolVersion, "1.0", StringComparison.Ordinal) ||
            (manifest.SupportedProtocolVersions is not null && manifest.SupportedProtocolVersions.Contains("1.0", StringComparer.Ordinal));
        if (!supportsV1)
        {
            throw new DeploymentPreflightException(
                $"Worker deployment '{manifest.DeploymentName}' protocol '{manifest.ProtocolVersion}' is outside server support window [1.0, 1.0].");
        }
    }

    /// <summary>
    /// Reads the job contracts that a manifest states (DR-11). A manifest states them only with the capability
    /// <c>portable-jobs.v1</c>, states each job once, and gives each digest as 64 lowercase hexadecimal characters.
    /// </summary>
    /// <exception cref="DeploymentPreflightException">The manifest breaks one of these rules.</exception>
    private static Dictionary<string, JobContract> ReadJobContracts(HandlerDiscoveryManifestV1 manifest)
    {
        var contracts = new Dictionary<string, JobContract>(StringComparer.Ordinal);
        if (manifest.JobContracts is not { Count: > 0 } stated)
        {
            return contracts;
        }

        if (manifest.Capabilities is null || !manifest.Capabilities.Contains(PortableJobsCapability, StringComparer.Ordinal))
        {
            throw new DeploymentPreflightException(
                $"Worker deployment '{manifest.DeploymentName}' states job contracts without the capability '{PortableJobsCapability}'.");
        }

        foreach (var contract in stated)
        {
            if (contract is null ||
                string.IsNullOrWhiteSpace(contract.JobName) ||
                contract.JobVersion < 1 ||
                string.IsNullOrWhiteSpace(contract.RequestSchemaId) ||
                string.IsNullOrWhiteSpace(contract.ResultSchemaId) ||
                !IsSchemaDigest(contract.RequestSchemaDigest) ||
                !IsSchemaDigest(contract.ResultSchemaDigest))
            {
                throw new DeploymentPreflightException(
                    $"Worker deployment '{manifest.DeploymentName}' states a job contract without a job key, schema ids, or two digests of 64 lowercase hexadecimal characters.");
            }

            string jobKey = FormatVersionedKey(contract.JobName, contract.JobVersion);
            if (!contracts.TryAdd(
                jobKey,
                new JobContract(contract.RequestSchemaId, contract.RequestSchemaDigest, contract.ResultSchemaId, contract.ResultSchemaDigest)))
            {
                throw new DeploymentPreflightException(
                    $"Worker deployment '{manifest.DeploymentName}' states the job contract of '{jobKey}' twice.");
            }
        }

        return contracts;
    }

    private static bool IsSchemaDigest(string? text)
    {
        if (text is not { Length: 64 })
        {
            return false;
        }

        foreach (char ch in text)
        {
            if (!char.IsAsciiDigit(ch) && ch is not (>= 'a' and <= 'f'))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Gives the identity of a deployment that states job contracts and no service document: the SHA-256 of its
    /// contracts in key order, so two such workers with different contracts never share a digest.
    /// </summary>
    private static string DigestOfJobContracts(Dictionary<string, JobContract> contracts)
    {
        var text = new StringBuilder();
        foreach (var (jobKey, contract) in contracts.OrderBy(static pair => pair.Key, StringComparer.Ordinal))
        {
            text.Append(jobKey).Append('\n')
                .Append(contract.RequestSchemaId).Append('\n').Append(contract.RequestSchemaDigest).Append('\n')
                .Append(contract.ResultSchemaId).Append('\n').Append(contract.ResultSchemaDigest).Append('\n');
        }

        return Utf8Sha256.HexLower(text.ToString());
    }

    /// <summary>
    /// Compares each job contract of a new deployment with the contracts that the other deployments of the tenant
    /// state (DR-11). A job key has one contract in a tenant, so a digest that differs fails the registration. It runs
    /// in the registration transaction, after the tenant lock, so two registrations cannot both pass. A stored row
    /// that does not read is skipped here: its own host quarantines it.
    /// </summary>
    private static async Task ValidateJobContractsAgainstTenantAsync(
        NpgsqlTransaction tx,
        string tenant,
        string deploymentId,
        Dictionary<string, JobContract> contracts,
        CancellationToken cancellationToken)
    {
        if (contracts.Count == 0)
        {
            return;
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT deployment_id, (manifest -> 'jobContracts')::text
            FROM bifrost_server.deployment
            WHERE tenant = $1 AND deployment_id <> $2 AND jsonb_typeof(manifest -> 'jobContracts') = 'array'
            """,
            tx.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(deploymentId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string other = reader.GetString(0);
            foreach (var theirs in ReadStoredContracts(reader.GetString(1)))
            {
                string jobKey = FormatVersionedKey(theirs.JobName, theirs.JobVersion);
                if (contracts.TryGetValue(jobKey, out var mine) &&
                    mine != new JobContract(theirs.RequestSchemaId, theirs.RequestSchemaDigest, theirs.ResultSchemaId, theirs.ResultSchemaDigest))
                {
                    throw new DeploymentPreflightException(
                        $"The job contract of '{jobKey}' does not match the contract of deployment '{other}': request schema '{mine.RequestSchemaId}' digest {mine.RequestSchemaDigest} against '{theirs.RequestSchemaId}' digest {theirs.RequestSchemaDigest}, result schema '{mine.ResultSchemaId}' digest {mine.ResultSchemaDigest} against '{theirs.ResultSchemaId}' digest {theirs.ResultSchemaDigest}.");
                }
            }
        }

        static HandlerJobContractV1[] ReadStoredContracts(string json)
        {
            try
            {
                return JsonSerializer.Deserialize<HandlerJobContractV1[]>(json, WireOptions) ?? [];
            }
            catch (JsonException)
            {
                return [];
            }
        }
    }

    /// <summary>
    /// Finds the first node of a worker graph that the server cannot run (DR-12). The server has no delegates for a
    /// graph that is not a format 4 program, so it runs it with worker continuations and batched binding evaluation,
    /// which cannot start children or fork arms, undo a job or emit a message at an end. Such a graph is refused at
    /// registration. Without the refusal its run would stop in <c>Waiting</c> at that node.
    /// </summary>
    /// <param name="service">The compiled service.</param>
    /// <returns>A description of the node, or null when the server can run every node, or the service is a format 4 program.</returns>
    internal static string? UnservedWorkerNode(CompiledService service)
    {
        ArgumentNullException.ThrowIfNull(service);
        return service.Graph.FormatVersion == 4 ? null : FindUnservedNode(service, UnservedWorkerFeature);
    }

    /// <summary>
    /// Finds the first node of a format 4 program that the server cannot run. The publish and activate routes refuse
    /// such a program. Without the refusal its run would stop in <c>ReviewRequired</c> at that node, or would end
    /// without the terminal message that the program declares.
    /// </summary>
    /// <param name="program">The compiled program.</param>
    /// <returns>A description of the node, or null when the server can run every node.</returns>
    internal static string? UnservedProgramNode(CompiledService program)
    {
        ArgumentNullException.ThrowIfNull(program);
        return FindUnservedNode(program, UnservedProgramFeature);
    }

    /// <summary>
    /// The one list of the features of a format 4 program that the server does not run. Empty now that
    /// <c>End.Emit</c> co-commits terminal emission receipts through <c>ServerProgramPlanner</c> (#770 PR 4.3).
    /// The list of worker graphs is <see cref="UnservedWorkerFeature"/>, which does not change with it.
    /// </summary>
    private static string? UnservedProgramFeature(NodeDefinition node) => null;

    /// <summary>The features that a worker graph cannot have on the server.</summary>
    private static string? UnservedWorkerFeature(NodeDefinition node) => node.Kind switch
    {
        NodeKind.Fork => "a fork",
        NodeKind.Join => "a join",
        NodeKind.Subworkflow => "a subworkflow",
        _ when node.Compensation is not null => "a compensation",
        _ when node.Emit is not null => "an emission at an end",
        _ => null,
    };

    private static string? FindUnservedNode(CompiledService service, Func<NodeDefinition, string?> unservedFeature)
    {
        foreach (var workflow in service.Graph.Workflows)
        {
            foreach (var node in workflow.Nodes)
            {
                if (unservedFeature(node) is { } feature)
                {
                    return $"node '{node.Key}' of workflow '{workflow.Key.Name}@{workflow.Key.Version}' is {feature}.";
                }
            }
        }

        return null;
    }

    private static List<CompiledService> CompileAllServices(IReadOnlyList<string> serviceJsons, out string combinedDigest)
    {
        var compiled = new List<CompiledService>(serviceJsons.Count);
        for (int i = 0; i < serviceJsons.Count; i++)
        {
            CompileService(serviceJsons, compiled, i);
        }

        if (compiled.Count == 1)
        {
            combinedDigest = compiled[0].Digest;
        }
        else
        {
            string joined = string.Join("\n", compiled.Select(c => c.Digest).Order(StringComparer.Ordinal));
            combinedDigest = Utf8Sha256.HexLower(joined);
        }

        return compiled;

        static void CompileService(IReadOnlyList<string> serviceJsons, List<CompiledService> compiled, int i)
        {
            var result = ServiceCompiler.CompileJson(serviceJsons[i]);
            if (!result.IsSuccess || result.Service is null)
            {
                string diagnostics = string.Join("; ", result.Diagnostics.Select(d => $"{d.Code} at {d.Path}: {d.Message}"));
                throw new DeploymentPreflightException($"Portable ServiceDefinition[{i}] failed CompileJson validation: {diagnostics}");
            }

            if (UnservedWorkerNode(result.Service) is { } unserved)
            {
                throw new DeploymentPreflightException($"ServiceDefinition[{i}] is a worker graph that the server cannot run: {unserved}");
            }

            compiled.Add(result.Service);
        }
    }

    private static Dictionary<(string SchemaId, int FromVersion), int> ValidateUpcasterGraph(
        IReadOnlyList<HandlerUpcasterDescriptorV1>? upcasters)
    {
        var map = new Dictionary<(string SchemaId, int FromVersion), int>();
        if (upcasters is null)
        {
            return map;
        }

        foreach (var upcaster in upcasters)
        {
            if (string.IsNullOrWhiteSpace(upcaster.SchemaId) || upcaster.FromVersion < 1 || upcaster.ToVersion <= upcaster.FromVersion)
            {
                throw new DeploymentPreflightException(
                    $"Invalid upcaster descriptor for schema '{upcaster.SchemaId}' ({upcaster.FromVersion} -> {upcaster.ToVersion}): versions must strictly increase.");
            }

            if (!map.TryAdd((upcaster.SchemaId, upcaster.FromVersion), upcaster.ToVersion))
            {
                throw new DeploymentPreflightException(
                    $"Ambiguous duplicate upcaster registered for schema '{upcaster.SchemaId}' from version {upcaster.FromVersion}.");
            }
        }

        return map;
    }

    private static Dictionary<string, int> BuildEffectiveSchemaVersions(
        IReadOnlyList<CompiledService> compiledServices,
        IReadOnlyList<HandlerUpcasterDescriptorV1>? upcasters,
        IReadOnlyDictionary<string, int>? explicitOverrides)
    {
        var versions = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var service in compiledServices)
        {
            foreach (var workflow in service.Graph.Workflows)
            {
                versions.TryAdd(workflow.StateSchema, 1);
            }
        }

        if (upcasters is not null)
        {
            foreach (var upcaster in upcasters)
            {
                if (versions.TryGetValue(upcaster.SchemaId, out int current) && upcaster.ToVersion <= current)
                {
                    continue;
                }

                versions[upcaster.SchemaId] = upcaster.ToVersion;
            }
        }

        if (explicitOverrides is not null)
        {
            foreach (var pair in explicitOverrides)
            {
                if (pair.Value < 1)
                {
                    throw new DeploymentPreflightException($"State schema '{pair.Key}' version must be >= 1.");
                }

                versions[pair.Key] = pair.Value;
            }
        }

        return versions;
    }

    private static void VerifyContiguousChain(
        Dictionary<(string SchemaId, int FromVersion), int> upcasterMap,
        string schemaId,
        int fromVersion,
        int targetVersion)
    {
        int current = fromVersion;
        int guard = 0;
        while (current < targetVersion && guard++ < 1024)
        {
            if (!upcasterMap.TryGetValue((schemaId, current), out int next))
            {
                throw new DeploymentPreflightException(
                    $"Missing IWorkflowStateUpcaster hop from v{current} toward v{targetVersion} for state schema '{schemaId}'.");
            }

            current = next;
        }

        if (current != targetVersion)
        {
            throw new DeploymentPreflightException(
                $"IWorkflowStateUpcaster chain for '{schemaId}' from v{fromVersion} landed on v{current} instead of target v{targetVersion}.");
        }
    }

    private static string NormalizeBaseUri(Uri uri)
    {
        string raw = uri.GetLeftPart(UriPartial.Path).TrimEnd('/');
        return raw + "/";
    }

    private static string SanitizeIdSegment(string name)
    {
        var sb = new StringBuilder(name.Length);
        foreach (char ch in name)
        {
            if (char.IsAsciiLetterOrDigit(ch) || ch is '-' or '_')
            {
                sb.Append(char.ToLowerInvariant(ch));
            }
        }

        return sb.Length > 0 ? sb.ToString() : "worker";
    }

    private static string FormatVersionedKey(string name, int version) =>
        string.Create(CultureInfo.InvariantCulture, $"{name}@{version}");

    private async Task<HandlerDiscoveryManifestV1> FetchDiscoveryManifestAsync(Uri baseUri, CancellationToken cancellationToken)
    {
        Uri discoveryUri = new(new Uri(NormalizeBaseUri(baseUri), UriKind.Absolute), "/bifrost/v1/discovery");
        using var activity = BifrostServerTelemetry.StartOutboundActivity("bifrost.server.deployment.discover");
        using var req = Http2RelayClient.CreateRequest(HttpMethod.Get, discoveryUri);
        BifrostServerTelemetry.InjectTraceContext(req, activity, out _, out _);

        using var deadline = DeadlineScope.Start(cancellationToken, this.unaryTimeout, this.DiscoveryClock);
        try
        {
            var effectiveToken = deadline.Token;
            if (this.FetchHandler is { } binding && binding.Matches(baseUri))
                return await binding.DiscoverAsync(this.discoveryClient, WireOptions, effectiveToken);
            using var resp = await this.discoveryClient.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, effectiveToken);
            if (!resp.IsSuccessStatusCode)
            {
                throw new DeploymentPreflightException(
                    $"Worker discovery endpoint '{discoveryUri}' returned HTTP {(int)resp.StatusCode}.");
            }

            await using var stream = await BoundedStreamReader.OpenContentAsync(resp.Content, effectiveToken);
            return await JsonSerializer.DeserializeAsync<HandlerDiscoveryManifestV1>(stream, WireOptions, effectiveToken)
                ?? throw new DeploymentPreflightException("Worker discovery endpoint returned a null manifest.");
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            throw deadline.Translate(ex, $"Worker discovery endpoint '{discoveryUri}' exceeded unary timeout ({this.unaryTimeout}).");
        }
        catch (HandlerAddressRefusedException refused)
        {
            throw new DeploymentPreflightException(refused.Message);
        }
    }

    private static async Task ValidateStateCompatibilityAgainstExistingAsync(
        NpgsqlTransaction tx,
        string tenant,
        Dictionary<string, int> targetSchemas,
        Dictionary<(string SchemaId, int FromVersion), int> upcasterMap,
        CancellationToken cancellationToken)
    {
        if (targetSchemas.Count == 0)
        {
            return;
        }

        var priorVersions = new HashSet<(string SchemaId, int Version)>();
        var conn = tx.Connection!;

        await using (var depCmd = new NpgsqlCommand(
            """
            SELECT state_schema_versions::text
            FROM bifrost_server.deployment
            WHERE tenant = $1 AND NOT draining
            """,
            conn,
            tx))
        {
            PgParamBuilder.For(depCmd.Parameters).Text(tenant);
            await using var reader = await depCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                CollectPriorVersions(priorVersions, reader);
            }
        }

        await using (var runCmd = new NpgsqlCommand(
            """
            SELECT DISTINCT COALESCE(NULLIF(cp.state_envelope, '')::jsonb->>'schemaId', NULLIF(cp.state_envelope, '')::jsonb->>'s'),
                            COALESCE((NULLIF(cp.state_envelope, '')::jsonb->>'schemaVersion')::integer, (NULLIF(cp.state_envelope, '')::jsonb->>'v')::integer)
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.tenant = $1 AND wr.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
            """,
            conn,
            tx))
        {
            PgParamBuilder.For(runCmd.Parameters).Text(tenant);
            await using var reader = await runCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (PgRowReader.Over(reader).IsNull(0) || PgRowReader.Over(reader).IsNull(1))
                {
                    continue;
                }

                priorVersions.Add((reader.GetString(0), reader.GetInt32(1)));
            }
        }

        foreach (var (schemaId, priorVersion) in priorVersions)
        {
            if (!targetSchemas.TryGetValue(schemaId, out int targetVersion))
            {
                continue;
            }

            if (targetVersion < priorVersion)
            {
                throw new DeploymentPreflightException(
                    $"State schema '{schemaId}' v{targetVersion} cannot downgrade active v{priorVersion} in tenant '{tenant}'.");
            }

            if (targetVersion > priorVersion)
            {
                VerifyContiguousChain(upcasterMap, schemaId, priorVersion, targetVersion);
            }
        }

        static void CollectPriorVersions(HashSet<(string SchemaId, int Version)> priorVersions, NpgsqlDataReader reader)
        {
            var map = JsonSerializer.Deserialize<Dictionary<string, int>>(reader.GetString(0), WireOptions);
            if (map is null)
            {
                return;
            }

            foreach (var kv in map)
            {
                priorVersions.Add((kv.Key, kv.Value));
            }
        }
    }

    /// <summary>
    /// Activates one stored deployment. A stored deployment that does not read or compile is quarantined: it serves no
    /// start and no step, its status reports the reason, and the other deployments and tenants go on (B-9, DR-11).
    /// </summary>
    private void ActivateStoredOrQuarantine(
        string tenant,
        string deploymentId,
        string deploymentName,
        Uri baseUri,
        string graphDigest,
        string manifestJson,
        string schemasJson,
        bool draining,
        DateTimeOffset registeredAt)
    {
        HandlerDiscoveryManifestV1 manifest;
        List<CompiledService> compiled;
        Dictionary<string, int> schemaVersions;
        try
        {
            manifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(manifestJson, WireOptions)
                ?? throw new DeploymentPreflightException("The stored discovery manifest is null.");
            schemaVersions = JsonSerializer.Deserialize<Dictionary<string, int>>(schemasJson, WireOptions)
                ?? new Dictionary<string, int>(StringComparer.Ordinal);
            FetchHandlerBinding.Validate(this.FetchHandler, tenant, baseUri, manifest);
            compiled = CompileAllServices(manifest.ServiceDefinitionsJson ?? [], out _);
            _ = ReadJobContracts(manifest);
        }
        catch (Exception error) when (error is JsonException or DeploymentPreflightException or InvalidOperationException or NotSupportedException or ArgumentException)
        {
            lock (this.routingGate)
            {
                this.quarantined[(tenant, deploymentId)] = error.Message;
            }

            QuarantinedLog(this.Logger, deploymentId, tenant, error.Message, null);
            return;
        }

        this.ActivateInMemory(tenant, deploymentId, deploymentName, baseUri, graphDigest, manifest, compiled, schemaVersions, draining, registeredAt);
    }

    /// <summary>Gives the reason why this host quarantined a stored deployment, or <see langword="null"/> when it did not.</summary>
    /// <param name="tenant">The tenant of the deployment.</param>
    /// <param name="deploymentId">The deployment identifier.</param>
    /// <returns>The reason, or <see langword="null"/>.</returns>
    internal string? QuarantineReason(string tenant, string deploymentId)
    {
        lock (this.routingGate)
        {
            return this.quarantined.TryGetValue((tenant, deploymentId), out string? reason) ? reason : null;
        }
    }

    private void ActivateInMemory(
        string tenant,
        string deploymentId,
        string deploymentName,
        Uri baseUri,
        string graphDigest,
        HandlerDiscoveryManifestV1 manifest,
        IReadOnlyList<CompiledService> compiledServices,
        Dictionary<string, int> schemaVersions,
        bool draining,
        DateTimeOffset registeredAt)
    {
        this.endpointRegistry.RegisterDeployment(tenant, deploymentId, baseUri);
        bool supportsFusedStepSession = manifest.Capabilities is not null &&
            manifest.Capabilities.Contains("fused-step-session.v1", StringComparer.Ordinal);
        bool supportsReusableStepSession = manifest.Capabilities is not null &&
            manifest.Capabilities.Contains("reusable-step-session.v1", StringComparer.Ordinal);
        this.endpointRegistry.SetDeploymentFusedStepSession(tenant, deploymentId, supportsFusedStepSession);
        this.endpointRegistry.SetDeploymentReusableStepSession(tenant, deploymentId, supportsReusableStepSession);
        if (manifest.Bindings is not null)
        {
            foreach (var binding in manifest.Bindings)
            {
                if (string.IsNullOrWhiteSpace(binding.JsonPointer))
                {
                    continue;
                }

                this.remoteBindings.RegisterJsonPointerHint(tenant, deploymentId, binding.BindingId, binding.JsonPointer);
            }
        }

        if (manifest.WorkflowStarts is not null)
        {
            foreach (var startDescriptor in manifest.WorkflowStarts)
            {
                this.remoteBindings.RegisterWorkflowStartDescriptor(tenant, deploymentId, startDescriptor);
            }
        }

        var contracts = ReadJobContracts(manifest);
        var servedJobs = manifest.Jobs is null
            ? new HashSet<string>(StringComparer.Ordinal)
            : new HashSet<string>(manifest.Jobs, StringComparer.Ordinal);
        var wfTables = new Dictionary<string, WorkflowTransitionTable>(StringComparer.Ordinal);
        foreach (var service in compiledServices)
        {
            foreach (var table in service.Transitions)
            {
                wfTables[FormatVersionedKey(table.Key.Name, table.Key.Version)] = table;
            }
        }

        lock (this.routingGate)
        {
            this.dirtyEndpointTenants.Add(tenant);
            draining |= this.drainedIds.Contains((tenant, deploymentId));
            if (draining)
            {
                this.drainedIds.Add((tenant, deploymentId));
            }

            this.byId[(tenant, deploymentId)] = new CachedDeployment(
                deploymentId,
                deploymentName,
                baseUri,
                graphDigest,
                manifest,
                wfTables,
                schemaVersions,
                draining,
                registeredAt)
            {
                Contracts = contracts,
                ServedJobs = servedJobs,
                RunRoute = new JobRoute.Routed(deploymentId, runDeployment: true),
                OtherRoute = new JobRoute.Routed(deploymentId, runDeployment: false),
            };

            foreach (string wfKey in wfTables.Keys)
            {
                RegisterWorkflowTarget(tenant, deploymentId, wfKey);
            }

            if (manifest.Jobs is null)
            {
                return;
            }

            foreach (string jobKey in manifest.Jobs)
            {
                RegisterJobTarget(tenant, deploymentId, baseUri, draining, jobKey);
            }
        }

        void RegisterJobTarget(string tenant, string deploymentId, Uri baseUri, bool draining, string jobKey)
        {
            if (!draining)
            {
                this.endpointRegistry.RegisterJob(tenant, jobKey, baseUri);
            }

            if (!this.jobDeployments.TryGetValue((tenant, jobKey), out var list))
            {
                list = [];
                this.jobDeployments[(tenant, jobKey)] = list;
            }

            if (list.Contains(deploymentId, StringComparer.Ordinal))
            {
                return;
            }

            list.Add(deploymentId);
        }

        void RegisterWorkflowTarget(string tenant, string deploymentId, string wfKey)
        {
            if (!this.workflowDeployments.TryGetValue((tenant, wfKey), out var list))
            {
                list = [];
                this.workflowDeployments[(tenant, wfKey)] = list;
            }

            if (list.Contains(deploymentId, StringComparer.Ordinal))
            {
                return;
            }

            list.Add(deploymentId);
        }
    }

    private static bool CanRetainSyncConnection(NpgsqlDataSource source)
    {
        try
        {
            var builder = new NpgsqlConnectionStringBuilder(source.ConnectionString);
            return builder.Pooling && builder.MaxPoolSize >= 4;
        }
        catch (ArgumentException)
        {
            return true;
        }
    }

    private async ValueTask<bool> TryVerifyUnchangedTenantFingerprintAsync(
        string tenant,
        long expectedFingerprint)
    {
        if (!this.canRetainSyncConnection)
        {
            if (Volatile.Read(ref this.disposed) != 0)
            {
                return false;
            }

            try
            {
                await using var ephemeralConnScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, CancellationToken.None);
                var ephemeralConn = ephemeralConnScope.Connection;
                await using var ephemeralCmd = new NpgsqlCommand(TenantFingerprintSql, ephemeralConn);
                PgParamBuilder.For(ephemeralCmd.Parameters).Text(tenant);
                object? ephemeralScalar = await ephemeralCmd.ExecuteScalarAsync(CancellationToken.None);
                return ephemeralScalar is long ephemeralPacked && ephemeralPacked == expectedFingerprint;
            }
            catch (NpgsqlException)
            {
                return false;
            }
        }

        using var check = new FingerprintUse(this);
        if (Volatile.Read(ref this.disposed) != 0) return false;
        using var lease = await this.syncConnGate.AcquireAsync();
        try
        {
            if (Volatile.Read(ref this.disposed) != 0)
            {
                return false;
            }

            if (this.retainedSyncConn is null ||
                this.retainedSyncConn.FullState != ConnectionState.Open ||
                this.retainedFingerprintCmd is null)
            {
                await this.PrepareFingerprintAsync();
            }

            this.retainedTenantParam!.TypedValue = tenant;
            object? scalar = await this.retainedFingerprintCmd!.ExecuteScalarAsync(CancellationToken.None);
            return scalar is long packed && packed == expectedFingerprint;
        }
        catch (NpgsqlException)
        {
            await this.CloseFingerprintAsync();
            return false;
        }
    }

    private async ValueTask PrepareFingerprintAsync()
    {
        await this.CloseFingerprintAsync();
        this.retainedSyncConn = await WorkflowConnectionScope.OpenRetainedAsync(this.dataSource, CancellationToken.None);
        try
        {
            this.retainedFingerprintCmd = new NpgsqlCommand(TenantFingerprintSql, this.retainedSyncConn);
            this.retainedTenantParam = PgParamBuilder.For(this.retainedFingerprintCmd.Parameters).AddReusable<string>(NpgsqlTypes.NpgsqlDbType.Text, string.Empty);
            await this.retainedFingerprintCmd.PrepareAsync(CancellationToken.None);
        }
        catch
        {
            await this.CloseFingerprintAsync();
            throw;
        }
    }

    private async ValueTask CloseFingerprintAsync()
    {
        await using var connection = this.retainedSyncConn;
        await using var command = this.retainedFingerprintCmd;
        this.retainedSyncConn = null;
        this.retainedFingerprintCmd = null;
        this.retainedTenantParam = null;
    }

    /// <summary>
    /// The registry and every queued or running fingerprint read own a reference. If disposal
    /// times out, the last read closes the retained objects after releasing its mutex lease.
    /// </summary>
    [ResourcePrimitive]
    private readonly struct FingerprintUse : IDisposable
    {
        private readonly ServerDeploymentRegistry owner;

        internal FingerprintUse(ServerDeploymentRegistry owner, bool releaseOwner = false)
        {
            this.owner = owner;
            if (!releaseOwner) Interlocked.Increment(ref owner.fingerprintUsers);
        }

        public void Dispose()
        {
            if (Interlocked.Decrement(ref this.owner.fingerprintUsers) != 0) return;
            using var gate = this.owner.syncConnGate;
            using var connection = Interlocked.Exchange(ref this.owner.retainedSyncConn, null);
            using var command = Interlocked.Exchange(ref this.owner.retainedFingerprintCmd, null);
        }
    }

    private static string GetDeploymentWakeKey(string tenant) => DeploymentWakePrefix + tenant;

    private long GetTenantSyncGenerationLocked(string tenant) =>
        this.tenantSyncGenerations.TryGetValue(tenant, out long generation) ? generation : 0;

    private long GetTenantLocalEpochLocked(string tenant) =>
        this.tenantLocalEpochs.TryGetValue(tenant, out long epoch) ? epoch : 0;

    private void RecordCompletedTenantSyncLocked(
        string tenant,
        long syncedTicks,
        bool preSyncListening,
        long preSyncWakeEpoch,
        long preSyncLocalEpoch)
    {
        this.tenantSyncGenerations[tenant] = this.GetTenantSyncGenerationLocked(tenant) + 1;
        if (this.dirtyEndpointTenants.Contains(tenant))
        {
            this.tenantCleanSync.Remove(tenant);
            this.tenantLastSyncedTicks.Remove(tenant);
            return;
        }

        if (this.wakeNotifier is null)
        {
            if (this.GetTenantLocalEpochLocked(tenant) == preSyncLocalEpoch)
            {
                this.tenantLastSyncedTicks[tenant] = syncedTicks;
            }
            else
            {
                this.tenantLastSyncedTicks.Remove(tenant);
            }

            return;
        }

        string wakeKey = GetDeploymentWakeKey(tenant);
        if (preSyncListening &&
            this.wakeNotifier.IsListening &&
            this.wakeNotifier.ReadEpoch(wakeKey) == preSyncWakeEpoch &&
            this.GetTenantLocalEpochLocked(tenant) == preSyncLocalEpoch)
        {
            this.tenantCleanSync[tenant] = new TenantCleanSyncState(preSyncWakeEpoch, preSyncLocalEpoch);
            this.tenantLastSyncedTicks[tenant] = syncedTicks;
        }
        else
        {
            this.tenantCleanSync.Remove(tenant);
            this.tenantLastSyncedTicks.Remove(tenant);
        }
    }

    private bool IsTenantFreshForCachedResolution(string tenant)
    {
        if (this.AfterTenantSyncSnapshotForTesting is not null || Volatile.Read(ref this.disposed) != 0)
        {
            return false;
        }

        lock (this.refreshGate)
        {
            if (this.tenantRefreshes.TryGetValue(tenant, out var active) && active.Active)
            {
                return false;
            }
        }

        lock (this.routingGate)
        {
            if (this.dirtyEndpointTenants.Contains(tenant) || !this.tenantDbFingerprints.ContainsKey(tenant))
            {
                return false;
            }

            if (this.wakeNotifier is not null)
            {
                return this.wakeNotifier.IsListening &&
                    this.tenantCleanSync.TryGetValue(tenant, out var clean) &&
                    clean.LocalEpoch == this.GetTenantLocalEpochLocked(tenant) &&
                    this.wakeNotifier.ReadEpoch(GetDeploymentWakeKey(tenant)) == clean.WakeEpoch;
            }

            return this.tenantLastSyncedTicks.TryGetValue(tenant, out long lastTicks) &&
                Stopwatch.GetElapsedTime(lastTicks, this.TimestampProvider()) < SmallPoolFallbackTtl;
        }
    }

    private bool HasCachedWorkflowTarget(
        string tenant,
        string workflowName,
        int workflowVersion,
        string? deploymentOverride)
    {
        string wfKey = FormatVersionedKey(workflowName, workflowVersion);
        lock (this.routingGate)
        {
            if (!string.IsNullOrWhiteSpace(deploymentOverride))
            {
                return this.byId.ContainsKey((tenant, deploymentOverride));
            }

            if (!this.workflowDeployments.TryGetValue((tenant, wfKey), out var candidates))
            {
                return false;
            }

            for (int i = candidates.Count - 1; i >= 0; i--)
            {
                if (this.byId.TryGetValue((tenant, candidates[i]), out var dep) && !dep.Draining)
                {
                    return true;
                }
            }

            return false;
        }
    }

    private bool HasCachedJobTarget(
        string tenant,
        string jobName,
        int jobVersion,
        string? deploymentOverride)
    {
        string jobKey = FormatVersionedKey(jobName, jobVersion);
        lock (this.routingGate)
        {
            if (!string.IsNullOrWhiteSpace(deploymentOverride))
            {
                return this.byId.ContainsKey((tenant, deploymentOverride));
            }

            if (!this.jobDeployments.TryGetValue((tenant, jobKey), out var candidates))
            {
                return false;
            }

            for (int i = candidates.Count - 1; i >= 0; i--)
            {
                if (this.byId.TryGetValue((tenant, candidates[i]), out var dep) && !dep.Draining)
                {
                    return true;
                }
            }

            return false;
        }
    }

    private async ValueTask EnsureListenerReadyAsync()
    {
        if (this.wakeNotifier is null || Volatile.Read(ref this.disposed) != 0)
        {
            return;
        }

        lock (this.wakeScopeGate)
        {
            if (Volatile.Read(ref this.disposed) != 0)
            {
                return;
            }

            if (!this.wakeScopeAcquired)
            {
                this.wakeListenerScope = this.wakeNotifier.AcquireScope();
                this.wakeScopeAcquired = true;
            }
        }

        if (!this.wakeNotifier.IsListening)
        {
            await this.wakeNotifier.WaitUntilListeningOrDisabledAsync(TimeSpan.FromMilliseconds(250));
        }
    }

    private readonly record struct TenantCleanSyncState(long WakeEpoch, long LocalEpoch);

    private sealed class TenantRefreshState
    {
        public bool Active { get; set; }

        public bool Collecting { get; set; }

        public TaskCompletionSource<bool>? ActiveGeneration { get; set; }

        public TaskCompletionSource<bool>? NextGeneration { get; set; }
    }

    private static bool IsNewerDeployment(CachedDeployment candidate, CachedDeployment? current)
    {
        if (current is null)
        {
            return true;
        }

        int registeredCompare = candidate.RegisteredAt.CompareTo(current.RegisteredAt);
        return registeredCompare > 0
            || (registeredCompare == 0 && string.CompareOrdinal(candidate.DeploymentId, current.DeploymentId) > 0);
    }

    private sealed record CachedDeployment(
        string DeploymentId,
        string DeploymentName,
        Uri BaseUri,
        string GraphDigest,
        HandlerDiscoveryManifestV1 Manifest,
        Dictionary<string, WorkflowTransitionTable> Workflows,
        Dictionary<string, int> StateSchemaVersions,
        bool Draining,
        DateTimeOffset RegisteredAt)
    {
        /// <summary>Gets the job contract that the deployment states for each <c>name@version</c> key.</summary>
        public required Dictionary<string, JobContract> Contracts { get; init; }

        /// <summary>Gets the <c>name@version</c> keys of the jobs that the deployment serves.</summary>
        public required HashSet<string> ServedJobs { get; init; }

        /// <summary>Gets the route to this deployment for a step of one of its own runs.</summary>
        public required JobRoute.Routed RunRoute { get; init; }

        /// <summary>Gets the route to this deployment for a step of a run of another deployment.</summary>
        public required JobRoute.Routed OtherRoute { get; init; }
    }

    /// <summary>The schemas of one job contract. Two contracts match when all four strings are equal (DR-11).</summary>
    private readonly record struct JobContract(
        string RequestSchemaId,
        string RequestSchemaDigest,
        string ResultSchemaId,
        string ResultSchemaDigest);

    /// <summary>The position of one unfinished run, which decides the jobs that it can still reach.</summary>
    private readonly record struct RunPosition(
        string DeploymentId,
        string GraphDigest,
        string WorkflowName,
        int WorkflowVersion,
        string WorkflowKey,
        string? Node);

    private sealed record PinnedProgramContracts(ServerProgram Program, Dictionary<string, JobContract> Contracts);
}
