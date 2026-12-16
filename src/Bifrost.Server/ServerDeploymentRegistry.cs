// =============================================================================
// <copyright file="ServerDeploymentRegistry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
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
    private static readonly TimeSpan SmallPoolFallbackTtl = TimeSpan.FromMilliseconds(100);

    private static JsonSerializerOptions WireOptions => ServerWireJson.Options;

    private readonly NpgsqlDataSource dataSource;
    private readonly ServerHandlerEndpointRegistry endpointRegistry;
    private readonly HttpRemoteContinuationBindings remoteBindings;
    private readonly HttpClient discoveryClient;
    private readonly bool ownsClient;
    private readonly TimeSpan unaryTimeout;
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
    private readonly SemaphoreSlim syncConnGate = new(1, 1);
    private readonly Lock wakeScopeGate = new();
    private PostgresWakeNotifier.ListenerScope wakeListenerScope;
    private bool wakeScopeAcquired;
    private NpgsqlConnection? retainedSyncConn;
    private NpgsqlCommand? retainedFingerprintCmd;
    private NpgsqlParameter<string>? retainedTenantParam;
    private int disposed;
    private long endpointRebuildCount;
    private long databaseSyncQueryCount;

    internal Func<long> TimestampProvider { get; set; } = Stopwatch.GetTimestamp;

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
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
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

            var manifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(manifestJson, WireOptions);
            if (manifest is null)
            {
                continue;
            }

            var schemaVersions = JsonSerializer.Deserialize<Dictionary<string, int>>(schemasJson, WireOptions)
                ?? new Dictionary<string, int>(StringComparer.Ordinal);
            var compiled = CompileAllServices(manifest.ServiceDefinitionsJson, out _);
            this.ActivateInMemory(tenant, deploymentId, deploymentName, baseUri, graphDigest, manifest, compiled, schemaVersions, draining, registeredAt);
            (hydratedTenants ??= new HashSet<string>(StringComparer.Ordinal)).Add(tenant);
        }

        if (hydratedTenants is not null)
        {
            foreach (string hydratedTenant in hydratedTenants)
            {
                this.RebuildTenantActiveJobEndpoints(hydratedTenant);
            }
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
            throw new DeploymentPreflightException("Deployment BaseUri must be an absolute HTTP/2 URI.");
        }

        HandlerDiscoveryManifestV1 manifest = await this.FetchDiscoveryManifestAsync(request.BaseUri, cancellationToken);
        ValidateProtocolVersion(manifest);

        if (manifest.ServiceDefinitionsJson is null || manifest.ServiceDefinitionsJson.Count == 0)
        {
            throw new DeploymentPreflightException("Handler discovery manifest must advertise at least one portable ServiceDefinition JSON document.");
        }

        var compiledServices = CompileAllServices(manifest.ServiceDefinitionsJson, out string combinedDigest);
        var upcasterMap = ValidateUpcasterGraph(manifest.Upcasters);
        var effectiveSchemas = BuildEffectiveSchemaVersions(compiledServices, manifest.Upcasters, request.StateSchemaVersions);

        string deploymentId = !string.IsNullOrWhiteSpace(request.DeploymentId)
            ? request.DeploymentId.Trim()
            : $"dep-{SanitizeIdSegment(manifest.DeploymentName)}-{combinedDigest[..12]}";

        string normalizedBaseUri = NormalizeBaseUri(request.BaseUri);
        string manifestJson = JsonSerializer.Serialize(manifest, WireOptions);
        string schemasJson = JsonSerializer.Serialize(effectiveSchemas, WireOptions);
        string activatedName = manifest.DeploymentName;
        HandlerDiscoveryManifestV1 activatedManifest = manifest;
        IReadOnlyList<CompiledService> activatedServices = compiledServices;
        Dictionary<string, int> activatedSchemas = effectiveSchemas;
        DateTimeOffset registeredAt;
        bool draining = false;

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await using (var lockCmd = new NpgsqlCommand(
                "SELECT pg_advisory_xact_lock(hashtext('bifrost_server.deployment'), hashtext($1))",
                conn,
                tx))
            {
                lockCmd.Parameters.AddWithValue(tenant);
                await lockCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            await ValidateStateCompatibilityAgainstExistingAsync(tx, tenant, effectiveSchemas, upcasterMap, cancellationToken);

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
            existingCmd.Parameters.AddWithValue(tenant);
            existingCmd.Parameters.AddWithValue(deploymentId);
            existingCmd.Parameters.AddWithValue(manifestJson);
            existingCmd.Parameters.AddWithValue(schemasJson);

            bool exists = false;
            string? existingUri = null;
            string? existingDigest = null;
            DateTimeOffset existingAt = default;
            bool sameMetadata = false;
            string? persistedName = null;
            string? persistedManifestJson = null;
            string? persistedSchemasJson = null;
            await using (var reader = await existingCmd.ExecuteReaderAsync(cancellationToken))
            {
                if (await reader.ReadAsync(cancellationToken))
                {
                    exists = true;
                    existingUri = reader.GetString(0);
                    existingDigest = reader.GetString(1);
                    draining = reader.GetBoolean(2);
                    existingAt = await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
                    sameMetadata = reader.GetBoolean(4);
                    persistedName = reader.GetString(5);
                    persistedManifestJson = reader.GetString(6);
                    persistedSchemasJson = reader.GetString(7);
                }
            }

            if (exists)
            {
                if (!string.Equals(existingUri, normalizedBaseUri, StringComparison.Ordinal) ||
                    !string.Equals(existingDigest, combinedDigest, StringComparison.Ordinal))
                {
                    throw new DeploymentConflictException(
                        $"Deployment '{deploymentId}' is immutable and is already bound to '{existingUri}' (digest {existingDigest?[..12]}). Mint a new deployment ID for a new rollout.");
                }

                if (!sameMetadata)
                {
                    throw new DeploymentConflictException(
                        $"Deployment '{deploymentId}' is immutable and already advertises a different manifest or state schema set. Mint a new deployment ID for a new rollout.");
                }

                registeredAt = existingAt;
                if (persistedName is not null && persistedManifestJson is not null && persistedSchemasJson is not null)
                {
                    var loadedManifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(persistedManifestJson, WireOptions);
                    if (loadedManifest is not null)
                    {
                        activatedName = persistedName;
                        activatedManifest = loadedManifest;
                        activatedServices = CompileAllServices(loadedManifest.ServiceDefinitionsJson, out _);
                        activatedSchemas = JsonSerializer.Deserialize<Dictionary<string, int>>(persistedSchemasJson, WireOptions)
                            ?? effectiveSchemas;
                    }
                }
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
                insertCmd.Parameters.AddWithValue(tenant);
                insertCmd.Parameters.AddWithValue(deploymentId);
                insertCmd.Parameters.AddWithValue(manifest.DeploymentName);
                insertCmd.Parameters.AddWithValue(normalizedBaseUri);
                insertCmd.Parameters.AddWithValue(manifest.ProtocolVersion);
                insertCmd.Parameters.AddWithValue(combinedDigest);
                insertCmd.Parameters.AddWithValue(manifestJson);
                insertCmd.Parameters.AddWithValue(schemasJson);
                await using var insertedReader = await insertCmd.ExecuteReaderAsync(cancellationToken);
                _ = await insertedReader.ReadAsync(cancellationToken);
                registeredAt = await insertedReader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
            }

            await tx.CommitAsync(cancellationToken);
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
        return (await this.GetDeploymentStatusAsync(tenant, deploymentId, cancellationToken))!;
    }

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

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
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
            cmd.Parameters.AddWithValue(tenant);
            cmd.Parameters.AddWithValue(deploymentId);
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

        this.RebuildTenantActiveJobEndpoints(tenant);
        return await this.GetDeploymentStatusAsync(tenant, deploymentId, cancellationToken);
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

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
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
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(deploymentId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return await ReadDeploymentStatusRowAsync(tenant, reader, cancellationToken);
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

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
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
            conn);
        cmd.Parameters.AddWithValue(tenant);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(await ReadDeploymentStatusRowAsync(tenant, reader, cancellationToken));
        }

        return list;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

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

        if (this.syncConnGate.Wait(TimeSpan.FromSeconds(2)))
        {
            try
            {
                this.retainedFingerprintCmd?.Dispose();
                this.retainedFingerprintCmd = null;
                this.retainedSyncConn?.Dispose();
                this.retainedSyncConn = null;
            }
            finally
            {
                this.syncConnGate.Release();
            }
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
            await this.SyncTenantFromDatabaseAsync(tenant, cancellationToken);
        }

        return this.TryResolveJobDeploymentForNewStart(tenant, jobName, jobVersion, deploymentOverride);
    }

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
    }

    private async Task RunTenantRefreshLoopAsync(
        string tenant,
        TenantRefreshState state)
    {
        while (true)
        {
            await Task.Yield();

            TaskCompletionSource<bool> currentTcs;
            lock (this.refreshGate)
            {
                state.Collecting = false;
                currentTcs = state.ActiveGeneration!;
            }

            try
            {
                await this.SyncTenantOnceFromDatabaseAsync(tenant);
                currentTcs.TrySetResult(true);
            }
            catch (Exception error)
            {
                currentTcs.TrySetException(error);
                _ = currentTcs.Task.Exception;
            }

            lock (this.refreshGate)
            {
                if (state.NextGeneration is { } nextGen)
                {
                    state.ActiveGeneration = nextGen;
                    state.NextGeneration = null;
                    state.Collecting = true;
                    continue;
                }

                state.Active = false;
                this.tenantRefreshes.Remove(tenant);
                return;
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
        await using var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
        await using (var headCmd = new NpgsqlCommand(
            """
            SELECT deployment_id, draining, hashtextextended(deployment_id, CASE WHEN draining THEN 1 ELSE 0 END)
            FROM bifrost_server.deployment
            WHERE tenant = $1
            ORDER BY registered_at ASC
            """,
            conn))
        {
            headCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = tenant });
            await using var reader = await headCmd.ExecuteReaderAsync(CancellationToken.None);
            while (await reader.ReadAsync(CancellationToken.None))
            {
                string depId = reader.GetString(0);
                bool draining = reader.GetBoolean(1);
                long rowHash = reader.GetInt64(2);
                rowCount++;
                xorHash ^= rowHash;
                lock (this.routingGate)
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
            loadCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = tenant });
            loadCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = missingIds.ToArray() });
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

                var manifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(manifestJson, WireOptions);
                if (manifest is null)
                {
                    continue;
                }

                var schemaVersions = JsonSerializer.Deserialize<Dictionary<string, int>>(schemasJson, WireOptions)
                    ?? new Dictionary<string, int>(StringComparer.Ordinal);
                var compiled = CompileAllServices(manifest.ServiceDefinitionsJson, out _);
                this.ActivateInMemory(tenant, depId, depName, baseUri, graphDigest, manifest, compiled, schemaVersions, draining, registeredAt);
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

        if (loadedAllMissing)
        {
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
        }
    }

    private bool ShouldSyncTenantFromDatabase() => this.dataSource is not null;

    private void RebuildTenantActiveJobEndpoints(string tenant)
    {
        Interlocked.Increment(ref this.endpointRebuildCount);
        lock (this.routingGate)
        {
            foreach (var ((jobTenant, jobKey), candidates) in this.jobDeployments)
            {
                if (!string.Equals(jobTenant, tenant, StringComparison.Ordinal))
                {
                    continue;
                }

                for (int i = candidates.Count - 1; i >= 0; i--)
                {
                    if (this.byId.TryGetValue((tenant, candidates[i]), out var dep) && !dep.Draining)
                    {
                        this.endpointRegistry.RegisterJob(tenant, jobKey, dep.BaseUri);
                        break;
                    }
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

            if (this.workflowDeployments.TryGetValue((tenant, wfKey), out var candidates))
            {
                for (int i = candidates.Count - 1; i >= 0; i--)
                {
                    string candidateId = candidates[i];
                    if (this.byId.TryGetValue((tenant, candidateId), out var dep) && !dep.Draining)
                    {
                        dep.Workflows.TryGetValue(wfKey, out transitionTable);
                        deploymentId = dep.DeploymentId;
                        graphDigest = dep.GraphDigest;
                        return true;
                    }
                }

                if (candidates.Count > 0)
                {
                    throw new DeploymentConflictException(
                        $"All registered deployments for workflow '{wfKey}' in tenant '{tenant}' are currently draining.");
                }
            }
        }

        deploymentId = string.Empty;
        graphDigest = string.Empty;
        transitionTable = null;
        return false;
    }

    internal string? TryResolveJobDeploymentForNewStart(string tenant, string jobName, int jobVersion, string? deploymentOverride)
    {
        string jobKey = FormatVersionedKey(jobName, jobVersion);
        lock (this.routingGate)
        {
            if (!string.IsNullOrWhiteSpace(deploymentOverride))
            {
                if (this.byId.TryGetValue((tenant, deploymentOverride), out var explicitDep) && explicitDep.Draining)
                {
                    throw new DeploymentConflictException(
                        $"Deployment '{deploymentOverride}' is draining and does not accept new job admissions.");
                }

                return deploymentOverride;
            }

            if (this.jobDeployments.TryGetValue((tenant, jobKey), out var candidates))
            {
                for (int i = candidates.Count - 1; i >= 0; i--)
                {
                    string candidateId = candidates[i];
                    if (this.byId.TryGetValue((tenant, candidateId), out var dep) && !dep.Draining)
                    {
                        return dep.DeploymentId;
                    }
                }

                if (candidates.Count > 0)
                {
                    throw new DeploymentConflictException(
                        $"All registered deployments for job '{jobKey}' in tenant '{tenant}' are currently draining.");
                }
            }
        }

        return deploymentOverride;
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
        DateTimeOffset? drainedAt = await reader.IsDBNullAsync(6, cancellationToken)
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

    private static List<CompiledService> CompileAllServices(IReadOnlyList<string> serviceJsons, out string combinedDigest)
    {
        var compiled = new List<CompiledService>(serviceJsons.Count);
        for (int i = 0; i < serviceJsons.Count; i++)
        {
            var result = ServiceCompiler.CompileJson(serviceJsons[i]);
            if (!result.IsSuccess || result.Service is null)
            {
                string diagnostics = string.Join("; ", result.Diagnostics.Select(d => $"{d.Code} at {d.Path}: {d.Message}"));
                throw new DeploymentPreflightException($"Portable ServiceDefinition[{i}] failed CompileJson validation: {diagnostics}");
            }

            compiled.Add(result.Service);
        }

        if (compiled.Count == 1)
        {
            combinedDigest = compiled[0].Digest;
        }
        else
        {
            string joined = string.Join("\n", compiled.Select(c => c.Digest).Order(StringComparer.Ordinal));
            byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(joined));
            combinedDigest = Convert.ToHexStringLower(hash);
        }

        return compiled;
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
                if (!versions.TryGetValue(upcaster.SchemaId, out int current) || upcaster.ToVersion > current)
                {
                    versions[upcaster.SchemaId] = upcaster.ToVersion;
                }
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
        using var req = new HttpRequestMessage(HttpMethod.Get, discoveryUri)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        BifrostServerTelemetry.InjectTraceContext(req, activity, out _, out _);

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(this.unaryTimeout);
        var effectiveToken = timeoutCts.Token;

        try
        {
            using var resp = await this.discoveryClient.SendAsync(req, effectiveToken);
            if (!resp.IsSuccessStatusCode)
            {
                throw new DeploymentPreflightException(
                    $"Worker discovery endpoint '{discoveryUri}' returned HTTP {(int)resp.StatusCode}.");
            }

            await using var stream = await resp.Content.ReadAsStreamAsync(effectiveToken);
            return await JsonSerializer.DeserializeAsync<HandlerDiscoveryManifestV1>(stream, WireOptions, effectiveToken)
                ?? throw new DeploymentPreflightException("Worker discovery endpoint returned a null manifest.");
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Worker discovery endpoint '{discoveryUri}' exceeded unary timeout ({this.unaryTimeout}).",
                ex);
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
            depCmd.Parameters.AddWithValue(tenant);
            await using var reader = await depCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var map = JsonSerializer.Deserialize<Dictionary<string, int>>(reader.GetString(0), WireOptions);
                if (map is not null)
                {
                    foreach (var kv in map)
                    {
                        priorVersions.Add((kv.Key, kv.Value));
                    }
                }
            }
        }

        await using (var runCmd = new NpgsqlCommand(
            """
            SELECT DISTINCT COALESCE(cp.state_envelope->>'schemaId', cp.state_envelope->>'s'),
                            COALESCE((cp.state_envelope->>'schemaVersion')::integer, (cp.state_envelope->>'v')::integer)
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
            runCmd.Parameters.AddWithValue(tenant);
            await using var reader = await runCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!await reader.IsDBNullAsync(0, cancellationToken) && !await reader.IsDBNullAsync(1, cancellationToken))
                {
                    priorVersions.Add((reader.GetString(0), reader.GetInt32(1)));
                }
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
                if (!string.IsNullOrWhiteSpace(binding.JsonPointer))
                {
                    this.remoteBindings.RegisterJsonPointerHint(tenant, deploymentId, binding.BindingId, binding.JsonPointer);
                }
            }
        }

        if (manifest.WorkflowStarts is not null)
        {
            foreach (var startDescriptor in manifest.WorkflowStarts)
            {
                this.remoteBindings.RegisterWorkflowStartDescriptor(tenant, deploymentId, startDescriptor);
            }
        }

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
                registeredAt);

            foreach (string wfKey in wfTables.Keys)
            {
                if (!this.workflowDeployments.TryGetValue((tenant, wfKey), out var list))
                {
                    list = [];
                    this.workflowDeployments[(tenant, wfKey)] = list;
                }

                if (!list.Contains(deploymentId, StringComparer.Ordinal))
                {
                    list.Add(deploymentId);
                }
            }

            if (manifest.Jobs is not null)
            {
                foreach (string jobKey in manifest.Jobs)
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

                    if (!list.Contains(deploymentId, StringComparer.Ordinal))
                    {
                        list.Add(deploymentId);
                    }
                }
            }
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
                await using var ephemeralConn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
                await using var ephemeralCmd = new NpgsqlCommand(TenantFingerprintSql, ephemeralConn);
                ephemeralCmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = tenant });
                object? ephemeralScalar = await ephemeralCmd.ExecuteScalarAsync(CancellationToken.None);
                return ephemeralScalar is long ephemeralPacked && ephemeralPacked == expectedFingerprint;
            }
            catch (NpgsqlException)
            {
                return false;
            }
        }

        await this.syncConnGate.WaitAsync(CancellationToken.None);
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
                if (this.retainedFingerprintCmd is not null)
                {
                    await this.retainedFingerprintCmd.DisposeAsync();
                    this.retainedFingerprintCmd = null;
                }

                if (this.retainedSyncConn is not null)
                {
                    await this.retainedSyncConn.DisposeAsync();
                    this.retainedSyncConn = null;
                }

                var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
                var cmd = new NpgsqlCommand(TenantFingerprintSql, conn);
                try
                {
                    var param = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = string.Empty };
                    cmd.Parameters.Add(param);
                    await cmd.PrepareAsync(CancellationToken.None);
                    this.retainedSyncConn = conn;
                    this.retainedFingerprintCmd = cmd;
                    this.retainedTenantParam = param;
                }
                catch (Exception)
                {
                    await cmd.DisposeAsync();
                    await conn.DisposeAsync();
                    throw;
                }
            }

            this.retainedTenantParam!.TypedValue = tenant;
            object? scalar = await this.retainedFingerprintCmd!.ExecuteScalarAsync(CancellationToken.None);
            return scalar is long packed && packed == expectedFingerprint;
        }
        catch (NpgsqlException)
        {
            if (this.retainedFingerprintCmd is not null)
            {
                await this.retainedFingerprintCmd.DisposeAsync();
                this.retainedFingerprintCmd = null;
            }

            if (this.retainedSyncConn is not null)
            {
                await this.retainedSyncConn.DisposeAsync();
                this.retainedSyncConn = null;
            }

            return false;
        }
        finally
        {
            if (Volatile.Read(ref this.disposed) != 0)
            {
                if (this.retainedFingerprintCmd is not null)
                {
                    await this.retainedFingerprintCmd.DisposeAsync();
                    this.retainedFingerprintCmd = null;
                }

                if (this.retainedSyncConn is not null)
                {
                    await this.retainedSyncConn.DisposeAsync();
                    this.retainedSyncConn = null;
                }
            }

            this.syncConnGate.Release();
        }
    }

    private static string GetDeploymentWakeKey(string tenant) => DeploymentWakePrefix + tenant;

    private long GetTenantLocalEpochLocked(string tenant) =>
        this.tenantLocalEpochs.TryGetValue(tenant, out long epoch) ? epoch : 0;

    private void RecordCompletedTenantSyncLocked(
        string tenant,
        long syncedTicks,
        bool preSyncListening,
        long preSyncWakeEpoch,
        long preSyncLocalEpoch)
    {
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

    private sealed record CachedDeployment(
        string DeploymentId,
        string DeploymentName,
        Uri BaseUri,
        string GraphDigest,
        HandlerDiscoveryManifestV1 Manifest,
        Dictionary<string, WorkflowTransitionTable> Workflows,
        Dictionary<string, int> StateSchemaVersions,
        bool Draining,
        DateTimeOffset RegisteredAt);
}
