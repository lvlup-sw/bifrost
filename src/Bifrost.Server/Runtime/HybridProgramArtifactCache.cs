// =============================================================================
// <copyright file="HybridProgramArtifactCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.ComponentModel;
using Bifrost.Caching;
using Bifrost.Durable.Workflow.Registry;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Server;

/// <summary>
/// <see cref="HybridCache"/>-backed implementation of <see cref="IProgramArtifactCache"/> for
/// <c>Bifrost.Server</c>. Stores Class C immutable program and schema-adapter canonical UTF-8 bytes
/// via <see cref="ImmutableCacheBytes"/> (<c>imm:prog:</c> / <c>imm:adpt:</c>, 1-minute local L1 cap
/// + 24-hour L2 TTL) and Class D.1 activation pointers (<c>ptr:</c>, 5-minute TTL, epoch-fenced and
/// post-commit invalidated via <see cref="HybridCache.RemoveAsync(string, CancellationToken)"/>).
/// Post-commit cache operations log failures and never fail committed PostgreSQL mutations.
/// </summary>
internal sealed class HybridProgramArtifactCache(HybridCache cache, ILogger? logger = null) : IProgramArtifactCache
{
    private static readonly Action<ILogger, string, string, Exception?> CacheOperationFailed =
        LoggerMessage.Define<string, string>(
            LogLevel.Warning,
            new EventId(3101, nameof(CacheOperationFailed)),
            "Best-effort program artifact cache {Operation} failed for key '{CacheKey}'.");

    private static readonly HybridCacheEntryOptions ImmutableArtifactOptions = new()
    {
        LocalCacheExpiration = TimeSpan.FromMinutes(1),
        Expiration = TimeSpan.FromHours(24),
    };

    private static readonly HybridCacheEntryOptions ImmutableProbeOptions = new()
    {
        LocalCacheExpiration = TimeSpan.FromMinutes(1),
        Expiration = TimeSpan.FromHours(24),
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    private static readonly HybridCacheEntryOptions PointerOptions = new()
    {
        LocalCacheExpiration = TimeSpan.FromMinutes(5),
        Expiration = TimeSpan.FromMinutes(5),
    };

    private static readonly HybridCacheEntryOptions PointerProbeOptions = new()
    {
        LocalCacheExpiration = TimeSpan.FromMinutes(5),
        Expiration = TimeSpan.FromMinutes(5),
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    private static readonly HybridCacheEntryOptions TenantEpochOptions = new()
    {
        LocalCacheExpiration = TimeSpan.FromMinutes(30),
        Expiration = TimeSpan.FromMinutes(30),
    };

    private static readonly HybridCacheEntryOptions TenantEpochProbeOptions = new()
    {
        LocalCacheExpiration = TimeSpan.FromMinutes(30),
        Expiration = TimeSpan.FromMinutes(30),
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    private readonly ILogger logger = logger ?? NullLogger.Instance;

    internal static string ProgramKey(string tenant, string graphDigest) =>
        $"imm:prog:v4:{tenant.Length}:{tenant}:{graphDigest}";

    internal static string AdapterKey(string tenant, string sourceSchemaDigest, string targetSchemaDigest) =>
        $"imm:adpt:v4:{tenant.Length}:{tenant}:{sourceSchemaDigest}:{targetSchemaDigest}";

    internal static string TenantEpochKey(string tenant) =>
        $"ptr:epoch:v4:{tenant.Length}:{tenant}";

    internal static string WorkflowOwnerKey(string tenant, string workflowName) =>
        $"ptr:owner:v4:{tenant.Length}:{tenant}:{workflowName}";

    internal static string ServicePointerKey(string tenant, ProgramService service) =>
        $"ptr:svc:v4:{tenant.Length}:{tenant}:{service.Schema.Length}:{service.Schema}:{service.Key}";

    internal static string ProgramRetirementKey(string tenant, string graphDigest) =>
        $"ptr:retire:v4:{tenant.Length}:{tenant}:{graphDigest}";

    /// <inheritdoc/>
    public async ValueTask<ReadOnlyMemory<byte>?> TryGetProgramBytesAsync(
        string tenant,
        string graphDigest,
        CancellationToken cancellationToken)
    {
        var cached = await cache.GetOrCreateAsync<ImmutableCacheBytes?>(
            ProgramKey(tenant, graphDigest),
            static _ => ValueTask.FromResult<ImmutableCacheBytes?>(null),
            ImmutableProbeOptions,
            cancellationToken: cancellationToken);
        return cached?.Bytes;
    }

    /// <inheritdoc/>
    public ValueTask SetProgramBytesAsync(
        string tenant,
        string graphDigest,
        ReadOnlyMemory<byte> utf8Bytes,
        CancellationToken cancellationToken) =>
        this.SetBestEffortAsync(
            ProgramKey(tenant, graphDigest),
            ImmutableCacheBytes.CopyFrom(utf8Bytes.Span),
            ImmutableArtifactOptions,
            cancellationToken);

    /// <inheritdoc/>
    public async ValueTask<ReadOnlyMemory<byte>?> TryGetAdapterBytesAsync(
        string tenant,
        string sourceSchemaDigest,
        string targetSchemaDigest,
        CancellationToken cancellationToken)
    {
        var cached = await cache.GetOrCreateAsync<ImmutableCacheBytes?>(
            AdapterKey(tenant, sourceSchemaDigest, targetSchemaDigest),
            static _ => ValueTask.FromResult<ImmutableCacheBytes?>(null),
            ImmutableProbeOptions,
            cancellationToken: cancellationToken);
        return cached?.Bytes;
    }

    /// <inheritdoc/>
    public ValueTask SetAdapterBytesAsync(
        string tenant,
        string sourceSchemaDigest,
        string targetSchemaDigest,
        ReadOnlyMemory<byte> utf8Bytes,
        CancellationToken cancellationToken) =>
        this.SetBestEffortAsync(
            AdapterKey(tenant, sourceSchemaDigest, targetSchemaDigest),
            ImmutableCacheBytes.CopyFrom(utf8Bytes.Span),
            ImmutableArtifactOptions,
            cancellationToken);

    /// <inheritdoc/>
    public async ValueTask<long> TryGetTenantEpochAsync(string tenant, CancellationToken cancellationToken)
    {
        var cached = await cache.GetOrCreateAsync<CachedTenantEpoch?>(
            TenantEpochKey(tenant),
            static _ => ValueTask.FromResult<CachedTenantEpoch?>(null),
            TenantEpochProbeOptions,
            cancellationToken: cancellationToken);
        return cached?.Epoch ?? 0L;
    }

    /// <inheritdoc/>
    public async ValueTask<(bool Found, ProgramService? Owner, long TenantEpoch)> TryGetWorkflowOwnerAsync(
        string tenant,
        string workflowName,
        CancellationToken cancellationToken)
    {
        long tenantEpoch = await this.TryGetTenantEpochAsync(tenant, cancellationToken);
        var cached = await cache.GetOrCreateAsync<CachedWorkflowOwner?>(
            WorkflowOwnerKey(tenant, workflowName),
            static _ => ValueTask.FromResult<CachedWorkflowOwner?>(null),
            PointerProbeOptions,
            cancellationToken: cancellationToken);
        if (cached is null || cached.Epoch < tenantEpoch)
        {
            return (false, null, tenantEpoch);
        }

        return cached.HasOwner && cached.Schema is not null && cached.Key is not null
            ? (true, new ProgramService(cached.Schema, cached.Key), tenantEpoch)
            : (true, null, tenantEpoch);
    }

    /// <inheritdoc/>
    public ValueTask SetWorkflowOwnerAsync(
        string tenant,
        string workflowName,
        ProgramService? owner,
        long epoch,
        CancellationToken cancellationToken)
    {
        var entry = owner is { } service
            ? new CachedWorkflowOwner(HasOwner: true, service.Schema, service.Key, epoch)
            : new CachedWorkflowOwner(HasOwner: false, Schema: null, Key: null, epoch);
        return this.SetBestEffortAsync(
            WorkflowOwnerKey(tenant, workflowName),
            entry,
            PointerOptions,
            cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask InvalidateActivationPointersAsync(
        string tenant,
        ProgramService service,
        ReadOnlyMemory<string> workflowNames,
        long epoch,
        CancellationToken cancellationToken)
    {
        await this.AdvanceTenantEpochBestEffortAsync(tenant, epoch, cancellationToken);
        await this.RemoveBestEffortAsync(ServicePointerKey(tenant, service), cancellationToken);
        for (int i = 0; i < workflowNames.Length; i++)
        {
            await this.RemoveBestEffortAsync(WorkflowOwnerKey(tenant, workflowNames.Span[i]), cancellationToken);
        }
    }

    /// <inheritdoc/>
    public async ValueTask<CachedServicePointer?> TryGetServicePointerAsync(
        string tenant,
        ProgramService service,
        CancellationToken cancellationToken,
        long? knownTenantEpoch = null)
    {
        long tenantEpoch = knownTenantEpoch ?? await this.TryGetTenantEpochAsync(tenant, cancellationToken);
        var pointer = await cache.GetOrCreateAsync<CachedServicePointer?>(
            ServicePointerKey(tenant, service),
            static _ => ValueTask.FromResult<CachedServicePointer?>(null),
            PointerProbeOptions,
            cancellationToken: cancellationToken);
        return pointer is not null && pointer.Epoch >= tenantEpoch ? pointer : null;
    }

    /// <inheritdoc/>
    public ValueTask SetServicePointerAsync(
        string tenant,
        ProgramService service,
        CachedServicePointer pointer,
        CancellationToken cancellationToken) =>
        this.SetBestEffortAsync(
            ServicePointerKey(tenant, service),
            pointer,
            PointerOptions,
            cancellationToken);

    /// <inheritdoc/>
    public async ValueTask InvalidateProgramRetirementAsync(
        string tenant,
        string graphDigest,
        long epoch,
        CancellationToken cancellationToken)
    {
        await this.AdvanceTenantEpochBestEffortAsync(tenant, epoch, cancellationToken);
        await this.RemoveBestEffortAsync(ProgramRetirementKey(tenant, graphDigest), cancellationToken);
    }

    private async ValueTask AdvanceTenantEpochBestEffortAsync(
        string tenant,
        long epoch,
        CancellationToken cancellationToken)
    {
        if (epoch <= 0)
        {
            return;
        }

        string epochKey = TenantEpochKey(tenant);
        try
        {
            long current = await this.TryGetTenantEpochAsync(tenant, cancellationToken);
            if (epoch > current)
            {
                await cache.SetAsync(epochKey, new CachedTenantEpoch(epoch), TenantEpochOptions, cancellationToken: cancellationToken);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            CacheOperationFailed(this.logger, "epoch-advance", epochKey, ex);
        }
    }

    private async ValueTask SetBestEffortAsync<T>(
        string key,
        T value,
        HybridCacheEntryOptions options,
        CancellationToken cancellationToken)
    {
        try
        {
            await cache.SetAsync(key, value, options, cancellationToken: cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            CacheOperationFailed(this.logger, "set", key, ex);
        }
    }

    private async ValueTask RemoveBestEffortAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            await cache.RemoveAsync(key, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            CacheOperationFailed(this.logger, "remove", key, ex);
        }
    }

    [ImmutableObject(true)]
    private sealed record CachedWorkflowOwner(bool HasOwner, string? Schema, string? Key, long Epoch);

    [ImmutableObject(true)]
    private sealed record CachedTenantEpoch(long Epoch);
}
