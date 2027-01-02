// =============================================================================
// <copyright file="HybridProgramArtifactCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.ComponentModel;
using Bifrost.Caching;
using Bifrost.Durable.Workflow.Registry;
using Microsoft.Extensions.Caching.Hybrid;

namespace Bifrost.Server;

/// <summary>
/// <see cref="HybridCache"/>-backed implementation of <see cref="IProgramArtifactCache"/> for
/// <c>Bifrost.Server</c>. Stores Class C immutable program and schema-adapter canonical UTF-8 bytes
/// via <see cref="ImmutableCacheBytes"/> (<c>imm:prog:</c> / <c>imm:adpt:</c>, 1-minute local L1 cap
/// + 24-hour L2 TTL) and Class D.1 activation pointers (<c>ptr:</c>, 5-minute TTL, post-commit
/// <see cref="HybridCache.RemoveAsync(string, CancellationToken)"/> backplane invalidation).
/// </summary>
internal sealed class HybridProgramArtifactCache(HybridCache cache) : IProgramArtifactCache
{
    private static readonly HybridCacheEntryOptions ReadOnlyProbeOptions = new()
    {
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableLocalCacheWrite
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    private static readonly HybridCacheEntryOptions ImmutableArtifactOptions = new()
    {
        LocalCacheExpiration = TimeSpan.FromMinutes(1),
        Expiration = TimeSpan.FromHours(24),
    };

    private static readonly HybridCacheEntryOptions PointerOptions = new()
    {
        Expiration = TimeSpan.FromMinutes(5),
    };

    internal static string ProgramKey(string tenant, string graphDigest) =>
        $"imm:prog:v4:{tenant.Length}:{tenant}:{graphDigest}";

    internal static string AdapterKey(string tenant, string sourceSchemaDigest, string targetSchemaDigest) =>
        $"imm:adpt:v4:{tenant.Length}:{tenant}:{sourceSchemaDigest}:{targetSchemaDigest}";

    internal static string WorkflowOwnerKey(string tenant, string workflowName) =>
        $"ptr:owner:v4:{tenant.Length}:{tenant}:{workflowName}";

    internal static string ServicePointerKey(string tenant, ProgramService service) =>
        $"ptr:svc:v4:{tenant.Length}:{tenant}:{service.Schema.Length}:{service.Schema}:{service.Key}";

    internal static string ProgramRetirementKey(string tenant, string graphDigest) =>
        $"ptr:retire:v4:{tenant.Length}:{tenant}:{graphDigest}";

    /// <inheritdoc/>
    public async ValueTask<byte[]?> TryGetProgramBytesAsync(
        string tenant,
        string graphDigest,
        CancellationToken cancellationToken)
    {
        var cached = await cache.GetOrCreateAsync<ImmutableCacheBytes?>(
            ProgramKey(tenant, graphDigest),
            static _ => ValueTask.FromResult<ImmutableCacheBytes?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);
        return cached is null ? null : cached.Span.ToArray();
    }

    /// <inheritdoc/>
    public ValueTask SetProgramBytesAsync(
        string tenant,
        string graphDigest,
        byte[] utf8Bytes,
        CancellationToken cancellationToken) =>
        cache.SetAsync(
            ProgramKey(tenant, graphDigest),
            ImmutableCacheBytes.CopyFrom(utf8Bytes),
            ImmutableArtifactOptions,
            cancellationToken: cancellationToken);

    /// <inheritdoc/>
    public async ValueTask<byte[]?> TryGetAdapterBytesAsync(
        string tenant,
        string sourceSchemaDigest,
        string targetSchemaDigest,
        CancellationToken cancellationToken)
    {
        var cached = await cache.GetOrCreateAsync<ImmutableCacheBytes?>(
            AdapterKey(tenant, sourceSchemaDigest, targetSchemaDigest),
            static _ => ValueTask.FromResult<ImmutableCacheBytes?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);
        return cached is null ? null : cached.Span.ToArray();
    }

    /// <inheritdoc/>
    public ValueTask SetAdapterBytesAsync(
        string tenant,
        string sourceSchemaDigest,
        string targetSchemaDigest,
        byte[] utf8Bytes,
        CancellationToken cancellationToken) =>
        cache.SetAsync(
            AdapterKey(tenant, sourceSchemaDigest, targetSchemaDigest),
            ImmutableCacheBytes.CopyFrom(utf8Bytes),
            ImmutableArtifactOptions,
            cancellationToken: cancellationToken);

    /// <inheritdoc/>
    public async ValueTask<(bool Found, ProgramService? Owner)> TryGetWorkflowOwnerAsync(
        string tenant,
        string workflowName,
        CancellationToken cancellationToken)
    {
        var cached = await cache.GetOrCreateAsync<CachedWorkflowOwner?>(
            WorkflowOwnerKey(tenant, workflowName),
            static _ => ValueTask.FromResult<CachedWorkflowOwner?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);
        if (cached is null)
        {
            return (false, null);
        }

        return cached.HasOwner && cached.Schema is not null && cached.Key is not null
            ? (true, new ProgramService(cached.Schema, cached.Key))
            : (true, null);
    }

    /// <inheritdoc/>
    public ValueTask SetWorkflowOwnerAsync(
        string tenant,
        string workflowName,
        ProgramService? owner,
        CancellationToken cancellationToken)
    {
        var entry = owner is { } service
            ? new CachedWorkflowOwner(HasOwner: true, service.Schema, service.Key)
            : new CachedWorkflowOwner(HasOwner: false, Schema: null, Key: null);
        return cache.SetAsync(
            WorkflowOwnerKey(tenant, workflowName),
            entry,
            PointerOptions,
            cancellationToken: cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask InvalidateActivationPointersAsync(
        string tenant,
        ProgramService service,
        ReadOnlyMemory<string> workflowNames,
        CancellationToken cancellationToken)
    {
        await cache.RemoveAsync(ServicePointerKey(tenant, service), cancellationToken);
        for (int i = 0; i < workflowNames.Length; i++)
        {
            await cache.RemoveAsync(WorkflowOwnerKey(tenant, workflowNames.Span[i]), cancellationToken);
        }
    }

    /// <inheritdoc/>
    public ValueTask<CachedServicePointer?> TryGetServicePointerAsync(
        string tenant,
        ProgramService service,
        CancellationToken cancellationToken) =>
        cache.GetOrCreateAsync<CachedServicePointer?>(
            ServicePointerKey(tenant, service),
            static _ => ValueTask.FromResult<CachedServicePointer?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

    /// <inheritdoc/>
    public ValueTask SetServicePointerAsync(
        string tenant,
        ProgramService service,
        CachedServicePointer pointer,
        CancellationToken cancellationToken) =>
        cache.SetAsync(
            ServicePointerKey(tenant, service),
            pointer,
            PointerOptions,
            cancellationToken: cancellationToken);

    /// <inheritdoc/>
    public ValueTask InvalidateProgramRetirementAsync(
        string tenant,
        string graphDigest,
        CancellationToken cancellationToken) =>
        cache.RemoveAsync(ProgramRetirementKey(tenant, graphDigest), cancellationToken);

    [ImmutableObject(true)]
    private sealed record CachedWorkflowOwner(bool HasOwner, string? Schema, string? Key);
}
