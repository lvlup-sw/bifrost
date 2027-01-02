// =============================================================================
// <copyright file="ServerWorkflowRuntime.QueryCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.ComponentModel;
using Bifrost.Caching;
using BitFaster.Caching;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.Logging;

namespace Bifrost.Server;

public sealed partial class ServerWorkflowRuntime
{
    private static readonly Action<ILogger, string, Exception?> ObservedQueryEvictionFailed =
        LoggerMessage.Define<string>(
            LogLevel.Warning,
            new EventId(3102, nameof(ObservedQueryEvictionFailed)),
            "Best-effort post-commit eviction failed for observed query key '{CacheKey}'.");

    private static readonly HybridCacheEntryOptions ObservedQueryEntryOptions = new()
    {
        Expiration = TimeSpan.FromSeconds(10),
        LocalCacheExpiration = TimeSpan.FromSeconds(10),
    };

    private readonly ICache<string, long> observedEvictionEpochs = BoundedCache.Lru<string, long>(16_384);
    private long nextObservedEvictionEpoch;

    /// <summary>
    /// Gets the optional <see cref="HybridCache"/> backing external-only <c>:query</c> snapshot
    /// observation (Class D.2). When <see langword="null"/>, <see cref="ObserveWorkflowStateAsync"/>
    /// reads PostgreSQL directly through <see cref="QueryWorkflowStateAsync"/>.
    /// </summary>
    internal HybridCache? QueryCache { get; init; }

    /// <summary>Formats the Class D.2 <c>qry:</c> cache key for an external run observation.</summary>
    internal static string FormatObservedQueryKey(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope) =>
        $"qry:run:{tenant.Length}:{tenant}:{workflowName.Length}:{workflowName}:{workflowVersion}:{scope}";

    /// <summary>
    /// Reads the latest committed <c>U-7</c> snapshot for external HTTP <c>:query</c> observers only.
    /// When <see cref="QueryCache"/> is wired via DI, coalesces concurrent identical polls through
    /// short-L1 caching (<c>qry:</c> prefix: explicit 10-second local bound across all providers,
    /// <c>IsFailSafeEnabled = false</c>, L2 skipped and backplane invalidation enabled under FusionCache)
    /// with monotonic eviction-epoch fencing and best-effort post-commit eviction on every state-mutating
    /// run transition. Internal runtime callers continue calling <see cref="QueryWorkflowStateAsync"/>
    /// directly against PostgreSQL so cached observations never drive active commands or replay checks (U-13, U-17).
    /// </summary>
    internal ValueTask<ServerWorkflowSnapshot?> ObserveWorkflowStateAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);

        if (this.QueryCache is not { } cache)
        {
            return this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
        }

        string key = FormatObservedQueryKey(tenant, workflowName, workflowVersion, scope);
        return this.ObserveThroughCacheAsync(
            cache,
            new ObservedQueryState(this, key, tenant, workflowName, workflowVersion, scope),
            cancellationToken);
    }

    private async ValueTask<ServerWorkflowSnapshot?> ObserveThroughCacheAsync(
        HybridCache cache,
        ObservedQueryState state,
        CancellationToken cancellationToken)
    {
        var entry = await cache.GetOrCreateAsync(
            state.Key,
            state,
            static async (s, ct) =>
            {
                long startEpoch = s.Runtime.ReadObservedEvictionEpoch(s.Key);
                var snapshot = await s.Runtime.QueryWorkflowStateAsync(s.Tenant, s.WorkflowName, s.WorkflowVersion, s.Scope, ct);
                return new ObservedWorkflowSnapshot(snapshot, startEpoch);
            },
            ObservedQueryEntryOptions,
            cancellationToken: cancellationToken);
        if (entry.EvictionEpoch >= this.ReadObservedEvictionEpoch(state.Key))
        {
            return entry.Snapshot;
        }

        await this.RemoveObservedKeyBestEffortAsync(cache, state.Key);
        return await this.QueryWorkflowStateAsync(state.Tenant, state.WorkflowName, state.WorkflowVersion, state.Scope, cancellationToken);
    }

    private async ValueTask EvictObservedSnapshotAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope)
    {
        if (this.QueryCache is not { } cache)
        {
            return;
        }

        string key = FormatObservedQueryKey(tenant, workflowName, workflowVersion, scope);
        this.BumpObservedEvictionEpoch(key);
        await this.RemoveObservedKeyBestEffortAsync(cache, key);
    }

    private void EvictObservedSnapshotDetached(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope)
    {
        if (this.QueryCache is not { } cache)
        {
            return;
        }

        string key = FormatObservedQueryKey(tenant, workflowName, workflowVersion, scope);
        this.BumpObservedEvictionEpoch(key);
        var task = this.RemoveObservedKeyBestEffortAsync(cache, key);
        if (!task.IsCompletedSuccessfully)
        {
            this.Detached.Track(task.AsTask());
        }
    }

    private async ValueTask RemoveObservedKeyBestEffortAsync(HybridCache cache, string key)
    {
        try
        {
            await cache.RemoveAsync(key, CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ObservedQueryEvictionFailed(this.Logger, key, ex);
        }
    }

    private long ReadObservedEvictionEpoch(string key) =>
        this.observedEvictionEpochs.TryGet(key, out long epoch) ? epoch : 0L;

    private void BumpObservedEvictionEpoch(string key)
    {
        long next = Interlocked.Increment(ref this.nextObservedEvictionEpoch);
        this.observedEvictionEpochs.AddOrUpdate(key, next);
    }

    private readonly record struct ObservedQueryState(
        ServerWorkflowRuntime Runtime,
        string Key,
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope);

    [ImmutableObject(true)]
    private sealed class ObservedWorkflowSnapshot(ServerWorkflowSnapshot? snapshot, long evictionEpoch)
    {
        public ServerWorkflowSnapshot? Snapshot { get; } = snapshot;

        public long EvictionEpoch { get; } = evictionEpoch;
    }
}
