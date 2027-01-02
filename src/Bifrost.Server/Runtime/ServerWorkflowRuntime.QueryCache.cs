// =============================================================================
// <copyright file="ServerWorkflowRuntime.QueryCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.ComponentModel;
using Microsoft.Extensions.Caching.Hybrid;

namespace Bifrost.Server;

public sealed partial class ServerWorkflowRuntime
{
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
    /// short-L1 caching (<c>qry:</c> prefix: <c>IsFailSafeEnabled = false</c>, L2 skipped, backplane
    /// invalidation enabled) with post-commit eviction on every state-mutating run transition.
    /// Internal runtime callers continue calling <see cref="QueryWorkflowStateAsync"/> directly against
    /// PostgreSQL so cached observations never drive active commands or replay checks (U-13, U-17).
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

        return ObserveThroughCacheAsync(
            cache,
            new ObservedQueryState(this, tenant, workflowName, workflowVersion, scope),
            cancellationToken);
    }

    private static async ValueTask<ServerWorkflowSnapshot?> ObserveThroughCacheAsync(
        HybridCache cache,
        ObservedQueryState state,
        CancellationToken cancellationToken)
    {
        var key = FormatObservedQueryKey(state.Tenant, state.WorkflowName, state.WorkflowVersion, state.Scope);
        var entry = await cache.GetOrCreateAsync(
            key,
            state,
            static async (s, ct) => new ObservedWorkflowSnapshot(
                await s.Runtime.QueryWorkflowStateAsync(s.Tenant, s.WorkflowName, s.WorkflowVersion, s.Scope, ct)),
            cancellationToken: cancellationToken);
        return entry.Snapshot;
    }

    private ValueTask EvictObservedSnapshotAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope)
    {
        if (this.QueryCache is not { } cache)
        {
            return ValueTask.CompletedTask;
        }

        return cache.RemoveAsync(
            FormatObservedQueryKey(tenant, workflowName, workflowVersion, scope),
            CancellationToken.None);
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

        var task = cache.RemoveAsync(
            FormatObservedQueryKey(tenant, workflowName, workflowVersion, scope),
            CancellationToken.None);
        if (!task.IsCompletedSuccessfully)
        {
            this.Detached.Track(task.AsTask());
        }
    }

    private readonly record struct ObservedQueryState(
        ServerWorkflowRuntime Runtime,
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope);

    [ImmutableObject(true)]
    private sealed class ObservedWorkflowSnapshot(ServerWorkflowSnapshot? snapshot)
    {
        public ServerWorkflowSnapshot? Snapshot { get; } = snapshot;
    }
}
