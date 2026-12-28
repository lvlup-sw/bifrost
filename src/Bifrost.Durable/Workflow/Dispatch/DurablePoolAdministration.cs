using System.Data;

using Bifrost.Collections;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Workflow;

/// <summary>Changes the stored policy of a provisioned physical pool through the trusted deployment host.</summary>
public static class DurablePoolAdministration
{
    /// <summary>Replaces the virtual-priority offsets stored for a physical pool.</summary>
    /// <remarks>
    /// <para>
    /// Register the replacement on every route of the pool on the deployment host first, then call this method from that
    /// host. Reservations that are already pending keep the virtual time they got at reservation; new reservations use the
    /// replacement offsets. A live host that still declares the old offsets refuses admission to the pool with the
    /// priority topology error until it is replaced.
    /// </para>
    /// <para>
    /// Only <see cref="DurableVirtualPriority.InteractiveBoost"/> and <see cref="DurableVirtualPriority.BatchPenalty"/> can
    /// change. The method refuses a pool that is not configured yet, that is first-in-first-out or uses absolute priorities,
    /// and a change of <see cref="DurableVirtualPriority.PoolWide"/>. A call with the stored offsets changes nothing.
    /// </para>
    /// </remarks>
    /// <param name="services">The deployment host's service provider.</param>
    /// <param name="pool">The physical pool.</param>
    /// <param name="replacement">The offsets that the deployment host declares for the pool.</param>
    /// <param name="cancellationToken">Cancels the change before it commits.</param>
    /// <returns>A task that completes when the change commits.</returns>
    public static async Task ChangeBifrostPoolOrderingAsync(this IServiceProvider services, string pool,
        DurableVirtualPriority replacement, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentNullException.ThrowIfNull(replacement);
        await ChangeAsync(services.GetRequiredService<DurableDispatchRoutes>(), DurableWorkflowRegistration.DataSource(services),
            pool, replacement, cancellationToken);
    }

    internal static async Task ChangeAsync(DurableDispatchRoutes routes, NpgsqlDataSource source, string pool,
        DurableVirtualPriority replacement, CancellationToken cancellationToken)
    {
        var limits = routes.LimitsInPool(pool).ToArray();
        if (limits.Length == 0 || limits.Any(replacement, static (replacement, route) => route.FirstInFirstOut || route.VirtualPriority != replacement))
        {
            throw new InvalidOperationException("Register the replacement ordering on every route of the pool on the deployment host before changing it.");
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var result = await PostgresAllocator.ChangePoolOrderingAsync(transaction, pool, replacement, cancellationToken);
        switch (result)
        {
            case PoolOrderingChange.NotConfigured:
                throw new InvalidOperationException("The physical pool is not provisioned yet. Admit work once before changing its ordering.");
            case PoolOrderingChange.NotVirtual:
                throw new InvalidOperationException("Only a pool that already uses virtual priority can change its ordering offsets.");
            case PoolOrderingChange.ScopeChanged:
                throw new InvalidOperationException("A pool ordering change cannot change PoolWide. Use a new physical pool.");
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
    }
}
