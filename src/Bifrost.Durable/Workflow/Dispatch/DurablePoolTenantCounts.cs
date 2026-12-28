using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>Authorizes disclosure of all tenant backlog and retained work counts in a physical pool, without a job.</summary>
public interface IRemotePoolTenantCountAccess
{
    /// <summary>Checks the current application's aggregate read grant for this actor, tenant, service and pool.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, string service, string physicalPool, CancellationToken cancellationToken);
}

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Registers the pool-only tenant census with an explicit aggregate disclosure policy.</summary>
    /// <typeparam name="TAccess">The policy that grants the census per service and pool.</typeparam>
    /// <param name="services">The host service collection.</param>
    /// <returns>The same collection.</returns>
    public static IServiceCollection AddBifrostDurablePoolTenantCounts<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemotePoolTenantCountAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IRemotePoolTenantCountAccess, TAccess>();
        services.TryAddScoped<IRemotePoolTenantCounts>(provider => new DurablePoolTenantCounts(DurableWorkflowRegistration.DataSource(provider),
            provider.GetRequiredService<PostgresAllocator>(), provider.GetRequiredService<WorkflowActivationCatalog>(),
            provider.GetRequiredService<DurableDispatchRoutes>(), provider.GetRequiredService<IRemotePoolTenantCountAccess>()));
        return services;
    }
}

/// <summary>Counts one tenant's work in a pool that a served activation of the service routes to.</summary>
/// <remarks>A pool that no current or retained graph of the service routes to returns null, so the service name is never only a label.</remarks>
internal sealed class DurablePoolTenantCounts(NpgsqlDataSource dataSource, PostgresAllocator allocator, WorkflowActivationCatalog catalog,
    DurableDispatchRoutes routes, IRemotePoolTenantCountAccess access) : IRemotePoolTenantCounts
{
    private readonly HashSet<string> servedPools = [.. routes.PoolsFor(catalog.Activations.Select(activation => activation.Manifest.GraphDigest)
        .ToHashSet(StringComparer.Ordinal))];

    public async ValueTask<PoolTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, string service, string physicalPool,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        _ = new OperationKey(physicalPool);
        if (service != catalog.Current.Manifest.Service || !this.servedPools.Contains(physicalPool) || !await access.AllowsAsync(principal, service, physicalPool, cancellationToken))
        {
            return null;
        }

        var counts = await DurableTenantCounts.ReadCountsAsync(dataSource, allocator, principal.TenantId, physicalPool, cancellationToken);
        return new(1, service, principal.TenantId, physicalPool, counts[0], counts[1], counts[2], counts[3], counts[4], counts[5], counts[6],
            counts[7], counts[8], counts[9], counts[10], counts[11]);
    }
}
