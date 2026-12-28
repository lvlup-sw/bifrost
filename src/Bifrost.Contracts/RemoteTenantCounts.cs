using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>Reads aggregate backlog and retained work for a principal's exact tenant and authorized physical pool.</summary>
/// <remarks>
/// The census is pool-wide: it counts every job routed to the physical pool. To count or cap one job on its own, route it
/// to its own physical pool.
/// </remarks>
public interface IRemoteTenantCounts
{
    /// <summary>Returns a single committed snapshot, or null when the actor lacks a pool-wide census grant.</summary>
    ValueTask<JobTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        CancellationToken cancellationToken = default);
}

/// <summary>Reads the same pool-wide census as <see cref="IRemoteTenantCounts"/> without naming a job.</summary>
public interface IRemotePoolTenantCounts
{
    /// <summary>Returns a single committed snapshot, or null when the actor lacks a census grant for the service and pool.</summary>
    ValueTask<PoolTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, string service, string physicalPool,
        CancellationToken cancellationToken = default);
}
