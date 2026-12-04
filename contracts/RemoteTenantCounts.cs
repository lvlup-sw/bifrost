using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads aggregate backlog and retained work for a principal's exact tenant and authorized physical pool.</summary>
public interface IRemoteTenantCounts
{
    /// <summary>Returns a single committed snapshot, or null when the actor lacks a pool-wide census grant.</summary>
    ValueTask<JobTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        CancellationToken cancellationToken = default);
}
