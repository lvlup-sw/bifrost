using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads retained dependency ownership and committed transitions under the current grant for an original retained work receipt.</summary>
public interface IRemoteJobDependencyHistory
{
    /// <summary>Reads a bounded page after the exclusive transition revision.</summary>
    ValueTask<JobDependencyHistoryV1?> FindDependencyHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default);
}
