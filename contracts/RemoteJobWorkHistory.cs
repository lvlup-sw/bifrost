using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads retained the committed work timeline under the current grant for an original retained work receipt.</summary>
public interface IRemoteJobWorkHistory
{
    /// <summary>Reads a bounded page after the exclusive transition revision.</summary>
    ValueTask<JobWorkHistoryV1?> FindWorkHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long after, int limit, CancellationToken cancellationToken = default);
}
