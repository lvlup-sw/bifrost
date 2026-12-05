using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads external wait evidence under the current grant for an original retained work receipt.</summary>
public interface IRemoteExternalWaitHistory
{
    /// <summary>Reads a bounded page after the exclusive launch number.</summary>
    ValueTask<JobExternalWaitHistoryV1?> FindWaitHistoryAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        long afterLaunch, int limit, CancellationToken cancellationToken = default);
}
