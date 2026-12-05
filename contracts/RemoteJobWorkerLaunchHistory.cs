using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads exact supervisor history for an authorized retained work receipt.</summary>
public interface IRemoteJobWorkerLaunchHistory
{
    /// <summary>Reads a bounded page after the exclusive launch number, or returns null if the receipt is unavailable.</summary>
    ValueTask<JobWorkerLaunchHistoryV1?> FindWorkerLaunchHistoryAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default);
}
