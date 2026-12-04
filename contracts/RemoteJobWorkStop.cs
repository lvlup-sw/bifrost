using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>The disposition of an exact retained work stop request.</summary>
public enum RemoteJobWorkStopStatus
{
    /// <summary>The stop has a committed receipt.</summary>
    Recorded,

    /// <summary>The work is unavailable to the current operator.</summary>
    NotFound,

    /// <summary>The work settled first or the decision differs from the original stop.</summary>
    Conflict,
}

/// <summary>The committed stop audit or the disposition of an unavailable request.</summary>
public sealed record RemoteJobWorkStop(RemoteJobWorkStopStatus Status, JobActionAuditV1? Audit = null);

/// <summary>Requests a stop for an exact work ID under the current operator grant.</summary>
public interface IRemoteJobWorkStop
{
    /// <summary>Records the stop or replays the exact original decision and reason.</summary>
    ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId,
        string reason, CancellationToken cancellationToken = default);
}

/// <summary>Stops retained work only at the outcome revision observed by the operator.</summary>
public interface IRemoteRevisionCheckedJobWorkStop : IRemoteJobWorkStop
{
    /// <summary>Atomically checks the wire revision before recording the stop, or replays its exact committed receipt.</summary>
    ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId,
        long expectedRevision, string reason, CancellationToken cancellationToken = default);
}
