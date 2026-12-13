using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>The final outcome an operator records for retained work that waits in review.</summary>
public enum RemoteJobReviewOutcome
{
    /// <summary>Records <c>Failed</c>, so the dispatch's failure edge runs.</summary>
    Failed,

    /// <summary>Records <c>Cancelled</c>, so the dispatch's cancel edge runs.</summary>
    Cancelled,
}

/// <summary>The disposition of an exact review resolution request.</summary>
public enum RemoteJobWorkReviewResolutionStatus
{
    /// <summary>The resolution has a committed receipt.</summary>
    Recorded,

    /// <summary>The work is unavailable to the current operator.</summary>
    NotFound,

    /// <summary>The revision differs, a launch of the work is still open, or the decision differs from the original request.</summary>
    Conflict,

    /// <summary>The work does not wait in review, has an effect case, or was already replaced.</summary>
    Ineligible,
}

/// <summary>The committed resolution audit or the disposition of a refused request.</summary>
public sealed record RemoteJobWorkReviewResolution(RemoteJobWorkReviewResolutionStatus Status, JobActionAuditV1? Audit = null);

/// <summary>Ends retained work that waits in review and has no effect case, under the current operator grant.</summary>
public interface IRemoteJobWorkReviewResolution
{
    /// <summary>Records the outcome at the observed review revision, or replays the exact original decision.</summary>
    ValueTask<RemoteJobWorkReviewResolution> ResolveReviewAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId,
        long expectedRevision, RemoteJobReviewOutcome outcome, string reason, CancellationToken cancellationToken = default);
}
