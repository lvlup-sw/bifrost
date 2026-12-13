using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>The committed ancestry of an exact replacement work receipt.</summary>
public sealed record JobRerunLineageV1(int SchemaVersion, JobKeyV1 Job, Guid WorkId, Guid ParentWorkId, Guid RootWorkId);

/// <summary>Reads a retained replacement's lineage under the current caller's scope.</summary>
public interface IRemoteJobRerunLineage
{
    /// <summary>Returns the ancestry when the replacement and its ancestors remain visible.</summary>
    ValueTask<JobRerunLineageV1?> FindRerunLineageAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        CancellationToken cancellationToken = default);
}

/// <summary>The exact revision and reason of an operator's request to replace effect-free work.</summary>
public sealed record JobEffectFreeRerunRequestV1(long ExpectedRevision, string Reason);

/// <summary>The durable result of one committed replacement decision.</summary>
public sealed record JobEffectFreeRerunReceiptV1(int SchemaVersion, JobKeyV1 Job, Guid ParentWorkId, Guid ChildWorkId,
    Guid DecisionId, long CommittedParentRevision);

/// <summary>The carried disposition of a scoped effect-free replacement command.</summary>
public enum RemoteJobEffectFreeRerunStatus
{
    /// <summary>The decision owns an exact replacement receipt.</summary>
    Recorded,

    /// <summary>The original work or current authority is unavailable.</summary>
    NotFound,

    /// <summary>The review revision or decision identity differs.</summary>
    Conflict,

    /// <summary>The retained work does not meet the effect-free replacement policy.</summary>
    Ineligible,

    /// <summary>The original admission deadline has elapsed.</summary>
    DeadlineElapsed,

    /// <summary>The allocator did not have capacity for the replacement.</summary>
    Full,
}

/// <summary>The result of requesting a replacement by its retained parent work ID.</summary>
public sealed record RemoteJobEffectFreeRerun(RemoteJobEffectFreeRerunStatus Status, JobEffectFreeRerunReceiptV1? Receipt = null);

/// <summary>Requests a separately authorized replacement of exact retained effect-free work.</summary>
public interface IRemoteJobEffectFreeRerun
{
    /// <summary>Issues or replays a request for the exact original work and review revision.</summary>
    ValueTask<RemoteJobEffectFreeRerun> IssueEffectFreeRerunAsync(RemoteJobPrincipal principal, EffectFreeRerunTarget target,
        JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default);
}

/// <summary>Requests a replacement after review of an exact retained external effect.</summary>
public interface IRemoteJobExternalRerun
{
    /// <summary>Consumes the verified exclusion for one case under a separate operator grant.</summary>
    /// <remarks><see cref="EffectReviewTarget.WorkId"/> names the parent work that the replacement reruns.</remarks>
    ValueTask<RemoteJobEffectFreeRerun> IssueExternalRerunAsync(RemoteJobPrincipal principal, EffectReviewTarget target, long caseRevision,
        JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default);
}
