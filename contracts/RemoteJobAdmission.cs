using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>The tenant and actor established by the host's authorization policy.</summary>
public sealed record RemoteJobPrincipal
{
    /// <summary>Gets the authoritative tenant partition.</summary>
    public required string TenantId { get; init; }

    /// <summary>Gets the authenticated actor within the tenant.</summary>
    public required string ActorId { get; init; }
}

/// <summary>The authoritative decision for a remote job admission or lookup.</summary>
public enum RemoteJobAdmissionDisposition
{
    /// <summary>The original request admitted new work before its deadline.</summary>
    Admitted,

    /// <summary>An exact request already has a committed receipt.</summary>
    Existing,

    /// <summary>The authorized request has no retained receipt.</summary>
    NotFound,

    /// <summary>The operation or invocation key belongs to a different request.</summary>
    Conflict,

    /// <summary>The deadline elapsed before new work was admitted.</summary>
    DeadlineElapsed,

    /// <summary>The pool's admission quota prevented allocation.</summary>
    Full,

    /// <summary>The deadline exceeds the allocator's receipt guarantee.</summary>
    ReplayWindowTooLong,

    /// <summary>The input cannot be represented by the selected store.</summary>
    InvalidPayload,

    /// <summary>A distinct invocation already owns the exact operation key in the authorized scope.</summary>
    OperationKeyCollision,
}

/// <summary>An admission disposition and its receipt when work committed.</summary>
public sealed record RemoteJobAdmission(RemoteJobAdmissionDisposition Disposition, ReceiptV1? Receipt = null);

/// <summary>Accepts an authorized typed request independently of its carrier.</summary>
/// <remarks>The host authorizes the principal, job and operation before calling this port.</remarks>
public interface IRemoteJobAdmission
{
    /// <summary>Admits a new job or returns an exact retained admission.</summary>
    ValueTask<RemoteJobAdmission> SubmitAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default);

    /// <summary>Reads an exact retained admission without allocating work.</summary>
    ValueTask<RemoteJobAdmission> FindReceiptAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default);
}

/// <summary>Reads an authorized exact job status independently of its carrier.</summary>
public interface IRemoteJobStatus
{
    /// <summary>Reads the status of an exact retained admission without admitting or changing work.</summary>
    ValueTask<JobStatusV1?> FindStatusAsync(
        RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default);
}

/// <summary>Reads retained work by its allocated identifier when the current actor may inspect its original visit.</summary>
public interface IRemoteJobStatusByWorkId
{
    /// <summary>Returns the matching committed status or null when the work is unavailable to the caller.</summary>
    ValueTask<JobStatusV1?> FindStatusByWorkIdAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default);
}

/// <summary>Reads a bounded page of committed outcome revisions from an authorized retained work item.</summary>
public interface IRemoteJobOutcomeHistory
{
    /// <summary>Reads the outcomes after the exclusive revision cursor.</summary>
    ValueTask<JobOutcomeHistoryV1?> FindOutcomeHistoryAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default);
}

/// <summary>Reads tracked lease grants and observed expirations for one authorized retained work item.</summary>
public interface IRemoteJobAttemptHistory
{
    /// <summary>Reads a bounded page after the exclusive attempt-event sequence.</summary>
    ValueTask<JobAttemptHistoryV1?> FindAttemptHistoryAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default);
}

/// <summary>Reads tracked lease activity and committed outcome correlations for one authorized retained work item.</summary>
public interface IRemoteJobAttemptHistoryV2
{
    /// <summary>Reads a bounded page after the exclusive attempt-event sequence.</summary>
    ValueTask<JobAttemptHistoryV2?> FindAttemptHistoryV2Async(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, long after, int limit, CancellationToken cancellationToken = default);
}
