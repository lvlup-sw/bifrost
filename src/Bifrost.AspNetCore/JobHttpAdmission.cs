using Bifrost.Contracts;

namespace Bifrost.AspNetCore;

/// <summary>The authenticated tenant and actor that may access a registered job.</summary>
public sealed record JobHttpPrincipal
{
    /// <summary>Gets the authoritative tenant partition.</summary>
    public required string TenantId { get; init; }

    /// <summary>Gets the authenticated actor within the tenant.</summary>
    public required string ActorId { get; init; }
}

/// <summary>The authorized operation on the job route.</summary>
public enum JobHttpOperation
{
    /// <summary>Admit a new job or recover a committed receipt for the same request.</summary>
    Submit,

    /// <summary>Look up retained work without admitting new work.</summary>
    Lookup,

    /// <summary>Read the current state of a retained job without changing work.</summary>
    Status,
}

/// <summary>The admission or lookup decision made by the host's chosen store.</summary>
public enum JobHttpAdmissionDisposition
{
    /// <summary>The request admitted new work before its deadline.</summary>
    Admitted,

    /// <summary>The same request already has a committed receipt.</summary>
    Existing,

    /// <summary>No retained receipt exists for this lookup.</summary>
    NotFound,

    /// <summary>The operation key already refers to another request.</summary>
    Conflict,

    /// <summary>The deadline passed before any admission could commit.</summary>
    DeadlineElapsed,

    /// <summary>Capacity prevented admission.</summary>
    Full,

    /// <summary>The store cannot guarantee receipt retention through the requested deadline.</summary>
    ReplayWindowTooLong,

    /// <summary>The input cannot be represented by the selected store.</summary>
    InvalidPayload,

    /// <summary>A distinct invocation already owns the exact operation key in the authorized scope.</summary>
    OperationKeyCollision,
}

/// <summary>A storage decision with its committed receipt when applicable.</summary>
public sealed record JobHttpAdmission(JobHttpAdmissionDisposition Disposition, ReceiptV1? Receipt = null);

/// <summary>The application's chosen authorized job admission and receipt store.</summary>
/// <remarks>
/// Partition by the trusted tenant and honor the host's authorized producer and job scope. Compare operation
/// identity, pinned job and invocation, input schema and exact payload, generation and original deadline.
/// Return matching retained receipts before rejecting an expired new admission. Use the authoritative store clock.
/// </remarks>
public interface IJobAdmissionStore
{
    /// <summary>Admits new work before the deadline or recovers a matching retained receipt.</summary>
    /// <param name="principal">The trusted caller admitted by the HTTP job policy.</param>
    /// <param name="request">The exact schema-checked request.</param>
    /// <param name="cancellationToken">Cancels storage operations.</param>
    /// <returns>The committed admission or rejection decision.</returns>
    ValueTask<JobHttpAdmission> SubmitAsync(JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken);

    /// <summary>Looks up a matching committed receipt without admitting a job.</summary>
    /// <param name="principal">The trusted caller admitted by the HTTP job policy.</param>
    /// <param name="request">The exact schema-checked original request.</param>
    /// <param name="cancellationToken">Cancels lookup.</param>
    /// <returns>The committed receipt or lookup disposition.</returns>
    ValueTask<JobHttpAdmission> FindReceiptAsync(
        JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken);
}
