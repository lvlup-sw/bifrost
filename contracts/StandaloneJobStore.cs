using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>Authorizes each standalone start or receipt lookup for a trusted transport identity.</summary>
public interface IJobStartPolicy
{
    /// <summary>Returns the access decision for this caller, operation and job at the time of the request.</summary>
    ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken);
}

/// <summary>Application-visible grants for standalone work.</summary>
public enum JobStartOperation
{
    Start,
    Read,
    CancelBatchItem,
}

/// <summary>The application's authorization decision including its resource concealment policy.</summary>
public enum JobStartAccess
{
    Concealed,
    Forbidden,
    Allowed,
}

/// <summary>Carrier-owned admission and recovery with explicit trusted identity and current authorization.</summary>
public interface IStandaloneJobStore
{
    /// <summary>Authorizes start, validates the registered schema and commits or replays admission.</summary>
    ValueTask<JobStartResult> StartAsync(RemoteJobPrincipal principal, JobStartV1 start, CancellationToken cancellationToken);

    /// <summary>Reads the state of one standalone admission after authorizing its current caller.</summary>
    ValueTask<JobStatusV1?> GetStatusAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken);

    /// <summary>Authorizes a read of the retained original admission.</summary>
    ValueTask<JobStartResult> RecoverAsync(RemoteJobPrincipal principal, JobStartKeyV1 key, CancellationToken cancellationToken);

    /// <summary>Authorizes and reads a standalone result or immutable result reference within its retention horizon.</summary>
    ValueTask<JobResultV1?> GetResultAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken);
}

/// <summary>Access to the authenticated producer's own batch item. Neither method reveals other members.</summary>
public interface IBatchItemStore
{
    /// <summary>Looks up one member and the reason its group sealed.</summary>
    ValueTask<BatchItemStatusV1?> GetBatchItemAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken);

    /// <summary>Requests cancellation. Consult the returned state to distinguish requested from confirmed.</summary>
    ValueTask<BatchItemStatusV1?> CancelBatchItemAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken);
}

/// <summary>Discovers job guarantees using the identity established by the receiving transport.</summary>
public interface IStandaloneJobCapabilities
{
    /// <summary>Returns the registered guarantees only after granting read access to this job.</summary>
    ValueTask<JobCarrierCapabilities?> GetCapabilitiesAsync(RemoteJobPrincipal principal, JobKeyV1 job, CancellationToken cancellationToken);
}

/// <summary>Uses the initiating application scope for trusted in-process discovery.</summary>
public sealed class ScopedJobCapabilities(RemoteJobPrincipal principal, IStandaloneJobCapabilities store) : IJobCapabilities
{
    /// <inheritdoc />
    public ValueTask<JobCarrierCapabilities?> GetCapabilitiesAsync(JobKeyV1 job, CancellationToken cancellationToken = default) =>
        store.GetCapabilitiesAsync(principal, job, cancellationToken);
}
