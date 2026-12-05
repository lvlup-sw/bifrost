using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads one exact committed work decision after current operator authorization.</summary>
public interface IRemoteJobActionAudit
{
    /// <summary>Returns the decision receipt or null if the retained decision is unavailable to this caller.</summary>
    ValueTask<JobActionAuditV1?> FindActionAuditAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId, CancellationToken cancellationToken = default);
}
