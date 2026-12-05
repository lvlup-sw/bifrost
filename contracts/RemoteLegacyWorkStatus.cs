using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads the retained workflow allocation behind an explicitly mapped historical pool address.</summary>
public interface IRemoteLegacyWorkStatus
{
    /// <summary>Finds status for the authenticated tenant and exact mapped job and allocation pool.</summary>
    ValueTask<LegacyWorkStatusV2?> FindLegacyWorkStatusAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        Guid workId, CancellationToken cancellationToken = default);
}
