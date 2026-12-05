using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads the committed stop action behind a historical operator audit address.</summary>
public interface IRemoteLegacyWorkStopAudit
{
    /// <summary>Finds an exact retained stop decision under the job, pool and actor's current authority.</summary>
    ValueTask<LegacyWorkStopAudit?> FindLegacyWorkStopAuditAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        Guid workId, Guid actionId, CancellationToken cancellationToken = default);
}
