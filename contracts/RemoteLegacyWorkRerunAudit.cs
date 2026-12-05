using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>Reads the exact effect-free replacement action behind a historical operator audit address.</summary>
public interface IRemoteLegacyWorkRerunAudit
{
    /// <summary>Finds a retained replacement decision under the actor's current audit and lineage authority.</summary>
    ValueTask<LegacyWorkRerunAudit?> FindLegacyWorkRerunAuditAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        Guid workId, Guid actionId, CancellationToken cancellationToken = default);
}
