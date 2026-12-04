using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>The committed ancestry of an exact replacement work receipt.</summary>
public sealed record JobRerunLineageV1(int SchemaVersion, JobKeyV1 Job, Guid WorkId, Guid ParentWorkId, Guid RootWorkId);

/// <summary>Reads a retained replacement's lineage under the current caller's scope.</summary>
public interface IRemoteJobRerunLineage
{
    /// <summary>Returns the ancestry when the replacement and its ancestors remain visible.</summary>
    ValueTask<JobRerunLineageV1?> FindRerunLineageAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        CancellationToken cancellationToken = default);
}
