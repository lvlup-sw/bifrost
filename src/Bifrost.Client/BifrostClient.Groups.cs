using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;

using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Client;

/// <summary>Reads current host capabilities and retained native or historical work with the caller's credentials.</summary>
public interface IBifrostInspection : IJobCapabilities
{
    /// <summary>Reads independently authorized audit records for native work.</summary>
    BifrostWorkActionAuditClient ActionAudit { get; }

    /// <summary>Reads the visible lineage of an authorized rerun.</summary>
    BifrostWorkRerunLineageClient RerunLineage { get; }

    /// <summary>Looks up a retained receipt for the exact original job request without admitting work.</summary>
    Task<ReceiptV1?> FindReceiptAsync(JobRequestV1 request, CancellationToken cancellationToken = default);

    /// <summary>Reads the verified status for the exact immutable request without submitting it.</summary>
    Task<JobStatusV1?> FindStatusAsync(JobRequestV1 request, CancellationToken cancellationToken = default);

    /// <summary>Reads retained status for a versioned job and allocated work ID using the current authenticated caller.</summary>
    Task<JobStatusV1?> FindStatusByWorkIdAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default);

    /// <summary>Reads the committed outcomes after the exclusive revision cursor for retained, authorized work.</summary>
    Task<JobOutcomeHistoryV1?> FindOutcomeHistoryByWorkIdAsync(JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default);

    /// <summary>Reads tracked lease activity after the exclusive attempt-event sequence for retained, authorized work.</summary>
    Task<JobAttemptHistoryV1?> FindAttemptHistoryByWorkIdAsync(JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default);

    /// <summary>Reads tracked lease activity and committed outcome correlations after the exclusive event sequence for retained, authorized work.</summary>
    Task<JobAttemptHistoryV2?> FindAttemptHistoryV2ByWorkIdAsync(JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default);

    /// <summary>Reads retained supervisor launches after the exclusive launch number for authorized work.</summary>
    Task<JobWorkerLaunchHistoryV1?> FindWorkerLaunchHistoryByWorkIdAsync(JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default);

    /// <summary>Finds authorized retained work from one exact scope and generation.</summary>
    Task<JobScopeSearchPageV1?> SearchScopeAsync(JobScopeSearchV1 query, CancellationToken cancellationToken = default);

    /// <summary>Reads immutable work revisions across admission, execution and outcome.</summary>
    Task<JobWorkHistoryV1?> FindWorkHistoryAsync(string tenant, JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default);

    /// <summary>Returns retained external waits for one authorized receipt.</summary>
    Task<JobExternalWaitHistoryV1?> FindExternalWaitHistoryAsync(string tenant, JobKeyV1 job, Guid workId,
        long after = 0, int limit = JobOutcomeHistoryPaging.DefaultLimit, CancellationToken cancellationToken = default);

    /// <summary>Finds authorized retained work from one native physical allocation pool.</summary>
    Task<JobPoolSearchPageV1?> SearchPoolAsync(JobPoolSearchV1 query, CancellationToken cancellationToken = default);

    /// <summary>Finds visible retained work whose original route recorded the requested class.</summary>
    Task<JobPoolSearchPageV1?> SearchPoolByClassAsync(JobPoolSearchV1 query, WorkflowWorkClass workClass,
        CancellationToken cancellationToken = default);

    /// <summary>Reads the authorized tenant's shared backlog and retained allocation counts in one physical pool.</summary>
    Task<JobTenantCountsV1?> ReadTenantCountsAsync(JobKeyV1 job, string tenant, string physicalPool,
        CancellationToken cancellationToken = default);

    /// <summary>Reads retained original revisions with an exclusive cursor on a host-bound archive.</summary>
    Task<ArchivedWorkHistoryV1?> ReadArchivedHistoryAsync(string tenant, RetainedBifrostWork work,
        long afterRevision = 0, int limit = 100, CancellationToken cancellationToken = default);

    /// <summary>Reads a scoped original action using the caller's operator audit grant.</summary>
    Task<ArchivedWorkActionV1?> ReadArchivedActionAsync(string tenant, RetainedBifrostWork work,
        Guid actionId, CancellationToken cancellationToken = default);

    /// <summary>Discovers work in one host-bound original ledger under its separately granted census policy.</summary>
    Task<ArchivedWorkPageV1?> SearchArchivedWorkAsync(ArchivedWorkSearchV1 query, CancellationToken cancellationToken = default);

    /// <summary>Reads the independently authorized audit for a committed operator decision.</summary>
    Task<EffectReviewAuditV1?> ReadEffectReviewAuditAsync(string tenant, EffectReviewTarget target,
        CancellationToken cancellationToken = default);
}

/// <summary>Records decisions through the host's independently authorized operator routes.</summary>
public interface IBifrostOperations
{
    /// <summary>Stops one retained work item at its expected revision.</summary>
    BifrostWorkStopClient Stops { get; }

    /// <summary>Stops an approved historical transfer using the original work and both observed revisions.</summary>
    Task<RemoteJobWorkStop> StopImportedWorkAsync(string tenant, RetainedBifrostWork work, long sourceRevision,
        long nativeRevision, Guid decision, string reason, CancellationToken cancellationToken = default);

    /// <summary>Issues or recovers a replacement for eligible effect-free work.</summary>
    BifrostEffectFreeRerunClient Reruns { get; }

    /// <summary>Fails or cancels reviewed work that has no effect case, at its expected revision.</summary>
    BifrostWorkReviewClient ReviewResolutions { get; }

    /// <summary>Issues a reviewed replacement under its original external effect identity.</summary>
    Task<RemoteJobEffectFreeRerun> IssueExternalRerunAsync(JobKeyV1 job, Guid parentWorkId, Guid decisionId,
        Guid caseId, long caseRevision, JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default);

    /// <summary>Records or recovers a decision on an exact effect review case.</summary>
    Task<EffectReviewReceiptV1?> DecideEffectAsync(string tenant, EffectReviewTarget target, EffectReviewCommandV1 command,
        CancellationToken cancellationToken = default);
}

/// <inheritdoc/>
public sealed partial class BifrostClient : IBifrostInspection, IBifrostOperations
{
    /// <summary>Creates a typed job producer using application-provided JSON metadata.</summary>
    public IJobClient Jobs(JsonSerializerOptions serializers) =>
        new JobClient(this, serializers ?? throw new ArgumentNullException(nameof(serializers)));

    /// <summary>Creates a typed job producer using the application's source-generated JSON metadata.</summary>
    public IJobClient Jobs(JsonSerializerContext serializers) =>
        Jobs((serializers ?? throw new ArgumentNullException(nameof(serializers))).Options);

    /// <summary>Reads this caller's host capabilities, work history and operator audit.</summary>
    public IBifrostInspection Inspection => this;

    /// <summary>Accesses operator decisions with the credentials on this client's transport.</summary>
    public IBifrostOperations Operations => this;

    BifrostWorkActionAuditClient IBifrostInspection.ActionAudit => new(this.httpClient);

    BifrostWorkRerunLineageClient IBifrostInspection.RerunLineage => new(this.httpClient);

    BifrostWorkStopClient IBifrostOperations.Stops => new(this.httpClient);

    BifrostEffectFreeRerunClient IBifrostOperations.Reruns => new(this.httpClient);

    BifrostWorkReviewClient IBifrostOperations.ReviewResolutions => new(this.httpClient);
}
