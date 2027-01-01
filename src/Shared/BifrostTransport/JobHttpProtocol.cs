using System.Globalization;
using System.Text;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Transport;

internal static class JobHttpProtocol
{
    internal const string Prefix = "/bifrost/v1";
    internal const string Jobs = "/jobs";
    internal const string StandaloneStart = "/jobs/start";
    internal const string StandaloneCapabilitiesPattern = "/jobs/start/{service}/{job}/{version:long:min(1)}/capabilities";
    internal const string StandaloneResultPattern = "/jobs/start/by-work/{service}/{job}/{version:long:min(1)}/{workId:guid}/result";
    internal const string BatchItemPattern = "/jobs/start/by-work/{service}/{job}/{version:long:min(1)}/{workId:guid}/batch";
    internal const string StandaloneStatusPattern = "/jobs/start/by-work/{service}/{job}/{version:long:min(1)}/{workId:guid}/status";
    internal const string StandaloneReceipt = "/jobs/start/receipt";
    internal const string ReceiptLookup = "/receipts/lookup";
    internal const string TenantCountsPattern = "/jobs/tenant-counts/{service}/{job}/{version:long:min(1)}/{physicalPool}";
    internal const string PoolTenantCountsPattern = "/jobs/tenant-counts/{service}/{physicalPool}";
    internal const string RunCensusPattern = "/workflows/run-census/{service}";
    internal const string StatusLookup = "/jobs/status";
    internal const string ScopeSearch = "/jobs/search";
    internal const string PoolSearch = "/jobs/search/pool";
    private const string WorkResource = "/jobs/by-work";
    internal const string WorkPattern = WorkResource + "/{service}/{job}/{version:long:min(1)}/{workId:guid}";
    internal const string WorkStatusPattern = WorkPattern + "/status";
    internal const string WorkRerunLineagePattern = WorkPattern + "/rerun-lineage";
    internal const string WorkHistoryPattern = WorkPattern + "/history";
    internal const string AttemptHistoryPattern = WorkPattern + "/attempts";
    internal const string AttemptHistoryV2Pattern = WorkPattern + "/attempts/v2";
    internal const string WorkTimelinePattern = WorkPattern + "/work-history";
    internal const string DependencyHistoryPattern = WorkPattern + "/dependency-history";
    internal const string ExternalWaitHistoryPattern = WorkPattern + "/external-waits";
    internal const string WorkerLaunchHistoryPattern = WorkPattern + "/launches";
    internal const string OperationHeader = "Idempotency-Key";

    private const string CollisionKind = "operationKeyCollision";

    internal const string ArchiveWork = "/archive/{sourceSchema}/work/{workId:guid}";

    internal static bool Matches(RetainedBifrostWork work, string tenant, long after, int limit, ArchivedWorkHistoryV1 page)
    {
        if (page.SourceSchema != work.SourceSchema || page.Pool != work.Pool || page.WorkId != work.WorkId.ToString("D") ||
            page.Tenant != tenant || page.Events is null || page.Events.Length > limit)
        {
            return false;
        }

        foreach (var entry in page.Events)
        {
            if (entry is null || entry.Revision <= after || entry.Revision > page.WorkRevision)
            {
                return false;
            }

            after = entry.Revision;
        }

        return true;
    }

    internal static bool Matches(RetainedBifrostWork work, string tenant, Guid actionId, ArchivedWorkActionV1 action) =>
        action.SourceSchema == work.SourceSchema && action.Pool == work.Pool && action.Tenant == tenant &&
        action.WorkId == work.WorkId.ToString("D") && action.ActionId == actionId.ToString("D");

    internal static bool Matches(ArchivedWorkSearchV1 query, ArchivedWorkPageV1 page)
    {
        if (page.SourceSchema != query.SourceSchema || page.Tenant != query.Tenant || page.Pool != query.Pool ||
            page.Items is null || page.Items.Length > query.Limit || (page.Cursor is not null && page.Items.Length != query.Limit))
        {
            return false;
        }

        ArchivedWorkSummaryV1? previous = null;
        var seen = new HashSet<Guid>();
        foreach (var item in page.Items)
        {
            if (!IsValidArchiveSearchItem(query, item, seen, ref previous))
            {
                return false;
            }
        }

        return true;
    }

    internal static bool IsValidArchiveSearchItem(
        ArchivedWorkSearchV1 query,
        ArchivedWorkSummaryV1? item,
        HashSet<Guid> seen,
        ref ArchivedWorkSummaryV1? previous)
    {
        if (item is null || !Guid.TryParseExact(item.WorkId, "D", out var id) || id == Guid.Empty || !seen.Add(id) ||
            item.AcceptedAt < query.AcceptedFrom || item.AcceptedAt >= query.AcceptedBefore ||
            (query.State.HasValue && item.State != query.State) || (query.WorkClass.HasValue && item.WorkClass != query.WorkClass) ||
            (query.JobType is not null && item.JobType != query.JobType) || (previous is not null &&
            (item.AcceptedAt > previous.AcceptedAt || (item.AcceptedAt == previous.AcceptedAt &&
            string.CompareOrdinal(item.WorkId, previous.WorkId) >= 0))))
        {
            return false;
        }

        previous = item;
        return true;
    }

    internal static string ClassSearchSegment(WorkflowWorkClass workClass) => workClass switch
    {
        WorkflowWorkClass.Default => "/default",
        WorkflowWorkClass.Batch => "/batch",
        WorkflowWorkClass.Interactive => "/interactive",
        _ => throw new ArgumentOutOfRangeException(nameof(workClass)),
    };

    internal static DispatchConflictV2 OperationKeyCollision(JobRequestV1 request) =>
        new(2, CollisionKind, request.Job, request.TenantId, request.InvocationId, request.OperationKey, request.Generation);

    internal static bool Matches(JobRequestV1 request, DispatchConflictV2 collision) =>
        collision == OperationKeyCollision(request);

    internal const string EffectReviewPattern = WorkPattern + "/effects/{caseId:guid}/decisions/{decisionId:guid}";

    internal static string EffectReviewPath(EffectReviewTarget target) =>
        WorkPath(target.Job, target.WorkId) + $"/effects/{target.CaseId:D}/decisions/{target.DecisionId:D}";

    internal static bool Matches(string tenant, EffectReviewTarget target, EffectReviewReceiptV1 receipt) =>
        receipt.Tenant == tenant && receipt.Job == target.Job && receipt.WorkId == target.WorkId.ToString("D") &&
        receipt.CaseId == target.CaseId.ToString("D") && receipt.DecisionId == target.DecisionId.ToString("D");

    internal static bool Matches(string tenant, EffectReviewTarget target, EffectReviewCommandV1 command, EffectReviewReceiptV1 receipt) =>
        Matches(tenant, target, receipt) && receipt.CaseRevision == command.ExpectedCaseRevision + 1 &&
        receipt.WorkRevision == command.Completion?.ExpectedWorkRevision + 1;

    internal static string StandaloneCapabilitiesPath(JobKeyV1 job) => string.Create(CultureInfo.InvariantCulture,
        $"{StandaloneStart}/{Uri.EscapeDataString(job.Service)}/{Uri.EscapeDataString(job.Job)}/{job.Version}/capabilities");

    internal static string StandaloneWorkPath(JobKeyV1 job, Guid workId) => string.Create(CultureInfo.InvariantCulture,
        $"{StandaloneStart}/by-work/{Uri.EscapeDataString(job.Service)}/{Uri.EscapeDataString(job.Job)}/{job.Version}/{workId:D}");

    internal static string WorkStatusPath(JobKeyV1 job, Guid workId) => WorkPath(job, workId) + "/status";

    internal static string WorkRerunLineagePath(JobKeyV1 job, Guid workId) => WorkPath(job, workId) + "/rerun-lineage";

    internal static string WorkHistoryPath(JobKeyV1 job, Guid workId, long after, int limit) =>
        WorkPath(job, workId) + string.Create(CultureInfo.InvariantCulture, $"/history?after={after}&limit={limit}");

    internal static string AttemptHistoryPath(JobKeyV1 job, Guid workId, long after, int limit, bool includeFinished = false) =>
        WorkPath(job, workId) + (includeFinished ? "/attempts/v2" : "/attempts") +
        string.Create(CultureInfo.InvariantCulture, $"?after={after}&limit={limit}");

    internal static string WorkTimelinePath(JobKeyV1 job, Guid workId, long after, int limit) =>
        WorkPath(job, workId) + string.Create(CultureInfo.InvariantCulture, $"/work-history?after={after}&limit={limit}");

    internal static string DependencyHistoryPath(JobKeyV1 job, Guid workId, long after, int limit) =>
        WorkPath(job, workId) + string.Create(CultureInfo.InvariantCulture, $"/dependency-history?after={after}&limit={limit}");

    internal static string ExternalWaitHistoryPath(JobKeyV1 job, Guid workId, long after, int limit) =>
        WorkPath(job, workId) + string.Create(CultureInfo.InvariantCulture, $"/external-waits?after={after}&limit={limit}");

    internal static string WorkerLaunchHistoryPath(JobKeyV1 job, Guid workId, long after, int limit) =>
        WorkPath(job, workId) + string.Create(CultureInfo.InvariantCulture, $"/launches?after={after}&limit={limit}");

    internal static string WorkPath(JobKeyV1 job, Guid workId) => string.Create(CultureInfo.InvariantCulture,
        $"{WorkResource}/{Uri.EscapeDataString(job.Service)}/{Uri.EscapeDataString(job.Job)}/{job.Version}/{workId:N}");

    internal static bool Matches(JobRequestV1 request, JobStatusV1 status) =>
        status.Receipt is { } receipt && Matches(request, receipt) && HasMatchingRevision(status);

    internal static bool Matches(JobKeyV1 job, Guid workId, JobStatusV1 status) =>
        Matches(job, workId, status.Receipt) && HasMatchingRevision(status);

    internal static bool Matches(JobKeyV1 job, Guid workId, long after, int limit, JobOutcomeHistoryV1 page)
    {
        if (!Matches(job, workId, page.Receipt) || page.Entries is null || page.Entries.Length > limit)
        {
            return false;
        }

        long previous = after;
        foreach (var item in page.Entries)
        {
            if (item is null || item.Revision <= previous)
            {
                return false;
            }

            previous = item.Revision;
        }

        return page.NextAfter is null || (page.Entries.Length == limit && page.NextAfter == previous);
    }

    internal static bool Matches(JobKeyV1 job, Guid workId, long after, int limit, JobAttemptHistoryV1 page)
    {
        if (!Matches(job, workId, page.Receipt) || page.Entries is null || page.Entries.Length > limit)
        {
            return false;
        }

        long previous = after;
        long attempt = 0;
        foreach (var item in page.Entries)
        {
            if (item is null || item.Sequence <= previous || item.Attempt < attempt || item.Attempt > item.Sequence)
            {
                return false;
            }

            previous = item.Sequence;
            attempt = item.Attempt;
        }

        return page.NextAfter is null || (page.Entries.Length == limit && page.NextAfter == previous);
    }

    internal static bool Matches(JobKeyV1 job, Guid workId, long after, int limit, JobAttemptHistoryV2 page)
    {
        if (!Matches(job, workId, page.Receipt) || page.Entries is null || page.Entries.Length > limit)
        {
            return false;
        }

        long previous = after;
        long attempt = 0;
        foreach (var item in page.Entries)
        {
            if (item is null || item.Sequence <= previous || item.Attempt < attempt || item.Attempt > item.Sequence ||
                (item.Kind == JobAttemptEventKindV2.Finished) != item.OutcomeRevision.HasValue)
            {
                return false;
            }

            previous = item.Sequence;
            attempt = item.Attempt;
        }

        return page.NextAfter is null || (page.Entries.Length == limit && page.NextAfter == previous);
    }

    internal static bool Matches(JobKeyV1 job, Guid workId, long after, int limit, JobWorkerLaunchHistoryV1 page)
    {
        if (!Matches(job, workId, page.Receipt) || page.Entries is null || page.Entries.Length > limit)
        {
            return false;
        }

        long previous = after;
        var seen = new HashSet<Guid>();
        foreach (var item in page.Entries)
        {
            if (item is null || item.Number <= previous || !Guid.TryParseExact(item.LaunchId, "N", out Guid id) ||
                id == Guid.Empty || !seen.Add(id) || !ValidLaunchState(item))
            {
                return false;
            }

            previous = item.Number;
        }

        return page.NextAfter is null || (page.Entries.Length == limit && page.NextAfter == previous);
    }

    internal static bool Matches(string tenant, JobKeyV1 job, Guid workId, long after, int limit, JobWorkHistoryV1 page)
    {
        if (page.SchemaVersion != 1 || !Matches(job, workId, page.Receipt) || page.Receipt.TenantId != tenant ||
            page.Entries is null || page.Entries.Length > limit) return false;
        foreach (var item in page.Entries)
        {
            if (item is null || item.Revision <= after || string.IsNullOrWhiteSpace(item.Kind) ||
                item.Attempts < 0 || item.FailureCount < 0 || item.WaitCount < 0) return false;
            after = item.Revision;
        }

        return page.NextAfter is null || (page.Entries.Length == limit && page.NextAfter == after);
    }

    internal static bool Matches(string tenant, JobKeyV1 job, Guid workId, long after, int limit, JobDependencyHistoryV1 page)
    {
        if (page.SchemaVersion != 1 || !Matches(job, workId, page.Receipt) || page.Receipt.TenantId != tenant ||
            page.Entries is null || page.Entries.Length > limit) return false;
        foreach (var item in page.Entries)
        {
            if (item is null || item.Revision <= after || item.Launch <= 0 || item.WaitCount < 0 || !Enum.IsDefined(item.State) ||
                (item.PermitHeld && item.State is JobWorkerLaunchStateV1.Closed or JobWorkerLaunchStateV1.Retired)) return false;
            after = item.Revision;
        }

        return page.NextAfter is null || (page.Entries.Length == limit && page.NextAfter == after);
    }

    internal static bool Matches(string tenant, JobKeyV1 job, Guid workId, long after, int limit, JobExternalWaitHistoryV1 page)
    {
        if (!Matches(job, workId, page.Receipt) || page.Receipt.TenantId != tenant || page.Entries is null || page.Entries.Length > limit)
        {
            return false;
        }

        var seen = new HashSet<Guid>();
        foreach (var entry in page.Entries)
        {
            if (entry is null || entry.Number <= after || entry.Observations <= 0 || entry.Reason is not { Length: > 0 and <= 256 } ||
                !Guid.TryParseExact(entry.LaunchId, "D", out var id) || id == Guid.Empty || !seen.Add(id) || entry.RecheckAt > entry.Deadline)
            {
                return false;
            }

            after = entry.Number;
        }

        return page.NextAfter is null || (page.Entries.Length == limit && page.NextAfter == after);
    }

    private static bool ValidLaunchState(JobWorkerLaunchV1 launch) => launch.State switch
    {
        JobWorkerLaunchStateV1.Reserved or JobWorkerLaunchStateV1.ExternalWait =>
            launch.Outcome is null && launch.ClosedAt is null && launch.RetryAt is null,
        JobWorkerLaunchStateV1.Closed =>
            launch.Outcome is not null && (launch.RetryAt is null || launch.Outcome == OutcomeKindV1.Failed),
        JobWorkerLaunchStateV1.Retired => launch.Outcome is null && launch.RetryAt is null,
        _ => false,
    };

    internal static bool IsValidRunCensusQuery(string service, string? tenant, string? activation) =>
        IsIdentifier(service) && (tenant is null || IsIdentifier(tenant)) &&
        (activation is null || (activation.Length == 64 && activation.All(c => c is (>= '0' and <= '9') or (>= 'a' and <= 'f'))));

    internal static bool Matches(string service, string? tenant, string? activation, WorkflowRunCensusV1 census) =>
        census.SchemaVersion == 1 && census.Service == service && census.TenantId == tenant && census.ActivationId == activation &&
        census.Entries is { Length: <= 1000 } entries && entries.All(entry => entry is not null &&
            (activation is null || entry.ActivationId == activation) && entry.Unfinished >= entry.Sleeping + entry.AwaitingSignal + entry.AwaitingApproval);

    private static readonly System.Buffers.SearchValues<char> IdentifierChars =
        System.Buffers.SearchValues.Create("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._:-");

    private static bool IsIdentifier(string value) =>
        value.Length is >= 1 and <= 128 && char.IsAsciiLetterOrDigit(value[0]) &&
        value.AsSpan().IndexOfAnyExcept(IdentifierChars) < 0;

    internal static bool IsValid(JobScopeSearchV1 query) =>
        !string.IsNullOrWhiteSpace(query.Scope) && !query.Scope.Contains('\0') &&
        Encoding.UTF8.GetByteCount(query.Scope) <= 512 && query.AdmittedFrom < query.AdmittedBefore &&
        query.AdmittedBefore - query.AdmittedFrom <= WorkSearchWindow.Maximum;

    // A version-spanning page leaves out the versions the caller cannot read, so it can be short and still have a cursor.
    internal static bool Matches(JobScopeSearchV1 query, JobScopeSearchPageV1 page)
    {
        if (page.Items is null || page.Items.Length > query.Limit ||
            (page.Cursor is not null && page.Items.Length != query.Limit && query.AllVersions != true))
        {
            return false;
        }

        ReceiptV1? previous = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in page.Items)
        {
            if (!IsValidScopeSearchItem(query, item, seen, ref previous))
            {
                return false;
            }
        }

        return true;
    }

    internal static bool IsValidScopeSearchItem(
        JobScopeSearchV1 query,
        JobStatusV1? item,
        HashSet<string> seen,
        ref ReceiptV1? previous)
    {
        if (item?.SchemaVersion != 1 || item.Receipt is not { } receipt || !Guid.TryParseExact(receipt.WorkId, "N", out Guid workId) ||
            workId == Guid.Empty || !Matches(query.Job, query.AllVersions == true, workId, item) || receipt.TenantId != query.TenantId ||
            receipt.Generation != query.Generation || receipt.AcceptedAt < query.AdmittedFrom ||
            receipt.AcceptedAt >= query.AdmittedBefore || (query.State is { } state && item.State != state) ||
            !seen.Add(receipt.WorkId) || (previous is not null && (receipt.AcceptedAt < previous.AcceptedAt ||
                (receipt.AcceptedAt == previous.AcceptedAt && string.CompareOrdinal(receipt.WorkId, previous.WorkId) <= 0))))
        {
            return false;
        }

        previous = receipt;
        return true;
    }

    internal static bool IsValid(JobPoolSearchV1 query) =>
        query.Limit is >= 1 and <= 100 && query.AdmittedFrom.Offset == TimeSpan.Zero &&
        query.AdmittedBefore.Offset == TimeSpan.Zero && query.AdmittedFrom < query.AdmittedBefore &&
        query.AdmittedBefore - query.AdmittedFrom <= WorkSearchWindow.Maximum;

    internal static bool Matches(JobPoolSearchV1 query, JobPoolSearchPageV1 page)
    {
        if (page.PhysicalPool != query.PhysicalPool || page.Items is null || page.Items.Length > query.Limit ||
            (page.Cursor is not null && page.Items.Length != query.Limit && query.AllVersions != true))
        {
            return false;
        }

        ReceiptV1? previous = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in page.Items)
        {
            if (!IsValidPoolSearchItem(query, item, seen, ref previous))
            {
                return false;
            }
        }

        return true;
    }

    internal static bool IsValidPoolSearchItem(
        JobPoolSearchV1 query,
        JobStatusV1? item,
        HashSet<string> seen,
        ref ReceiptV1? previous)
    {
        if (item?.SchemaVersion != 1 || item.Receipt is not { } receipt || !Guid.TryParseExact(receipt.WorkId, "N", out Guid workId) ||
            workId == Guid.Empty || !Matches(query.Job, query.AllVersions == true, workId, item) || receipt.TenantId != query.TenantId ||
            receipt.AcceptedAt < query.AdmittedFrom || receipt.AcceptedAt >= query.AdmittedBefore ||
            (query.State is { } state && item.State != state) || !seen.Add(receipt.WorkId) ||
            (previous is not null && (receipt.AcceptedAt > previous.AcceptedAt ||
                (receipt.AcceptedAt == previous.AcceptedAt && string.CompareOrdinal(receipt.WorkId, previous.WorkId) >= 0))))
        {
            return false;
        }

        previous = receipt;
        return true;
    }

    private static bool Matches(JobKeyV1 job, bool allVersions, Guid workId, JobStatusV1 status) =>
        Matches(allVersions && status.Receipt?.Job is { } found && found.Service == job.Service && found.Job == job.Job ? found : job,
            workId, status);

    private static bool Matches(JobKeyV1 job, Guid workId, ReceiptV1? receipt) =>
        receipt is not null && receipt.Job == job && receipt.WorkId == workId.ToString("N")
        && receipt.AcceptedAt < receipt.AdmissionDeadline;

    private static bool HasMatchingRevision(JobStatusV1 status) =>
        (status.Revision == 0) == (status.State is JobStateV1.Pending or JobStateV1.Running or JobStateV1.Waiting
            or JobStateV1.RetryScheduled or JobStateV1.RetryDue or JobStateV1.Unclassified);

    internal static bool Matches(JobRequestV1 request, ReceiptV1 receipt) =>
        receipt.Job == request.Job
        && receipt.TenantId == request.TenantId
        && receipt.InvocationId == request.InvocationId
        && receipt.OperationKey == request.OperationKey
        && receipt.Generation == request.Generation
        && receipt.AdmissionDeadline == request.AdmissionDeadline
        && receipt.AcceptedAt < receipt.AdmissionDeadline;
}
