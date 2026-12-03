using System.Globalization;

using Bifrost.Contracts;

namespace Bifrost.Transport;

internal static class JobHttpProtocol
{
    internal const string Prefix = "/bifrost/v1";
    internal const string Jobs = "/jobs";
    internal const string ReceiptLookup = "/receipts/lookup";
    internal const string StatusLookup = "/jobs/status";
    private const string WorkResource = "/jobs/by-work";
    private const string WorkPattern = WorkResource + "/{service}/{job}/{version:long:min(1)}/{workId:guid}";
    internal const string WorkStatusPattern = WorkPattern + "/status";
    internal const string WorkHistoryPattern = WorkPattern + "/history";
    internal const string AttemptHistoryPattern = WorkPattern + "/attempts";
    internal const string OperationHeader = "Idempotency-Key";

    private const string CollisionKind = "operationKeyCollision";

    internal static DispatchConflictV2 OperationKeyCollision(JobRequestV1 request) =>
        new(2, CollisionKind, request.Job, request.TenantId, request.InvocationId, request.OperationKey, request.Generation);

    internal static bool Matches(JobRequestV1 request, DispatchConflictV2 collision) =>
        collision == OperationKeyCollision(request);

    internal static string WorkStatusPath(JobKeyV1 job, Guid workId) => WorkPath(job, workId) + "/status";

    internal static string WorkHistoryPath(JobKeyV1 job, Guid workId, long after, int limit) =>
        WorkPath(job, workId) + string.Create(CultureInfo.InvariantCulture, $"/history?after={after}&limit={limit}");

    internal static string AttemptHistoryPath(JobKeyV1 job, Guid workId, long after, int limit) =>
        WorkPath(job, workId) + string.Create(CultureInfo.InvariantCulture, $"/attempts?after={after}&limit={limit}");

    private static string WorkPath(JobKeyV1 job, Guid workId) => string.Create(CultureInfo.InvariantCulture,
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

    private static bool Matches(JobKeyV1 job, Guid workId, ReceiptV1? receipt) =>
        receipt is not null && receipt.Job == job && receipt.WorkId == workId.ToString("N")
        && receipt.AcceptedAt < receipt.AdmissionDeadline;

    private static bool HasMatchingRevision(JobStatusV1 status) =>
        (status.Revision == 0) == (status.State is JobStateV1.Pending or JobStateV1.Running);

    internal static bool Matches(JobRequestV1 request, ReceiptV1 receipt) =>
        receipt.Job == request.Job
        && receipt.TenantId == request.TenantId
        && receipt.InvocationId == request.InvocationId
        && receipt.OperationKey == request.OperationKey
        && receipt.Generation == request.Generation
        && receipt.AdmissionDeadline == request.AdmissionDeadline
        && receipt.AcceptedAt < receipt.AdmissionDeadline;
}
