using System.Globalization;

using Bifrost.Contracts;

namespace Bifrost.Transport;

internal static class JobHttpProtocol
{
    internal const string Prefix = "/bifrost/v1";
    internal const string Jobs = "/jobs";
    internal const string ReceiptLookup = "/receipts/lookup";
    internal const string StatusLookup = "/jobs/status";
    internal const string WorkStatus = "/jobs/by-work";
    internal const string WorkStatusPattern = WorkStatus + "/{service}/{job}/{version:long:min(1)}/{workId:guid}/status";
    internal const string OperationHeader = "Idempotency-Key";

    private const string CollisionKind = "operationKeyCollision";

    internal static DispatchConflictV2 OperationKeyCollision(JobRequestV1 request) =>
        new(2, CollisionKind, request.Job, request.TenantId, request.InvocationId, request.OperationKey, request.Generation);

    internal static bool Matches(JobRequestV1 request, DispatchConflictV2 collision) =>
        collision == OperationKeyCollision(request);

    internal static string WorkStatusPath(JobKeyV1 job, Guid workId) => string.Create(CultureInfo.InvariantCulture,
        $"{WorkStatus}/{Uri.EscapeDataString(job.Service)}/{Uri.EscapeDataString(job.Job)}/{job.Version}/{workId:N}/status");

    internal static bool Matches(JobRequestV1 request, JobStatusV1 status) =>
        status.Receipt is { } receipt && Matches(request, receipt) && HasMatchingRevision(status);

    internal static bool Matches(JobKeyV1 job, Guid workId, JobStatusV1 status) =>
        status.Receipt is { } receipt && receipt.Job == job && receipt.WorkId == workId.ToString("N")
        && receipt.AcceptedAt < receipt.AdmissionDeadline && HasMatchingRevision(status);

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
