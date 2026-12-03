using Bifrost.Contracts;

namespace Bifrost.Transport;

internal static class JobHttpProtocol
{
    internal const string Prefix = "/bifrost/v1";
    internal const string Jobs = "/jobs";
    internal const string ReceiptLookup = "/receipts/lookup";
    internal const string StatusLookup = "/jobs/status";
    internal const string OperationHeader = "Idempotency-Key";

    private const string CollisionKind = "operationKeyCollision";

    internal static DispatchConflictV2 OperationKeyCollision(JobRequestV1 request) =>
        new(2, CollisionKind, request.Job, request.TenantId, request.InvocationId, request.OperationKey, request.Generation);

    internal static bool Matches(JobRequestV1 request, DispatchConflictV2 collision) =>
        collision == OperationKeyCollision(request);

    internal static bool Matches(JobRequestV1 request, JobStatusV1 status) =>
        status.Receipt is { } receipt && Matches(request, receipt)
        && (status.Revision == 0) == (status.State is JobStateV1.Pending or JobStateV1.Running);

    internal static bool Matches(JobRequestV1 request, ReceiptV1 receipt) =>
        receipt.Job == request.Job
        && receipt.TenantId == request.TenantId
        && receipt.InvocationId == request.InvocationId
        && receipt.OperationKey == request.OperationKey
        && receipt.Generation == request.Generation
        && receipt.AdmissionDeadline == request.AdmissionDeadline
        && receipt.AcceptedAt < receipt.AdmissionDeadline;
}
