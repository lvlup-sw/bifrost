using System.Globalization;
using System.Text;

using Bifrost.Contracts;

namespace Bifrost.Transport;

internal static class WorkActionAuditHttpProtocol
{
    private const string WorkResource = "/jobs/by-work";
    internal const string Route = WorkResource + "/{service}/{job}/{version:long:min(1)}/{workId:guid}/actions/{decisionId:guid}";
    internal const string StopRoute = Route + "/stop";
    internal const string FailReviewRoute = Route + "/revisions/{expectedRevision:long}/fail";
    internal const string CancelReviewRoute = Route + "/revisions/{expectedRevision:long}/cancel";

    internal static string Path(JobKeyV1 job, Guid workId, Guid decisionId) => string.Create(CultureInfo.InvariantCulture,
        $"{WorkResource}/{Uri.EscapeDataString(job.Service)}/{Uri.EscapeDataString(job.Job)}/{job.Version}/{workId:N}/actions/{decisionId:N}");

    internal static bool Matches(JobKeyV1 job, Guid workId, Guid decisionId, JobActionAuditV1 audit) =>
        audit.Receipt is { } receipt && receipt.Job == job && receipt.WorkId == workId.ToString("N") &&
        receipt.AcceptedAt < receipt.AdmissionDeadline && audit.DecisionId == decisionId.ToString("N") &&
        audit.CommittedRevision > audit.ExpectedRevision && audit.CommittedRevision - 1 == audit.ExpectedRevision &&
        audit.Outcome is OutcomeKindV1.Succeeded or OutcomeKindV1.Failed or OutcomeKindV1.Cancelled or OutcomeKindV1.ReviewRequired;

    internal static bool MatchesImported(string source, string tenant, string pool, Guid historicalId, long sourceRevision,
        long nativeRevision, Guid decision, string reason, ImportedWorkStopReceiptV1 result) =>
        result.SchemaVersion == 1 && result.SourceSchema == source && result.Tenant == tenant && result.Pool == pool &&
        result.WorkId == historicalId.ToString("D") && result.SourceRevision == sourceRevision &&
        result.Audit is { Receipt: { } receipt } audit && receipt.TenantId == tenant && receipt.Job is not null &&
        Guid.TryParseExact(receipt.WorkId, "N", out var nativeId) && nativeId != Guid.Empty &&
        Matches(receipt.Job, nativeId, decision, audit) && audit.ExpectedRevision == nativeRevision && audit.DecisionReason == reason &&
        audit.Outcome is OutcomeKindV1.Cancelled or OutcomeKindV1.ReviewRequired;

    internal static bool IsValidStopReason(string? reason) =>
        !string.IsNullOrWhiteSpace(reason) && !reason.Contains('\0') && Encoding.UTF8.GetByteCount(reason) <= 1024;
}
