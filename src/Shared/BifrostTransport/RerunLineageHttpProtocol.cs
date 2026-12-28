using System.Diagnostics.CodeAnalysis;
using System.Text;

using Bifrost.Contracts;

using Bifrost.Execution;

namespace Bifrost.Transport;

internal static class RerunLineageHttpProtocol
{
    internal const string EffectFreeRerunRoute = JobHttpProtocol.WorkPattern + "/effect-free-reruns/{decisionId:guid}";

    internal static string EffectFreeRerunPath(JobKeyV1 job, Guid workId, Guid decisionId) =>
        JobHttpProtocol.WorkPath(job, workId) + $"/effect-free-reruns/{decisionId:N}";

    internal static string ExternalRerunPath(JobKeyV1 job, Guid workId, Guid decisionId, Guid caseId, long caseRevision)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(caseId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(caseRevision);
        return JobHttpProtocol.WorkPath(job, workId) + FormattableString.Invariant($"/effects/{caseId:N}/revisions/{caseRevision}/reruns/{decisionId:N}");
    }

    internal static bool Valid([NotNullWhen(true)] JobEffectFreeRerunRequestV1? body) =>
        body is { ExpectedRevision: > 0 and < 9007199254740991, Reason: { Length: > 0 } reason } &&
        !string.IsNullOrWhiteSpace(reason) && !reason.Contains('\0') && Encoding.UTF8.GetByteCount(reason) <= 1024;

    internal static bool Matches(JobKeyV1 job, Guid workId, Guid decisionId, long expectedRevision,
        JobEffectFreeRerunReceiptV1? receipt) =>
        receipt is { SchemaVersion: 1 } && receipt.Job == job && receipt.ParentWorkId == workId &&
        receipt.DecisionId == decisionId && receipt.ChildWorkId != Guid.Empty && receipt.ChildWorkId != workId &&
        receipt.CommittedParentRevision == expectedRevision + 1;

    internal static bool Matches(JobKeyV1 job, Guid workId, JobRerunLineageV1? lineage) =>
        lineage is { SchemaVersion: 1 } && lineage.Job == job && lineage.WorkId == workId &&
        lineage.ParentWorkId != Guid.Empty && lineage.RootWorkId != Guid.Empty &&
        lineage.ParentWorkId != workId && lineage.RootWorkId != workId;

    internal static byte[] Write(JobEffectFreeRerunRequestV1 request) =>
        WireJson.Serialize(new JobEffectFreeRerunRequestWireV1(request.ExpectedRevision, request.Reason));

    internal static JobEffectFreeRerunRequestV1 ReadRequest(ReadOnlyMemory<byte> json)
    {
        var request = WireJson.Deserialize<JobEffectFreeRerunRequestWireV1>(json);
        return new(request.ExpectedRevision, request.Reason);
    }

    internal static byte[] Write(JobEffectFreeRerunReceiptV1 receipt) =>
        WireJson.Serialize(new JobEffectFreeRerunReceiptWireV1(receipt.SchemaVersion, receipt.Job, receipt.ParentWorkId.ToString("D"),
            receipt.ChildWorkId.ToString("D"), receipt.DecisionId.ToString("D"), receipt.CommittedParentRevision));

    internal static JobEffectFreeRerunReceiptV1 ReadReceipt(ReadOnlyMemory<byte> json)
    {
        var receipt = WireJson.Deserialize<JobEffectFreeRerunReceiptWireV1>(json);
        return new(checked((int)receipt.SchemaVersion), receipt.Job, Guid.ParseExact(receipt.ParentWorkId, "D"),
            Guid.ParseExact(receipt.ChildWorkId, "D"), Guid.ParseExact(receipt.DecisionId, "D"), receipt.CommittedParentRevision);
    }

    internal static byte[] Write(JobRerunLineageV1 lineage) =>
        WireJson.Serialize(new JobRerunLineageWireV1(lineage.SchemaVersion, lineage.Job, lineage.WorkId.ToString("D"),
            lineage.ParentWorkId.ToString("D"), lineage.RootWorkId.ToString("D")));

    internal static JobRerunLineageV1 ReadLineage(ReadOnlyMemory<byte> json)
    {
        var lineage = WireJson.Deserialize<JobRerunLineageWireV1>(json);
        return new(checked((int)lineage.SchemaVersion), lineage.Job, Guid.ParseExact(lineage.WorkId, "D"),
            Guid.ParseExact(lineage.ParentWorkId, "D"), Guid.ParseExact(lineage.RootWorkId, "D"));
    }
}
