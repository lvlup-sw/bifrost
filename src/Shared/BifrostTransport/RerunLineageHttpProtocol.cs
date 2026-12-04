using System.Text;
using System.Text.Json.Serialization;

using Bifrost.Contracts;

using Strategos.Execution;

namespace Bifrost.Transport;

internal static class RerunLineageHttpProtocol
{
    internal const string EffectFreeRerunRoute = JobHttpProtocol.WorkPattern + "/effect-free-reruns/{decisionId:guid}";

    internal static string EffectFreeRerunPath(JobKeyV1 job, Guid workId, Guid decisionId) =>
        JobHttpProtocol.WorkPath(job, workId) + $"/effect-free-reruns/{decisionId:N}";

    internal static bool Valid(JobEffectFreeRerunRequestV1? body) =>
        body is { ExpectedRevision: > 0 and < long.MaxValue, Reason: { Length: > 0 } reason } &&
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
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(JobRerunLineageV1))]
[JsonSerializable(typeof(JobEffectFreeRerunRequestV1))]
[JsonSerializable(typeof(JobEffectFreeRerunReceiptV1))]
internal sealed partial class RerunLineageJsonContext : JsonSerializerContext;
