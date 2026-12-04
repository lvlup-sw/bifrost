using System.Text.Json.Serialization;

using Bifrost.Contracts;

using Strategos.Execution;

namespace Bifrost.Transport;

internal static class RerunLineageHttpProtocol
{
    internal static bool Matches(JobKeyV1 job, Guid workId, JobRerunLineageV1? lineage) =>
        lineage is { SchemaVersion: 1 } && lineage.Job == job && lineage.WorkId == workId &&
        lineage.ParentWorkId != Guid.Empty && lineage.RootWorkId != Guid.Empty &&
        lineage.ParentWorkId != workId && lineage.RootWorkId != workId;
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(JobRerunLineageV1))]
internal sealed partial class RerunLineageJsonContext : JsonSerializerContext;
