using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Bifrost.Contracts;

namespace Bifrost.Samples.OrderExport;

[Service("order-export", Portable = true)]
[IncludesWorkflow(typeof(PrepareExport))]
[IncludesWorkflow(typeof(GroupOrders))]
[IncludesWorkflow(typeof(ExportBatch))]
internal static partial class OrderExportDefinition
{
    internal const string Service = "order-export";
    internal const string Pool = "exports";
    internal const string StateSchema = "orders.export.state.v2";
    internal const string InputSchema = "orders.export.request.v2";
    internal const string ResultSchema = "orders.export.result.v2";
    internal const string PreviewSchema = "orders.export.preview.v1";
    internal static readonly VersionedKey Workflow = new("export-batch", 2);
    internal static readonly VersionedKey Preparation = new("prepare-export", 2);

    public static Pool Exports { get; } = new(Pool)
    {
        PerTenantConcurrency = 1,
        PendingCapacity = new() { Default = 8, Minimum = 1, Maximum = 64 },
    };

    public static Job<ExportRequest, ExportResult> WriteCsv { get; } = new("write-csv", 2)
    {
        InputSchema = InputSchema,
        ResultSchema = ResultSchema,
        Pool = Exports,
        HandlerKey = "orders.export.write",
        Recovery = JobRecovery.Idempotent,
        ReceiptRetention = TimeSpan.FromDays(1),
    };

    public static Job<ExportRequest, ExportResult> Preview { get; } = new("preview-orders", 1)
    {
        InputSchema = InputSchema,
        ResultSchema = PreviewSchema,
        Pool = Exports,
        HandlerKey = "orders.export.preview",
        Recovery = JobRecovery.Idempotent,
    };

    internal static CompiledService VerifyDefinitions()
    {
        var compiled = Require(ServiceCompiler.CompileJson(OrderExportDefinitionPortableExpressions.Document));
        var portable = Require(ServiceCompiler.CompileJson(
            File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "order-export.service.json"))));
        if (portable.Graph.FormatVersion != 4 || portable.PortableJson != compiled.PortableJson || portable.Digest != compiled.Digest
            || RoleArtifacts.Write(portable.Coordinator) != RoleArtifacts.Write(compiled.Coordinator)
            || RoleArtifacts.Write(portable.Dispatcher) != RoleArtifacts.Write(compiled.Dispatcher)
            || RoleArtifacts.Write(portable.Worker) != RoleArtifacts.Write(compiled.Worker))
        {
            throw new InvalidOperationException("The order-export C# and checked-in JSON definitions diverged.");
        }

        var generated = global::Bifrost.Generated.ServiceCatalog.For(Service);
        if (generated.GraphDigest != CompiledService.Digest || generated.Role != "Coordinator" ||
            generated.ManifestJson != RoleArtifacts.Write(CompiledService.Coordinator) ||
            generated.RequirementsJson != RoleArtifacts.Write(RoleArtifacts.Requirements(CompiledService.Coordinator)) ||
            generated.JobCatalogJson != RoleArtifacts.Write(CompiledService.JobsFor(ServiceRole.Coordinator)))
        {
            throw new InvalidOperationException("The source generator emitted a different coordinator role.");
        }

        Console.WriteLine($"definition order-export sha256={portable.Digest} roles=coordinator,dispatcher,worker");
        return compiled;
    }

    [Binding("orders.export.request")]
    internal static ExportRequest Request(ExportState state) =>
        new(state.Batch, state.Source, state.Rows, state.Rows.Length, true);

    [Binding("orders.export.operation")]
    internal static OperationKey Operation(ExportState state) => new($"export:{state.Batch}:{state.Generation}");

    [Binding("orders.export.deadline")]
    internal static DateTimeOffset Deadline(ExportState state) => state.AdmissionDeadline;

    [Binding("orders.export.await-review")]
    internal static ExportState AwaitReview(ExportState state, DispatchReviewRequired review) => state with { PendingReview = review.Code };

    [Binding("orders.export.record")]
    internal static ExportState Record(ExportState state, ExportResult result) =>
        state with { Result = result, PendingReview = null };

    private static CompiledService Require(ServiceCompilation result) => result.Service ??
        throw new InvalidOperationException(string.Join(Environment.NewLine, result.Diagnostics));
}

internal sealed record OrderRow(string Order, int Quantity);

internal sealed record ExportRequest(
    string Batch, ExportSourceVersion Source, ImmutableArray<OrderRow> Rows, int CheckedRows, bool MetadataReady) : IJsonOnDeserialized
{
    void IJsonOnDeserialized.OnDeserialized()
    {
        if (!this.MetadataReady || this.Rows.IsDefault || this.CheckedRows != this.Rows.Length ||
            !ExportSourceSnapshot.Matches(this.Source, this.Rows))
        {
            throw new JsonException("A worker request must cover every row of the verified snapshot.");
        }
    }
}

internal sealed record ExportResult(ArtifactRefV1 Artifact, Guid EffectId, int Rows, ExportSourceVersion Source);

internal sealed record ExportState(
    string Batch, long Generation, DateTimeOffset AdmissionDeadline, ExportSourceVersion Source, ImmutableArray<OrderRow> Rows,
    ExportResult? Result = null, string? PendingReview = null);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, UseStringEnumConverter = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, AllowDuplicateProperties = false,
    Converters = [typeof(PortableInstantConverter)])]
[JsonSerializable(typeof(ImmutableArray<OrderRow>), TypeInfoPropertyName = "OrderedRows")]
[JsonSerializable(typeof(ExportState))]
[JsonSerializable(typeof(PrepareExportState))]
[JsonSerializable(typeof(GroupingState))]
[JsonSerializable(typeof(ImmutableArray<JoinedWorkflowArm<PrepareExportState>>), TypeInfoPropertyName = "JoinedArms")]
[JsonSerializable(typeof(PreviewReport))]
[JsonSerializable(typeof(CompensationContext))]
[JsonSerializable(typeof(bool))]
[JsonSerializable(typeof(ExportRequest))]
[JsonSerializable(typeof(ExportResult))]
internal sealed partial class ExportJson : JsonSerializerContext;
