using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;
using Strategos.Services;
using Strategos.Builders;
using Strategos.Services.Compilation;
using Bifrost.Contracts;
using Strategos.Execution.Continuation;

namespace Strategos.Samples.OrderExport;

[Strategos.Services.Service("order-export")]
internal static partial class OrderExportDefinition
{
    internal const string Service = "order-export";
    internal const string Pool = "exports";
    internal const string StateSchema = "orders.export.state.v2";
    internal const string InputSchema = "orders.export.request.v2";
    internal const string ResultSchema = "orders.export.result.v2";
    internal static readonly VersionedKey Job = new("write-csv", 2);
    internal static readonly VersionedKey Workflow = new("export-batch", 2);

    public static void Define(ServiceBuilder service)
    {
        var pool = service.Pool("exports").PerTenantConcurrency(1).PendingCapacity(8, 1, 64);
        var state = new Schema<ExportState>("orders.export.state.v2");
        var input = new Schema<ExportRequest>("orders.export.request.v2");
        var result = new Schema<ExportResult>("orders.export.result.v2");
        var write = service.Job("write-csv", 2, input, result).In(pool).Handler("orders.export.write")
            .Recovery(JobRecovery.Idempotent).KeepReceiptsFor(TimeSpan.FromDays(1));

        service.Workflow("export-batch", 2, state)
            .Dispatch("write-file", write, dispatch => dispatch
                .Request("orders.export.request", Request)
                .Operation("orders.export.operation", Operation)
                .Deadline("orders.export.deadline", Deadline)
                .OnSuccess("orders.export.record", Record, "complete"))
            .End("complete");
    }

    internal static CompiledService Compile()
    {
        var builder = Strategos.Builders.Service.Create(Service);
        Define(builder);
        return Require(ServiceCompiler.Compile(builder.Build()));
    }

    internal static CompiledService VerifyDefinitions()
    {
        var compiled = Compile();
        var portable = Require(ServiceCompiler.CompileJson(
            File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "order-export.service.json"))));
        if (portable.Digest != compiled.Digest
            || RoleArtifacts.Write(portable.Coordinator) != RoleArtifacts.Write(compiled.Coordinator)
            || RoleArtifacts.Write(portable.Dispatcher) != RoleArtifacts.Write(compiled.Dispatcher)
            || RoleArtifacts.Write(portable.Worker) != RoleArtifacts.Write(compiled.Worker))
        {
            throw new InvalidOperationException("The order-export C# and checked-in JSON definitions diverged.");
        }

        var generated = global::Strategos.Generated.ServiceCatalog.For(Service);
        if (generated.GraphDigest != portable.Digest || generated.Role != "Coordinator" ||
            generated.ManifestJson != RoleArtifacts.Write(portable.Coordinator) ||
            generated.RequirementsJson != RoleArtifacts.Write(RoleArtifacts.Requirements(portable.Coordinator)))
        {
            throw new InvalidOperationException("The source generator emitted a different coordinator role.");
        }

        Console.WriteLine($"definition order-export sha256={portable.Digest} roles=coordinator,dispatcher,worker");
        return portable;
    }

    internal static ExportRequest Request(ExportState state)
    {
        if (!ExportSourceSnapshot.Matches(state.Source, state.Rows))
        {
            throw new InvalidOperationException("Order rows must match the pinned source snapshot.");
        }

        return new(state.Batch, state.Source, state.Rows);
    }

    internal static OperationKey Operation(ExportState state) => new($"export:{state.Batch}:{state.Generation}");
    internal static DateTimeOffset Deadline(ExportState state) => state.AdmissionDeadline;
    internal static ExportState Record(ExportState state, ExportResult result)
    {
        if (result.Source != state.Source || result.Rows != state.Rows.Length)
        {
            throw new InvalidOperationException("The export result does not identify the pinned source snapshot.");
        }

        return state with { Result = result };
    }

    private static CompiledService Require(ServiceCompilation result) => result.Service ??
        throw new InvalidOperationException(string.Join(Environment.NewLine, result.Diagnostics));
}

internal sealed class ExportBindings(RoleRequirements requirements, string artifactDigest) : IActivatedContinuationBindings
{
    public string ArtifactDigest { get; } = artifactDigest;

    public ImmutableArray<ActivationComponent> Bindings { get; } =
        [.. requirements.Bindings.Select(binding => new ActivationComponent(binding.Id, artifactDigest))];

    public ImmutableArray<ActivationComponent> Readers { get; } =
        [.. requirements.SchemaIds.Select(schema => new ActivationComponent(schema, artifactDigest))];

    public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context)
    {
        var state = arguments[0].Deserialize(ExportJson.Default.ExportState)
            ?? throw new JsonException("Order Export state is required.");
        return binding switch
        {
            { Id: "orders.export.request", InputSchemas: [OrderExportDefinition.StateSchema], OutputSchema: OrderExportDefinition.InputSchema } =>
                JsonSerializer.SerializeToElement(OrderExportDefinition.Request(state), ExportJson.Default.ExportRequest),
            { Id: "orders.export.operation", InputSchemas: [OrderExportDefinition.StateSchema], OutputSchema: PlatformSchemas.OperationKey } =>
                JsonSerializer.SerializeToElement(OrderExportDefinition.Operation(state).Value, ExportJson.Default.String),
            { Id: "orders.export.deadline", InputSchemas: [OrderExportDefinition.StateSchema], OutputSchema: PlatformSchemas.Instant } =>
                JsonSerializer.SerializeToElement(OrderExportDefinition.Deadline(state), ExportJson.Default.DateTimeOffset),
            { Id: "orders.export.record", OutputSchema: OrderExportDefinition.StateSchema }
                when binding.InputSchemas is [OrderExportDefinition.StateSchema, OrderExportDefinition.ResultSchema] =>
                JsonSerializer.SerializeToElement(OrderExportDefinition.Record(state,
                    arguments[1].Deserialize(ExportJson.Default.ExportResult) ?? throw new JsonException("Order Export result is required.")),
                    ExportJson.Default.ExportState),
            _ => throw new InvalidOperationException($"Unexpected Order Export binding '{binding.Id}'."),
        };
    }
}

internal sealed record OrderRow(string Order, int Quantity);

internal sealed record ExportRequest(string Batch, ExportSourceVersion Source, ImmutableArray<OrderRow> Rows);

internal sealed record ExportResult(ArtifactRefV1 Artifact, Guid EffectId, int Rows, ExportSourceVersion Source);

internal sealed record ExportState(
    string Batch, long Generation, DateTimeOffset AdmissionDeadline, ExportSourceVersion Source, ImmutableArray<OrderRow> Rows,
    ExportResult? Result = null);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, UseStringEnumConverter = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, AllowDuplicateProperties = false,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingDefault)]
[JsonSerializable(typeof(ImmutableArray<OrderRow>), TypeInfoPropertyName = "OrderedRows")]
[JsonSerializable(typeof(ExportState))]
[JsonSerializable(typeof(ExportRequest))]
[JsonSerializable(typeof(ExportResult))]
internal sealed partial class ExportJson : JsonSerializerContext;
