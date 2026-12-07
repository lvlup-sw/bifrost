using System.Collections.Immutable;
using System.Text.Json;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Samples.OrderExport;

internal sealed class ExportBindings(RoleRequirements requirements, string artifactDigest) : IActivatedContinuationBindings
{
    public string ArtifactDigest { get; } = artifactDigest;

    public ImmutableArray<ActivationComponent> Bindings { get; } =
        [.. requirements.Bindings.Select(binding => new ActivationComponent(binding.Id, artifactDigest))];

    public ImmutableArray<ActivationComponent> Readers { get; } =
        [.. requirements.SchemaIds.Select(schema => new ActivationComponent(schema, artifactDigest))];

    public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context)
    {
        if (binding.InputSchemas[0] is PrepareExport.StateSchema or GroupOrders.StateSchema)
        {
            return InvokePreparation(binding, arguments);
        }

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

    private static JsonElement InvokePreparation(BindingReference binding, ImmutableArray<JsonElement> arguments)
    {
        var json = ExportJson.Default;
        if (binding.Id == "orders.grouping.count")
        {
            return JsonSerializer.SerializeToElement(ExportPreparation.CountGroups(Read<GroupingState>(arguments[0])), json.GroupingState);
        }

        var state = Read<PrepareExportState>(arguments[0]);
        return binding.Id switch
        {
            "orders.prepare.load-window" => Element(ExportPreparation.LoadWindow(state)),
            "orders.prepare.load-columns" => Element(ExportPreparation.LoadColumns(state)),
            "orders.prepare.merge-metadata" => Element(ExportPreparation.MergeMetadata(state, arguments[1].Deserialize(json.JoinedArms))),
            "orders.prepare.start-group" => JsonSerializer.SerializeToElement(ExportPreparation.StartGrouping(state), json.GroupingState),
            "orders.prepare.finish-group" => Element(ExportPreparation.FinishGrouping(state, Read<GroupingState>(arguments[1]))),
            "orders.prepare.more-pages" => JsonSerializer.SerializeToElement(ExportPreparation.HasMorePages(state), json.Boolean),
            "orders.prepare.consume-page" => Element(ExportPreparation.ConsumePage(state)),
            "orders.prepare.preview-required" => JsonSerializer.SerializeToElement(ExportPreparation.NeedsPreview(state), json.Boolean),
            "orders.prepare.request" => JsonSerializer.SerializeToElement(ExportPreparation.Request(state), json.ExportRequest),
            "orders.prepare.preview-operation" => JsonSerializer.SerializeToElement(ExportPreparation.PreviewOperation(state).Value, json.String),
            "orders.prepare.write-operation" => JsonSerializer.SerializeToElement(ExportPreparation.WriteOperation(state).Value, json.String),
            "orders.prepare.deadline" => JsonSerializer.SerializeToElement(ExportPreparation.Deadline(state), json.DateTimeOffset),
            "orders.prepare.write-deadline" => JsonSerializer.SerializeToElement(ExportPreparation.WriteDeadline(state), json.DateTimeOffset),
            "orders.prepare.attach-preview" => Element(ExportPreparation.AttachPreview(state, Read<ExportResult>(arguments[1]))),
            "orders.prepare.release-preview" => Element(ExportPreparation.ReleasePreview(state, Read<CompensationContext>(arguments[1]))),
            "orders.prepare.attach-file" => Element(ExportPreparation.AttachFile(state, Read<ExportResult>(arguments[1]))),
            _ => throw new InvalidOperationException($"Unexpected Order Export binding '{binding.Id}'."),
        };
    }

    private static JsonElement Element(PrepareExportState state) => JsonSerializer.SerializeToElement(state, ExportJson.Default.PrepareExportState);

    private static T Read<T>(JsonElement value) where T : class => value.Deserialize<T>(ExportJson.Default.Options)
        ?? throw new JsonException($"Expected a {typeof(T).Name} value.");
}
