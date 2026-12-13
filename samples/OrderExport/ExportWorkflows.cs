using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Samples.OrderExport;

[Workflow("prepare-export", 2, StateSchema)]
internal sealed class PrepareExport : WorkflowDefinition<PrepareExportState>
{
    internal const string StateSchema = "orders.prepare.state.v2";
    internal const string ApprovalGrant = "orders.export.approve";
    internal const int PreviewTimeoutHours = 24;

    public override void Define(WorkflowRoute<PrepareExportState> flow)
    {
        flow.StartWith(LoadMetadata).ForkTo(LoadWindow, LoadColumns);
        flow.From(LoadWindow).Then(MetadataReady);
        flow.From(LoadColumns).Then(MetadataReady);
        flow.From(MetadataReady).WaitFor(LoadWindow, LoadColumns).Then(Group);
        flow.From(Group).Then(PageOrders);

        flow.From(PageOrders).Iterate(ConsumePage).ExitTo(PreviewPolicy);
        flow.From(ConsumePage).Then(PageOrders);

        flow.From(PreviewPolicy).When("preview", ExportPreparation.NeedsPreview, Preview).Otherwise(Write);
        flow.From(Preview).Then(PreviewApproval);
        flow.From(PreviewApproval).IfRejectedOrTimedOut(Closed).Then(Write);
        flow.From(Write).FinishWith(Closed);
    }

    [Node("load-metadata")]
    public Fork LoadMetadata { get; } = new();

    [Node("load-window")]
    public Step<PrepareExportState> LoadWindow { get; } = new() { Run = ExportPreparation.LoadWindow };

    [Node("load-columns")]
    public Step<PrepareExportState> LoadColumns { get; } = new() { Run = ExportPreparation.LoadColumns };

    [Node("metadata-ready")]
    public Join<PrepareExportState> MetadataReady { get; } = new() { Merge = ExportPreparation.MergeMetadata };

    [Node("group-orders")]
    public Subworkflow<PrepareExportState, GroupingState, GroupOrders> Group { get; } = new()
    {
        Input = ExportPreparation.StartGrouping,
        OnCompleted = ExportPreparation.FinishGrouping,
    };

    [Node("page-orders")]
    public Loop<PrepareExportState> PageOrders { get; } = new() { While = ExportPreparation.HasMorePages, MaxIterations = 5 };

    [Node("consume-page")]
    public Step<PrepareExportState> ConsumePage { get; } = new() { Run = ExportPreparation.ConsumePage };

    [Node("preview-policy")]
    public Branch PreviewPolicy { get; } = new();

    [Node("preview")]
    public Dispatch<PrepareExportState, ExportRequest, ExportResult> Preview { get; } = new()
    {
        Job = OrderExportDefinition.Preview,
        Request = ExportPreparation.Request,
        OperationKey = ExportPreparation.PreviewOperation,
        AdmissionDeadline = ExportPreparation.Deadline,
        OnSuccess = ExportPreparation.AttachPreview,
        OnReviewRequired = ExportPreparation.AwaitReview,
        Compensation = new("release-preview", ExportPreparation.ReleasePreview),
    };

    [Node("preview-approval")]
    public Approval PreviewApproval { get; } = new() { RequiredGrant = ApprovalGrant, Timeout = TimeSpan.FromHours(PreviewTimeoutHours) };

    [Node("write")]
    public Dispatch<PrepareExportState, ExportRequest, ExportResult> Write { get; } = new()
    {
        Job = OrderExportDefinition.WriteCsv,
        Request = ExportPreparation.Request,
        OperationKey = ExportPreparation.WriteOperation,
        AdmissionDeadline = ExportPreparation.WriteDeadline,
        OnSuccess = ExportPreparation.AttachFile,
        OnReviewRequired = ExportPreparation.AwaitReview,
    };

    [Node("closed")]
    public End<PrepareExportState> Closed { get; } = new();
}

[Workflow("group-orders", 1, StateSchema)]
internal sealed class GroupOrders : WorkflowDefinition<GroupingState>
{
    internal const string StateSchema = "orders.grouping.state.v1";

    public override void Define(WorkflowRoute<GroupingState> flow) => flow.StartWith(CountGroups).FinishWith(Done);

    [Node("count-groups")]
    public Step<GroupingState> CountGroups { get; } = new() { Run = ExportPreparation.CountGroups };

    [Node("grouping-done")]
    public End<GroupingState> Done { get; } = new();
}

// The original direct-write entry point retains its existing job, schema, and transitions.
[Workflow("export-batch", 2, OrderExportDefinition.StateSchema)]
internal sealed class ExportBatch : WorkflowDefinition<ExportState>
{
    public override void Define(WorkflowRoute<ExportState> flow) => flow.StartWith(Write).FinishWith(Complete);

    [Node("write-file")]
    public Dispatch<ExportState, ExportRequest, ExportResult> Write { get; } = new()
    {
        Job = OrderExportDefinition.WriteCsv,
        Request = OrderExportDefinition.Request,
        OperationKey = OrderExportDefinition.Operation,
        AdmissionDeadline = OrderExportDefinition.Deadline,
        OnSuccess = OrderExportDefinition.Record,
        OnReviewRequired = OrderExportDefinition.AwaitReview,
    };

    [Node("complete")]
    public End<ExportState> Complete { get; } = new();
}
