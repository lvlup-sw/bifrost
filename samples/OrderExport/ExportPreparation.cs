using System.Collections.Immutable;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Samples.OrderExport;

internal sealed record PrepareExportState(ExportState Export, bool PreviewRequested, int RowCount = 0,
    long TotalQuantity = 0, int GroupCount = 0, int CheckedRows = 0, bool MetadataReady = false, ExportResult? Preview = null, string? PendingReview = null);

internal sealed record GroupingState(ExportSourceVersion Source, int Count = 0);

internal static class ExportPreparation
{
    [Binding("orders.prepare.await-review")]
    internal static PrepareExportState AwaitReview(PrepareExportState state, DispatchReviewRequired review) =>
        state with { PendingReview = review.Code };

    [Binding("orders.prepare.load-window")]
    internal static PrepareExportState LoadWindow(PrepareExportState state) => state with { RowCount = state.Export.Rows.Length };

    [Binding("orders.prepare.load-columns")]
    internal static PrepareExportState LoadColumns(PrepareExportState state) =>
        state with { TotalQuantity = state.Export.Source.TotalQuantity };

    [Binding("orders.prepare.merge-metadata")]
    internal static PrepareExportState MergeMetadata(PrepareExportState seed, ImmutableArray<JoinedWorkflowArm<PrepareExportState>> arms) =>
        seed with
        {
            RowCount = arms[0].State.RowCount,
            TotalQuantity = arms[1].State.TotalQuantity,
            MetadataReady = arms.Length == 2 && arms[0].Arm == "load-window" && arms[0].Outcome == "succeeded"
                && arms[1].Arm == "load-columns" && arms[1].Outcome == "succeeded",
        };

    [Binding("orders.prepare.start-group")]
    internal static GroupingState StartGrouping(PrepareExportState state) => new(state.Export.Source, 0);

    [Binding("orders.grouping.count")]
    internal static GroupingState CountGroups(GroupingState state) =>
        state with { Count = state.Source.GroupCount };

    [Binding("orders.prepare.finish-group")]
    internal static PrepareExportState FinishGrouping(PrepareExportState state, GroupingState child) =>
        state with { GroupCount = child.Count };

    [Binding("orders.prepare.more-pages")]
    internal static bool HasMorePages(PrepareExportState state) => state.CheckedRows < state.RowCount;

    [Binding("orders.prepare.consume-page")]
    internal static PrepareExportState ConsumePage(PrepareExportState state) =>
        state with
        {
            CheckedRows = checked(state.RowCount - state.CheckedRows) <= state.Export.Source.PageSize
                ? state.RowCount : checked(state.CheckedRows + state.Export.Source.PageSize),
        };

    [Binding("orders.prepare.preview-required")]
    internal static bool NeedsPreview(PrepareExportState state) => state.PreviewRequested;

    [Binding("orders.prepare.request")]
    internal static ExportRequest Request(PrepareExportState state) =>
        new(state.Export.Batch, state.Export.Source, state.Export.Rows, state.CheckedRows,
            state.MetadataReady && state.GroupCount == state.Export.Source.GroupCount && state.TotalQuantity == state.Export.Source.TotalQuantity);

    [Binding("orders.prepare.preview-operation")]
    internal static OperationKey PreviewOperation(PrepareExportState state) => new($"preview:{state.Export.Batch}:{state.Export.Generation}");

    [Binding("orders.prepare.write-operation")]
    internal static OperationKey WriteOperation(PrepareExportState state) => new($"prepare-export:{state.Export.Batch}:{state.Export.Generation}");

    [Binding("orders.prepare.deadline")]
    internal static DateTimeOffset Deadline(PrepareExportState state) => state.Export.AdmissionDeadline;

    [Binding("orders.prepare.write-deadline")]
    internal static DateTimeOffset WriteDeadline(PrepareExportState state) =>
        state.PreviewRequested ? state.Export.AdmissionDeadline + TimeSpan.FromHours(24) : state.Export.AdmissionDeadline;

    [Binding("orders.prepare.attach-preview")]
    internal static PrepareExportState AttachPreview(PrepareExportState state, ExportResult result) =>
        state with { Preview = result, PendingReview = null };

    [Binding("orders.prepare.release-preview")]
    internal static PrepareExportState ReleasePreview(PrepareExportState state, CompensationContext context) => state with { Preview = null };

    [Binding("orders.prepare.attach-file")]
    internal static PrepareExportState AttachFile(PrepareExportState state, ExportResult result) =>
        state with { Export = state.Export with { Result = result, PendingReview = null }, PendingReview = null };
}
