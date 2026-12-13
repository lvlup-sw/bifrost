using System.Collections.Immutable;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Samples.OrderExport;

internal sealed record PrepareExportState(ExportState Export, bool PreviewRequested, int RowCount = 0,
    long TotalQuantity = 0, int GroupCount = 0, int CheckedRows = 0, ExportResult? Preview = null, string? PendingReview = null);

internal sealed record GroupingState(ImmutableArray<OrderRow> Rows, int Count = 0);

internal static class ExportPreparation
{
    [Binding("orders.prepare.await-review")]
    internal static PrepareExportState AwaitReview(PrepareExportState state, DispatchReviewRequired review) =>
        state with { PendingReview = review.Code };

    [Binding("orders.prepare.load-window")]
    internal static PrepareExportState LoadWindow(PrepareExportState state) => state with { RowCount = state.Export.Rows.Length };

    [Binding("orders.prepare.load-columns")]
    internal static PrepareExportState LoadColumns(PrepareExportState state) =>
        state with { TotalQuantity = state.Export.Rows.Sum(row => (long)row.Quantity) };

    [Binding("orders.prepare.merge-metadata")]
    internal static PrepareExportState MergeMetadata(PrepareExportState seed, ImmutableArray<JoinedWorkflowArm<PrepareExportState>> arms) =>
        arms is [{ Arm: "load-window", Outcome: "succeeded" } window, { Arm: "load-columns", Outcome: "succeeded" } columns]
            ? seed with { RowCount = window.State.RowCount, TotalQuantity = columns.State.TotalQuantity }
            : throw new InvalidOperationException("Both metadata reads must succeed before grouping.");

    [Binding("orders.prepare.start-group")]
    internal static GroupingState StartGrouping(PrepareExportState state) => new(state.Export.Rows);

    [Binding("orders.grouping.count")]
    internal static GroupingState CountGroups(GroupingState state) =>
        state with { Count = state.Rows.Select(row => row.Order).Distinct(StringComparer.Ordinal).Count() };

    [Binding("orders.prepare.finish-group")]
    internal static PrepareExportState FinishGrouping(PrepareExportState state, GroupingState child) =>
        state with { GroupCount = child.Count };

    [Binding("orders.prepare.more-pages")]
    internal static bool HasMorePages(PrepareExportState state) => state.CheckedRows < state.RowCount;

    [Binding("orders.prepare.consume-page")]
    internal static PrepareExportState ConsumePage(PrepareExportState state)
    {
        int pageSize = (int)((state.RowCount + 4L) / 5);
        var page = state.Export.Rows.AsSpan(state.CheckedRows, Math.Min(pageSize, state.RowCount - state.CheckedRows));
        foreach (var row in page)
        {
            _ = new OperationKey(row.Order);
        }

        return state with { CheckedRows = state.CheckedRows + page.Length };
    }

    [Binding("orders.prepare.preview-required")]
    internal static bool NeedsPreview(PrepareExportState state) => state.PreviewRequested;

    [Binding("orders.prepare.request")]
    internal static ExportRequest Request(PrepareExportState state) => state.CheckedRows == state.Export.Rows.Length
        ? OrderExportDefinition.Request(state.Export)
        : throw new InvalidOperationException("The source window must be checked before dispatch.");

    [Binding("orders.prepare.preview-operation")]
    internal static OperationKey PreviewOperation(PrepareExportState state) => new($"preview:{state.Export.Batch}:{state.Export.Generation}");

    [Binding("orders.prepare.write-operation")]
    internal static OperationKey WriteOperation(PrepareExportState state) => new($"prepare-export:{state.Export.Batch}:{state.Export.Generation}");

    [Binding("orders.prepare.deadline")]
    internal static DateTimeOffset Deadline(PrepareExportState state) => state.Export.AdmissionDeadline;

    [Binding("orders.prepare.write-deadline")]
    internal static DateTimeOffset WriteDeadline(PrepareExportState state) =>
        state.PreviewRequested ? state.Export.AdmissionDeadline.AddHours(PrepareExport.PreviewTimeoutHours) : state.Export.AdmissionDeadline;

    [Binding("orders.prepare.attach-preview")]
    internal static PrepareExportState AttachPreview(PrepareExportState state, ExportResult result) =>
        result.Artifact.MediaType == "application/json" && result.Source == state.Export.Source && result.Rows == state.RowCount
            ? state with { Preview = result, PendingReview = null }
            : throw new InvalidOperationException("The preview must describe the pinned export.");

    [Binding("orders.prepare.release-preview")]
    internal static PrepareExportState ReleasePreview(PrepareExportState state, CompensationContext context) => state with { Preview = null };

    [Binding("orders.prepare.attach-file")]
    internal static PrepareExportState AttachFile(PrepareExportState state, ExportResult result) =>
        state with { Export = OrderExportDefinition.Record(state.Export, result), PendingReview = null };
}
