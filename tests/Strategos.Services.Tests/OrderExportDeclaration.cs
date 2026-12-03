// =============================================================================
// <copyright file="OrderExportDeclaration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Contracts;

namespace Strategos.Services.Tests;

[Service("order-export")]
internal static partial class OrderExportDeclaration
{
    public static void Define(ServiceBuilder service)
    {
        var state = new Schema<ExportState>("orders.state.v1");
        var childState = new Schema<GroupingState>("orders.grouping-state.v1");
        var request = new Schema<ExportOrders>("orders.request.v1");
        var file = new Schema<ArtifactRefV1>("orders.file.v1");
        var preview = new Schema<ArtifactRefV1>("orders.preview.v1");
        var exports = service.Pool("exports").PerTenantConcurrency(2).PendingCapacity(64, 1, 256);
        var write = service.Job("export-orders", 1, request, file).In(exports).Handler("orders.export.write")
            .Recovery(JobRecovery.Idempotent);
        var inspect = service.Job("preview-orders", 1, request, preview).In(exports).Handler("orders.export.preview");
        var grouping = service.Workflow("group-orders", 1, childState).End("grouping-done");

        service.Workflow("prepare-export", 2, state)
            .Fork("load-metadata", "load-window", "load-columns")
            .Step("load-window", "orders.export.load-window", ExportFlow.LoadWindow, "metadata-ready")
            .Step("load-columns", "orders.export.load-columns", ExportFlow.LoadColumns, "metadata-ready")
            .Join("metadata-ready", "group-orders", "load-window", "load-columns")
            .Subworkflow("group-orders", grouping, "orders.export.start-group", ExportFlow.StartGrouping,
                "orders.export.finish-group", ExportFlow.FinishGrouping, "page-orders")
            .Loop("page-orders", 5, "orders.export.more-pages", ExportFlow.HasMorePages, "consume-page", "preview-policy")
            .Step("consume-page", "orders.export.consume-page", ExportFlow.ConsumePage, "page-orders")
            .Branch("preview-policy", branch => branch
                .When("preview", "orders.export.preview-required", ExportFlow.NeedsPreview, "preview")
                .Otherwise("write"))
            .Dispatch("preview", inspect, step => step
                .Request("orders.export.request", ExportFlow.Request)
                .Operation("orders.export.preview-operation", ExportFlow.PreviewOperation)
                .Deadline("orders.export.deadline", ExportFlow.Deadline)
                .OnSuccess("orders.export.attach-preview", ExportFlow.AttachPreview, "preview-approval"),
                policy => policy.Compensate("release-preview", "orders.export.release-preview", ExportFlow.ReleasePreview))
            .Approval("preview-approval", "orders.export.approve", "write", "closed")
            .Dispatch("write", write, step => step
                .Request("orders.export.request", ExportFlow.Request)
                .Operation("orders.export.write-operation", ExportFlow.ExportOperation)
                .Deadline("orders.export.deadline", ExportFlow.Deadline)
                .OnSuccess("orders.export.attach-file", ExportFlow.AttachFile, "closed"))
            .End("closed");

        service.Schedule("overnight", 3, write, CadenceDefinition.CronExpression("30 2 * * *"))
            .InTimeZone("America/Los_Angeles").OnMissed(MissedOccurrencePolicy.Replay, 2)
            .Input("orders.export.scheduled-request", ExportFlow.FromOccurrence);
    }

    internal sealed record ExportOrders(string Batch);

    internal sealed record GroupingState(string Batch);

    internal sealed record ExportState(
        ExportOrders Request,
        DateTimeOffset Deadline,
        int Pages,
        bool PreviewRequested,
        ArtifactRefV1? Preview = null,
        ArtifactRefV1? File = null);

    private static class ExportFlow
    {
        public static ExportState LoadWindow(ExportState state) => state;

        public static ExportState LoadColumns(ExportState state) => state;

        public static GroupingState StartGrouping(ExportState state) => new(state.Request.Batch);

        public static ExportState FinishGrouping(ExportState state, GroupingState grouping) =>
            state with { Request = new ExportOrders(grouping.Batch) };

        public static bool HasMorePages(ExportState state) => state.Pages > 0;

        public static ExportState ConsumePage(ExportState state) => state with { Pages = state.Pages - 1 };

        public static bool NeedsPreview(ExportState state) => state.PreviewRequested;

        public static ExportOrders Request(ExportState state) => state.Request;

        public static OperationKey PreviewOperation(ExportState state) => new("preview:" + state.Request.Batch);

        public static OperationKey ExportOperation(ExportState state) => new("export:" + state.Request.Batch);

        public static DateTimeOffset Deadline(ExportState state) => state.Deadline;

        public static ExportState AttachPreview(ExportState state, ArtifactRefV1 artifact) => state with { Preview = artifact };

        public static ExportState AttachFile(ExportState state, ArtifactRefV1 artifact) => state with { File = artifact };

        public static ExportState ReleasePreview(ExportState state, CompensationContext context) => state with { Preview = null };

        public static ExportOrders FromOccurrence(ScheduleOccurrence occurrence) =>
            new(occurrence.OccursAt.ToUniversalTime().ToString("yyyyMMddHHmm", System.Globalization.CultureInfo.InvariantCulture));
    }
}
