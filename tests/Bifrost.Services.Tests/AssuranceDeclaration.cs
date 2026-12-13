// =============================================================================
// <copyright file="AssuranceDeclaration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Contracts;

namespace Bifrost.Services.Tests;

internal static partial class AssuranceDeclaration
{
    public static void Define(ServiceBuilder service)
    {
        var state = new Schema<ReviewState>("assurance.state.v1");
        var request = new Schema<ReviewRequest>("assurance.request.v1");
        var report = new Schema<ArtifactRefV1>("assurance.review-report.v1");
        var reviews = service.Pool("reviews").PerTenantConcurrency(1).PendingCapacity(32, 1, 64);
        var review = service.Job("review-pr", 1, request, report).In(reviews).Recovery(JobRecovery.Idempotent).Handler("assurance.review.run")
            .RequiresDependency("static-review").KeepReceiptsFor(TimeSpan.FromDays(1));
        service.Workflow("review-generation", 1, state)
            .Dispatch("review-head", review, step => step
                .Request("assurance.review.request", ReviewFlow.Request)
                .Operation("assurance.review.operation", ReviewFlow.Operation)
                .Deadline("assurance.review.deadline", ReviewFlow.Deadline)
                .OnSuccess("assurance.review.record-report", ReviewFlow.RecordReport, "prepare-publication")
                .OnFailure("assurance.review.record-failure", ReviewFlow.RecordFailure)
                .OnCancelled("assurance.review.cancel", ReviewFlow.RecordCancellation)
                .OnSuperseded("assurance.review.supersede", ReviewFlow.RecordSupersession)
                .OnReviewRequired("assurance.review.reconcile", ReviewFlow.RecordReview, "review-decision"),
                policy => policy.Retry(3, TimeSpan.FromSeconds(2)).Timeout(TimeSpan.FromMinutes(4)))
            .Approval("review-decision", "assurance.reconcile", "prepare-publication", "closed")
            .Step("prepare-publication", "assurance.review.prepare-publication", ReviewFlow.PreparePublication, "closed")
            .End("closed");
    }

    internal sealed record ReviewRequest(string Repository, string Head);

    internal sealed record ReviewState(
        ReviewRequest Request,
        DateTimeOffset Deadline,
        ArtifactRefV1? Report = null,
        string? Status = null,
        bool PublicationPending = false);

    private static class ReviewFlow
    {
        public static ReviewRequest Request(ReviewState state) => state.Request;

        public static OperationKey Operation(ReviewState state) => new("review:" + state.Request.Head);

        public static DateTimeOffset Deadline(ReviewState state) => state.Deadline;

        public static ReviewState RecordReport(ReviewState state, ArtifactRefV1 report) =>
            state with { Report = report, Status = "ready" };

        public static ReviewState RecordFailure(ReviewState state, DispatchFailure failure) =>
            state with { Status = failure.Code };

        public static ReviewState RecordCancellation(ReviewState state, DispatchCancellation detail) =>
            state with { Status = detail.Reason ?? "cancelled" };

        public static ReviewState RecordSupersession(ReviewState state, DispatchSupersession detail) =>
            state with { Status = $"superseded:{detail.Generation}" };

        public static ReviewState RecordReview(ReviewState state, DispatchReviewRequired detail) =>
            state with { Status = detail.Code };

        public static ReviewState PreparePublication(ReviewState state) =>
            state with { PublicationPending = state.Report is not null };
    }
}
