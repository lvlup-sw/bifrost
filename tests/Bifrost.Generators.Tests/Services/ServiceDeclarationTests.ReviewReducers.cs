// =============================================================================
// <copyright file="ServiceDeclarationTests.ReviewReducers.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string ReviewFlowCatalog = """
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        [Service("reviewed"), IncludesWorkflow(typeof(ShipParcel))]
        public static partial class Shipping
        {
            public static Pool Pool { get; } = new("pool");
            public static Job<Parcel, Receipt> Send { get; } = new("send", 1)
                { InputSchema = "parcel.request", ResultSchema = "parcel.receipt", Pool = Pool, HandlerKey = "send" };
        }

        public sealed record Parcel(string Id, string? Tracking, string? PendingReview);

        public sealed record Receipt(string Tracking);

        [Workflow("ship", 1, "parcel")]
        internal sealed class ShipParcel : Workflow<Parcel>
        {
            public override WorkflowPlan<Parcel> Flow =>
            [
                Dispatch("send", Shipping.Send, Request, Deadline, Record/*review*/),
                /*approval*/Finish("done"),
            ];

            [Binding("ship.request")] public static Parcel Request(Parcel parcel) => parcel;
            [Binding("ship.deadline")] public static DateTimeOffset Deadline(Parcel parcel) => DateTimeOffset.UnixEpoch;
            [Binding("ship.record")] public static Parcel Record(Parcel parcel, Receipt receipt) => parcel with { Tracking = receipt.Tracking };
            [Binding("ship.await-review")] public static Parcel AwaitReview(Parcel parcel, DispatchReviewRequired review) =>
                parcel with { PendingReview = review.Code };
        }
        """;

    /// <summary>A flow dispatch that suspends for review with no reducer reports BF113 at the dispatch and still emits its catalog.</summary>
    /// <returns>A task that completes after checking the warning and the emitted catalog.</returns>
    [Test]
    public async Task FlowDispatchWithoutReviewReducerWarnsAndStillEmitsTheCatalog()
    {
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", ReviewFlowCatalog)], out var output);
        var diagnostic = run.Diagnostics.Single();

        await Assert.That(diagnostic.Id).IsEqualTo(ReviewReducerDiagnostics.Id);
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Warning);
        await Assert.That(diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("Dispatch 'send'").And.Contains("onReviewRequired");
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo("Shipping.cs");
        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var catalog = System.Reflection.Assembly.Load(stream.ToArray()).GetType("Shipping", throwOnError: true)!;
        await Assert.That(catalog.GetProperty("CompiledService")).IsNotNull();
    }

    /// <summary>A flow dispatch that reduces the review into its state, or routes review to a target, reports nothing.</summary>
    /// <param name="review">The review handling written into the dispatch.</param>
    /// <returns>A task that completes after checking the diagnostics.</returns>
    [Test]
    [Arguments(", onReviewRequired: AwaitReview")]
    [Arguments(", ifReviewRequired: \"review-send\"")]
    public async Task FlowDispatchThatHandlesReviewReportsNoWarning(string review)
    {
        var source = ReviewFlowCatalog.Replace("/*review*/", review, StringComparison.Ordinal);
        if (review.Contains("ifReviewRequired", StringComparison.Ordinal))
        {
            source = source.Replace("/*approval*/", "Approve(\"review-send\", \"ship.review\"), ", StringComparison.Ordinal);
        }

        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", source)], out _);

        await Assert.That(run.Diagnostics).IsEmpty();
    }

    /// <summary>A route dispatch property with no reducer reports BF113 at its property, and a reducer clears it.</summary>
    /// <returns>A task that completes after checking both catalogs.</returns>
    [Test]
    public async Task RouteDispatchReportsBf113UntilItDeclaresAReviewReducer()
    {
        var silent = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", BoundCatalog)], out _);
        var diagnostic = silent.Diagnostics.Single();
        await Assert.That(diagnostic.Id).IsEqualTo(ReviewReducerDiagnostics.Id);
        await Assert.That(diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains("Dispatch 'send'");
        await Assert.That(diagnostic.Location.SourceTree!.GetText().ToString(diagnostic.Location.SourceSpan))
            .Contains("Dispatch");

        var reduced = BoundCatalog
            .Replace("OnSuccess = Record,", "OnSuccess = Record, OnReviewRequired = Hold,", StringComparison.Ordinal)
            .Replace(
                "[Binding(\"ship.request\")]",
                "[Binding(\"ship.hold\")] private static Parcel Hold(Parcel parcel, DispatchReviewRequired review) => parcel with { Tracking = review.Code };\n            [Binding(\"ship.request\")]",
                StringComparison.Ordinal);
        var quiet = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", reduced)], out _);
        await Assert.That(quiet.Diagnostics).IsEmpty();
    }
}
