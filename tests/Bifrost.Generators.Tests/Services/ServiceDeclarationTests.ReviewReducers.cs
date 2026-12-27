// =============================================================================
// <copyright file="ServiceDeclarationTests.ReviewReducers.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Services;
using Bifrost.Tests.Shared;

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

    private static string OutcomeService(bool combined)
    {
        const string methods = """
            [Binding("ship.reduce")]
            private static State Reduce(State s, DispatchOutcome<Receipt> outcome) => outcome switch
            {
                DispatchOutcome<Receipt>.Succeeded ok => s with { Code = ok.Result.Code },
                DispatchOutcome<Receipt>.Failed failed => s with { Code = failed.Failure.Code },
                DispatchOutcome<Receipt>.Cancelled cancelled => s with { Code = cancelled.Cancellation.Reason },
                DispatchOutcome<Receipt>.Superseded newer => s with { Code = newer.Supersession.Generation == 2 ? "new" : "other" },
                DispatchOutcome<Receipt>.ReviewRequired review => s with { Code = review.Review.Code },
                _ => throw new InvalidOperationException(),
            };

            [Binding("ship.reduce:onSuccess")] private static State Complete(State s, Receipt result) => s with { Code = result.Code };
            [Binding("ship.reduce:onFailure")] private static State Fail(State s, DispatchFailure result) => s with { Code = result.Code };
            [Binding("ship.reduce:onCancelled")] private static State Cancel(State s, DispatchCancellation result) => s with { Code = result.Reason };
            [Binding("ship.reduce:onSuperseded")] private static State Replace(State s, DispatchSupersession result) =>
                s with { Code = result.Generation == 2 ? "new" : "other" };
            [Binding("ship.reduce:onReviewRequired")] private static State Review(State s, DispatchReviewRequired result) =>
                s with { Code = result.Code };
            [Binding("ship.undo")] private static State Undo(State s, CompensationContext context) => s with { Code = "undone" };
            """;
        var handlers = combined
            ? "reduce: Reduce"
            : "onSuccess: Complete, onFailure: Fail, onCancelled: Cancel, onSuperseded: Replace, onReviewRequired: Review";
        return InlineService.Replace("public override WorkflowPlan<State>", methods + "\n    public override WorkflowPlan<State>", StringComparison.Ordinal)
            .Replace("onSuccess: static (s, receipt) => s with { Code = receipt.Code }",
                handlers + ", ifFailed: Finish(\"failed\"), policy: new(Compensation: Compensate(\"undo\", Undo))", StringComparison.Ordinal);
    }

    [Test]
    public async Task ExhaustiveReducerPreservesTheFiveCallbacksAndCompensation()
    {
        var (service, adapter, _, _) = CompileInline(OutcomeService(true));
        var (expanded, callbacks, _, _) = CompileInline(OutcomeService(false));
        await Assert.That(service.PortableJson).IsEqualTo(expanded.PortableJson);
        var table = service.Transitions.Single();
        var state = JsonSerializer.SerializeToElement(new { id = "p", deadline = DateTimeOffset.UnixEpoch });
        (EdgeKind Kind, object Payload, string Value, string? Target)[] cases =
        [
            (EdgeKind.Success, new { code = "declined" }, "declined", "done"),
            (EdgeKind.Failure, new { code = "timeout" }, "timeout", "failed"),
            (EdgeKind.Cancelled, new { reason = "cancel" }, "cancel", null),
            (EdgeKind.Superseded, new { generation = 2 }, "new", null),
            (EdgeKind.ReviewRequired, new { code = "reconcile" }, "reconcile", null),
        ];
        foreach (var item in cases)
        {
            var edge = table.FindEdge("send", item.Kind) ?? throw new InvalidOperationException("Expected non-null value.");
            var payload = JsonSerializer.SerializeToElement(item.Payload);
            var actual = adapter.Invoke(edge.Function ?? throw new InvalidOperationException("Expected non-null value."), [state, payload]);
            var expected = callbacks.Invoke(edge.Function ?? throw new InvalidOperationException("Expected non-null value."), [state, payload]);
            await Assert.That(actual.GetRawText()).IsEqualTo(expected.GetRawText());
            await Assert.That(actual.GetProperty("code").GetString()).IsEqualTo(item.Value);
            await Assert.That(edge.Target).IsEqualTo(item.Target);
        }

        var undo = TestValue.Required((table.Nodes["send"].Compensation ?? throw new InvalidOperationException("Expected non-null value.")).Function);
        var context = JsonSerializer.SerializeToElement(new CompensationContext("i", "e"));
        await Assert.That(adapter.Invoke(undo, [state, context]).GetProperty("code").GetString()).IsEqualTo("undone");
    }

    [Test]
    public async Task ExhaustiveReducerRequiresExplicitReviewEvenWithADiscard()
    {
        var source = OutcomeService(true).Replace("DispatchOutcome<Receipt>.ReviewRequired review => s with { Code = review.Review.Code },",
            string.Empty, StringComparison.Ordinal);
        var failure = Run(source).Diagnostics.Single();
        await Assert.That(failure.Id).IsEqualTo("BF002");
        await Assert.That(failure.GetMessage()).Contains("ReviewRequired");
    }
}
