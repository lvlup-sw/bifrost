// =============================================================================
// <copyright file="WorkflowAuthoringTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Services;
using Bifrost.Services.Routes;
using Bifrost.SleepAndSignals;

using Payments;

namespace Basileus.Smoke.Tests;

public sealed class WorkflowAuthoringTests
{
    [Test]
    public async Task InvoiceReminderHandlesPaymentAndTimeout()
    {
        var table = ReminderCatalog.CompiledService.Transitions.Single();
        var json = ReminderJson.Default;
        var bindings = new ReminderCatalogContinuationBindings(json.Options);
        var invoice = new InvoiceState("INV-1", "acme", 250m, DateTimeOffset.UnixEpoch.AddDays(30));
        var receipt = new ReminderReceipt("mail-1", DateTimeOffset.UnixEpoch);
        var reminded = bindings.Invoke(table.FindEdge("send-reminder", EdgeKind.Success)!.Function!,
            [JsonSerializer.SerializeToElement(invoice, json.InvoiceState), JsonSerializer.SerializeToElement(receipt, json.ReminderReceipt)]);
        var payment = JsonSerializer.SerializeToElement(new PaymentReceived(250m, "payment-1"), json.PaymentReceived);
        var paid = bindings.Invoke(table.FindEdge("await-payment", EdgeKind.Signaled)!.Function!, [reminded, payment]);
        var overdue = bindings.Invoke(table.FindEdge("await-payment", EdgeKind.TimedOut)!.Function!, [reminded]);

        await Assert.That(paid.Deserialize(json.InvoiceState)).IsEqualTo(
            invoice with { Status = "paid", ReminderMessageId = "mail-1", AmountPaid = 250m });
        await Assert.That(overdue.Deserialize(json.InvoiceState)).IsEqualTo(
            invoice with { Status = "overdue", ReminderMessageId = "mail-1" });
    }

    [Test]
    public async Task PaymentDecisionsKeepTheirRoutesAfterReplay()
    {
#if NET11_0_OR_GREATER
        await Assert.That(typeof(System.Runtime.CompilerServices.IUnion).IsAssignableFrom(typeof(PaymentDecision))).IsTrue();
#else
        await Assert.That(typeof(PaymentDecision).IsValueType).IsTrue();
#endif
        var table = Checkout.CompiledService.Transitions.Single();
        var bindings = new CheckoutContinuationBindings(OrderJson.Default.Options);
        var initial = JsonSerializer.SerializeToElement(new Order("1", DateTimeOffset.UnixEpoch,
            new PaymentDecision(new RequiresReview("pending"))), OrderJson.Default.Order);
        var fixtures = JsonElement.Parse(File.ReadAllBytes(Path.Combine(AppContext.BaseDirectory, "payment-union.json")));
        var retained = fixtures.GetProperty("retained").GetProperty("decision");
        foreach (var result in fixtures.GetProperty("valid").EnumerateArray().Append(retained))
        {
            var state = bindings.Invoke(table.FindEdge("charge", EdgeKind.Success)!.Function!, [initial, result]);
            var restored = state.Deserialize(OrderJson.Default.Order)!;
            var replay = JsonSerializer.SerializeToElement(restored, OrderJson.Default.Order);
            var selected = table.SelectBranch("decision", guard => bindings.Invoke(guard, [replay]).GetBoolean());
            var expected = result.GetProperty("tag").GetString() switch
            {
                "authorized" => "approved",
                "declined" => "refused",
                "requires-review" => "manual",
                _ => throw new InvalidDataException("Unknown payment fixture."),
            };
            await Assert.That(selected.Target).IsEqualTo(expected);
            await Assert.That(JsonElement.DeepEquals(replay.GetProperty("Decision"), result)).IsTrue();
        }

        var failure = table.FindEdge("charge", EdgeKind.Failure)!;
        var payload = JsonSerializer.SerializeToElement(new DispatchFailure("transport"), OrderJson.Default.DispatchFailure);
        var failed = bindings.Invoke(failure.Function!, [initial, payload]).Deserialize(OrderJson.Default.Order)!;
        await Assert.That(failure.Target).IsEqualTo("failed");
        await Assert.That(failed.FailureCode).IsEqualTo("transport");
        await Assert.That(failed.Decision.Value).IsEqualTo(new RequiresReview("pending"));
    }
}

internal sealed record Order(string Id, DateTimeOffset Deadline, PaymentDecision Decision, bool RequiresAttention = false, string? FailureCode = null);

internal enum Destination { Accept, Decline, Review }

[JsonSerializable(typeof(Order))]
[JsonSerializable(typeof(DispatchFailure))]
[JsonSerializable(typeof(PaymentDecision))]
internal sealed partial class OrderJson : JsonSerializerContext;

[Service("checkout"), IncludesWorkflow<Pay>]
internal static partial class Checkout
{
    public static Pool Billing { get; } = new("billing");

    public static Job<string, PaymentDecision> Charge { get; } = new("charge", 1)
        { InputSchema = "payment.id.v1", ResultSchema = "payment.decision.v1", Pool = Billing, HandlerKey = "charge" };
}

[Workflow("pay", 1, "order.v1")]
internal sealed class Pay : Workflow<Order>
{
    private static WorkflowPlan<Order> Process =>
    [
        Dispatch(Checkout.Charge, reduce: Apply, request: static order => order.Id,
            deadline: static order => order.Deadline, ifFailed: Finish("failed")),
    ];

    public override WorkflowPlan<Order> Flow =>
    [
        ..Process,
        Branch("decision", Choose,
        [
            When(Destination.Accept, "authorized", [Finish("approved")]),
            When(Destination.Decline, "declined", [Finish("refused")]),
            When(Destination.Review, "requires-review", [Finish("manual")]),
        ]),
    ];

    [Binding("payment.apply")]
    private static Order Apply(Order order, DispatchOutcome<PaymentDecision> outcome) => outcome switch
    {
        DispatchOutcome<PaymentDecision>.Succeeded ok => order with { Decision = ok.Result },
        DispatchOutcome<PaymentDecision>.Failed failed => order with { FailureCode = failed.Failure.Code },
        DispatchOutcome<PaymentDecision>.ReviewRequired => order with { RequiresAttention = true },
        DispatchOutcome<PaymentDecision>.Cancelled => order,
        DispatchOutcome<PaymentDecision>.Superseded => order,
#if NET11_0_OR_GREATER
        null => throw new ArgumentNullException(nameof(outcome)),
#else
        _ => throw new ArgumentOutOfRangeException(nameof(outcome)),
#endif
    };

    private static Destination Choose(Order order) =>
#if NET11_0_OR_GREATER
        order.Decision switch
#else
        order.Decision.Value switch
#endif
        {
            Authorized => Destination.Accept,
            Declined => Destination.Decline,
            RequiresReview => Destination.Review,
#if NET11_0_OR_GREATER
            null => (Destination)(-1),
#else
            _ => (Destination)(-1),
#endif
        };
}
