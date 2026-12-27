using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string TypedInvoice = """
        using System;
        using Bifrost.Execution;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        internal sealed record Invoice(decimal AmountDue, string Status, decimal AmountPaid, DateTimeOffset Deadline);
        internal sealed record Payment(decimal Amount);

        [Service("invoice-reminders"), IncludesWorkflow<Reminder>]
        internal static partial class Billing
        {
            public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };
            public static Pool Main { get; } = new("billing") { PerTenantConcurrency = 4 };
            public static Job<int, int> SendReminder { get; } = new("send-reminder", 1)
            {
                InputSchema = "invoice.reminder.request.v1", ResultSchema = "invoice.reminder.receipt.v1",
                Pool = Main, HandlerKey = "billing.send-reminder", Recovery = JobRecovery.Idempotent,
            };
            public static MessageContract<Payment> Contract { get; } = new("billing.payment-received.v1", 1);
            public static WorkflowSignal<Payment> PaymentReceived { get; } = new("billing.payment-received", Contract);
        }

        [Workflow("invoice-reminder", 1, "invoice.state.v1")]
        internal sealed class Reminder : Workflow<Invoice>
        {
            public override WorkflowPlan<Invoice> Flow =>
            [
                Delay("grace-period", TimeSpan.FromDays(3)),
                Dispatch(Billing.SendReminder,
                    request: [Binding("invoice.build-reminder")] static (s) => 1,
                    deadline: [Binding("invoice.deadline")] static (s) => s.Deadline,
                    onSuccess: [Binding("invoice.apply-reminder")] static (s, _) => s with { Status = "reminded" },
                    onFailure: [Binding("invoice.reminder-failed")] static (s, _) => s with { Status = "reminder-failed" },
                    onCancelled: [Binding("invoice.reminder-cancelled")] static (s, _) => s with { Status = "reminder-cancelled" },
                    onReviewRequired: AwaitReview, retry: Retry.UpTo(3)),
                AwaitSignal("await-payment", Billing.PaymentReceived,
                    [Binding("invoice.apply-payment")] static (s, p) => s with { Status = "paid", AmountPaid = s.AmountPaid + p.Amount },
                    timeout: TimeSpan.FromDays(7),
                    onTimedOut: [Binding("invoice.mark-overdue")] static (s) => s with { Status = "overdue" },
                    ifTimedOut: [
                        Delay("collections-cooldown",
                            [Binding("invoice.select-cooldown")] static (s) => TimeSpan.FromDays(s.AmountDue >= 1_000m ? 1 : 2)),
                        Finish("sent-to-collections"),
                    ]),
                Finish("paid"),
            ];

            [Binding("invoice.await-review")]
            private static Invoice AwaitReview(Invoice state, DispatchReviewRequired review) => state with { Status = "awaiting-review" };
        }
        """;

    private static string OriginalInvoice => TypedInvoice
        .Replace("public static WorkflowSignal<Payment> PaymentReceived { get; } = new(\"billing.payment-received\", Contract);", "", StringComparison.Ordinal)
        .Replace("Billing.PaymentReceived", "\"billing.payment-received\", Billing.Contract", StringComparison.Ordinal);

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task TypedSignalRetainsTheInvoiceGraphAndEveryRoleArtifact(string role)
    {
        var original = RunForRole(role, OriginalInvoice);
        var typed = RunForRole(role, TypedInvoice);
        await Assert.That(typed.Diagnostics).IsEmpty();
        await Assert.That(original.Diagnostics).IsEmpty();
        await Assert.That(PortableJson(typed)).IsEqualTo(PortableJson(original));
        await Assert.That(RoleArtifact(typed)).IsEqualTo(RoleArtifact(original));
        var compiled = ServiceCompiler.CompileJson(PortableJson(typed)).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(compiled.Digest).IsEqualTo("685f60fac4bd9255ae6d2bd6596649f008690d2941b0ca5eacaeae80b9d86268");
        var table = compiled.Transitions.Single();
        var wait = table.Nodes["await-payment"];
        await Assert.That(wait.Signal).IsEqualTo(new SignalDefinition("billing.payment-received", "billing.payment-received.v1"));
        await Assert.That(wait.Timeout).IsEqualTo(TimeSpan.FromDays(7));
        await Assert.That(((table.FindEdge(wait.Key, EdgeKind.Signaled) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.")).Id).IsEqualTo("invoice.apply-payment");
        var timeoutEdge = TestValue.Required(table.FindEdge(wait.Key, EdgeKind.TimedOut));
        await Assert.That(TestValue.Required(timeoutEdge.Function).Id).IsEqualTo("invoice.mark-overdue");
    }

    [Test]
    public async Task TypedSignalMetadataMatchesTheActivatedReaderAndPreservesBothReducers()
    {
        static (Type Type, CompiledService Service) Build(string source)
        {
            var result = GenerateWithOutput(new RoleOptions("Coordinator"), [("Invoice.cs", source)], out var output);
            using var stream = new MemoryStream();
            var emitted = output.Emit(stream);
            if (!emitted.Success || !result.Diagnostics.IsEmpty)
            {
                throw new InvalidOperationException(string.Join("\n", result.Diagnostics.Concat(emitted.Diagnostics)));
            }

            return (System.Reflection.Assembly.Load(stream.ToArray()).GetType("BillingContinuationBindings", throwOnError: true) ?? throw new InvalidOperationException("Expected non-null value."),
                ServiceCompiler.CompileJson(PortableJson(result)).Service ?? throw new InvalidOperationException("Expected non-null value."));
        }

        var (type, service) = Build(TypedInvoice);
        var typed = (IContinuationBindings)(Activator.CreateInstance(type, JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value."));
        var original = (IContinuationBindings)(Activator.CreateInstance(Build(OriginalInvoice).Type, JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value."));
        var catalog = new WorkflowSignalCatalog(service, typed);
        catalog.Validate();
        var activated = (type.GetMethod("Activate") ?? throw new InvalidOperationException("Expected non-null value.")).Invoke(typed, [service.Coordinator, new string('a', 64)]) ?? throw new InvalidOperationException("Expected non-null value.");
        new WorkflowSignalCatalog(service, activated).Validate();
        var metadata = ((IEnumerable<(string Name, string Schema, int Version, JsonTypeInfo Reader)>)activated).Single();
        await Assert.That(metadata.Version).IsEqualTo(1);
        await Assert.That(metadata.Reader.Type.Name).IsEqualTo("Payment");
        var state = JsonSerializer.SerializeToElement(new { amountDue = 10m, status = "reminded", amountPaid = 0m });
        var payment = JsonSerializer.SerializeToElement(new { amount = 10m });
        foreach (var kind in new[] { EdgeKind.Signaled, EdgeKind.TimedOut })
        {
            var reducer = (service.Transitions.Single().FindEdge("await-payment", kind) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.");
            var args = kind == EdgeKind.Signaled ? new[] { state, payment } : [state];
            var actual = typed.Invoke(reducer, [.. args]);
            await Assert.That(actual.GetRawText()).IsEqualTo(original.Invoke(reducer, [.. args]).GetRawText());
            await Assert.That(actual.GetProperty("status").GetString()).IsEqualTo(kind == EdgeKind.Signaled ? "paid" : "overdue");
        }

        var missing = new JsonSerializerOptions();
        var error = await Assert.ThrowsAsync<TargetInvocationException>(() => Task.FromResult(Activator.CreateInstance(type, missing)));
        await Assert.That(error!.InnerException).IsTypeOf<NotSupportedException>();
    }

    [Test]
    [Arguments("new(\"billing.payment-received.v1\", 1)", "new(\"billing.payment-received.v1\", 0)", "positive signal payload version")]
    [Arguments("Billing.PaymentReceived", "new WorkflowSignal<Payment>(\"payment\", Billing.Contract)", "catalog")]
    [Arguments("public static Pool Main", "public static WorkflowSignal<Payment> Again { get; } = new(\"billing.payment-received\", new(\"other\", 1)); public static Pool Main", "once")]
    [Arguments("public static Pool Main", "public static WorkflowSignal<int> Wrong { get; } = new(\"other\", new(\"billing.payment-received.v1\", 1)); public static Pool Main", "one payload type")]
    public async Task TypedSignalInvalidCatalogPointsAtTheDeclaration(string original, string invalid, string reason)
    {
        var source = TypedInvoice.Replace(original, invalid, StringComparison.Ordinal);
        var diagnostic = RunForRole("Coordinator", source).Diagnostics.Single(d => d.Id == "BF002");
        await Assert.That(diagnostic.GetMessage()).Contains(reason);
        await Assert.That(diagnostic.Location.IsInSource).IsTrue();
        await Assert.That(diagnostic.Location.SourceSpan.Length).IsGreaterThan(0);
    }

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task TypedSignalRejectsStaticConstructorReplacementAcrossOwners(string role)
    {
        var local = TypedInvoice.Replace("received\", Contract);", "received\", new(\"billing.payment-received.v1\", 1));", StringComparison.Ordinal)
            + """

            internal static partial class Billing
            {
                static Billing() => PaymentReceived = new("billing.payment-received", new("billing.payment-received.v1", 2));
            }
            """;
        var external = TypedInvoice.Replace("received\", Contract);", "received\", External.Shared);", StringComparison.Ordinal)
            + """

            internal static class External
            {
                public static MessageContract<Payment> Shared { get; } = new("billing.payment-received.v1", 1);
                static External() => Shared = new("billing.payment-received.v1", 2);
            }
            """;
        var field = external.Replace("static MessageContract<Payment> Shared { get; }", "static readonly MessageContract<Payment> Shared", StringComparison.Ordinal);
        foreach (var (source, message) in new[] { (local, "constructors"), (external, "static constructor"), (field, "get-only contract property") })
        {
            var run = RunForRole(role, source);
            var error = run.Diagnostics.Single(d => d.Id == "BF002");
            await Assert.That(error.GetMessage()).Contains(message);
            await Assert.That(error.Location.IsInSource).IsTrue();
            await Assert.That(run.GeneratedTrees).IsEmpty();
        }
    }

    [Test]
    [Arguments("\"billing.payment-received\"", "\"other-signal\"")]
    [Arguments("\"billing.payment-received.v1\"", "\"other-schema\"")]
    [Arguments("\"billing.payment-received.v1\", 1", "\"billing.payment-received.v1\", 2")]
    public async Task TypedSignalGeneratedDescriptorsRejectRuntimeDrift(string before, string after)
    {
        var result = GenerateWithOutput(new RoleOptions("Coordinator"), [("Invoice.cs", TypedInvoice)], out var output);
        await Assert.That(result.Diagnostics).IsEmpty();

        var authored = output.SyntaxTrees.Single(tree => tree.FilePath == "Invoice.cs");
        var changed = TypedInvoice.Replace(before, after, StringComparison.Ordinal);
        var stale = output.ReplaceSyntaxTree(authored, authored.WithChangedText(Microsoft.CodeAnalysis.Text.SourceText.From(changed)));
        using var stream = new MemoryStream();
        var emitted = stale.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var type = System.Reflection.Assembly.Load(stream.ToArray()).GetType("BillingContinuationBindings", throwOnError: true) ?? throw new InvalidOperationException("Expected non-null value.");
        var error = await Assert.ThrowsAsync<TargetInvocationException>(() =>
            Task.FromResult(Activator.CreateInstance(type, JsonSerializerOptions.Web)));
        await Assert.That(error!.InnerException).IsTypeOf<InvalidOperationException>();
        await Assert.That(error.InnerException!.Message).Contains("billing.payment-received");
    }

#if NET11_0_OR_GREATER
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task TypedSignalOnlyPayloadRejectsUnversionedUnion(string role)
    {
        var source = TypedInvoice.Replace("record Payment(decimal Amount);",
            "record Payment(decimal Amount, Bifrost.Generators.Tests.Services.UnversionedSignal Decision);", StringComparison.Ordinal);
        var unused = TypedInvoice.Replace("public static Pool Main", """
            public static WorkflowSignal<Bifrost.Generators.Tests.Services.UnversionedSignal> Unused { get; } = new("unused", new("unused.v1", 1));
            public static Pool Main
            """, StringComparison.Ordinal);
        foreach (var input in new[] { source, unused })
        {
            var run = RunForRole(role, input);
            var error = run.Diagnostics.Single(d => d.Id == "BF119");
            await Assert.That(error.GetMessage()).Contains("'UnversionedSignal'");
            await Assert.That(run.GeneratedTrees).IsEmpty();
        }
    }
#endif
}

#if NET11_0_OR_GREATER
public union UnversionedSignal(string, int);
#endif
