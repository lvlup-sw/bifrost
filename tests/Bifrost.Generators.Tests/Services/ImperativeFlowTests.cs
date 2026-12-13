extern alias probe;

using Bifrost.Services.Compilation;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.FlowAnalysis;
using Flow = probe::Bifrost.Generators.Services.ControlFlow;

namespace Bifrost.Generators.Tests.Services;

public sealed class ImperativeFlowTests
{
    private const string Control = "Controls/Invoice.cs";
    private const string Body = "Invoice/Reminder.cs";

    [Test]
    public async Task OnlyTheSuccessValueCrossesTwoWaitsAndAOneSidedRead()
    {
        var source = ImperativeCompiler.Read(Body)
            .Replace("await workflow.DelayAsync", "var amount = InvoiceBindings.Balance(state); await workflow.DelayAsync", StringComparison.Ordinal)
            .Replace("InvoiceBindings.Balance(state),", "amount,", StringComparison.Ordinal)
            .Replace("var payment =", "await workflow.DelayAsync(\"pause\", TimeSpan.FromDays(1)); var payment =", StringComparison.Ordinal)
            .Replace("payment.Received switch", "payment switch", StringComparison.Ordinal)
            .Replace("true =>", "{ Received: true, Value: var paid } =>", StringComparison.Ordinal)
            .Replace("payment.Value", "paid", StringComparison.Ordinal)
            .Replace("false =>", "{ Received: false } =>", StringComparison.Ordinal);
        var input = ImperativeCompiler.Replace(ImperativeCompiler.Input(Control, Body), Body, source);
        var method = ImperativeCompiler.Run(input).Activate("Billing");
        var reference = ImperativeCompiler.Replace(ImperativeCompiler.Input(Control), Control,
            ImperativeCompiler.Read(Control).Replace("AwaitSignal(", "Delay(\"pause\", TimeSpan.FromDays(1)), AwaitSignal(", StringComparison.Ordinal));
        var baseline = ImperativeCompiler.Run(reference, false).Activate("Billing");
        await Assert.That(TraceComparison.Artifacts(method.Service)).IsEqualTo(TraceComparison.Artifacts(baseline.Service));
        await Assert.That(Live(input).SequenceEqual(["amount", "", "receipt", "receipt"])).IsTrue();
        var sent = method.Invoke("invoice.sent", ExecutionFixtures.Json(ExecutionFixtures.Issued), ExecutionFixtures.Json(ExecutionFixtures.Sent));
        var overdue = method.Invoke("invoice.overdue", sent);
        await Assert.That(overdue.GetProperty("collectionId").GetString()).IsEqualTo("message-42");
    }

    [Test]
    public async Task SharedContinuationHasOneKeyAndBothEdgesPreserveState()
    {
        var input = Plan("""
            await workflow.DelayAsync("start", TimeSpan.FromDays(1));
            if (workflow.Decide("balance", Decisions.Owes(state)))
            {
                workflow.Step("positive", Decisions.Increase(state));
            }
            else
            {
                workflow.Step("empty", Decisions.Decrease(state));
            }

            await workflow.DelayAsync("shared", TimeSpan.FromDays(2));
            return workflow.Finish("done", state);
            """);
        var method = ImperativeCompiler.Run(input).Activate("Billing");
        var table = method.Service.Transitions.Single();
        foreach (var (amount, key, expected) in new[] { (3, "positive", 4), (0, "empty", -1) })
        {
            var state = ExecutionFixtures.Json(ExecutionFixtures.Issued with { Balance = amount });
            var owes = method.Invoke("owes", state).GetBoolean();
            var selected = table.FindEdge("balance", owes ? EdgeKind.Case : EdgeKind.Otherwise)!;
            await Assert.That(selected.Target).IsEqualTo(key);
            await Assert.That(table.FindEdge(key, EdgeKind.Next)!.Target).IsEqualTo("shared");
            var updated = method.Invoke(owes ? "increase" : "decrease", state);
            await Assert.That(updated.GetProperty("balance").GetInt32()).IsEqualTo(expected);
            await Assert.That(state.GetProperty("balance").GetInt32()).IsEqualTo(amount);
        }

        await Assert.That(table.FindEdge("shared", EdgeKind.Next)!.Target).IsEqualTo("done");
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ApprovalLocalAndImmediateAwaitKeepTwoDecisionEdges(bool local)
    {
        var condition = local ? "var approved = await " : "if (await ";
        condition += "workflow.ApproveAsync(\"review\", \"billing.review\", TimeSpan.FromDays(1))";
        condition += local ? "; if (approved)" : ")";
        var input = Plan(condition + """
            { return workflow.Finish("yes", state); }
            else { return workflow.Finish("no", state); }
            """);
        var assembly = System.Reflection.Assembly.Load(ImperativeCompiler.Run(input).Emit());
        var service = (CompiledService)assembly.GetType("Bifrost.ImperativeProbe.Billing")!
            .GetProperty("CompiledService")!.GetValue(null)!;
        var table = service.Transitions.Single();
        await Assert.That(table.FindEdge("review", EdgeKind.Approved)!.Target).IsEqualTo("yes");
        await Assert.That(table.FindEdge("review", EdgeKind.Rejected)!.Target).IsEqualTo("no");
        await Assert.That(Live(input).Single()).IsEqualTo(string.Empty);
    }

    [Test]
    public async Task BothSuccessorsContributeToSuspensionLiveness()
    {
        var input = Plan("""
            var left = state.Balance;
            var right = state.Status;
            await workflow.DelayAsync("start", TimeSpan.FromDays(1));
            if (state.Balance == 0)
            {
                return state with { Balance = left };
            }
            else
            {
                return state with { Status = right };
            }
            """);
        await Assert.That(Live(input).Single()).IsEqualTo("left,right");
        await Assert.That(ImperativeCompiler.Run(input).Sources).IsEmpty();
    }

    [Test]
    [Arguments("true =>", "true when payment.Received =>")]
    [Arguments("true =>", "false =>")]
    [Arguments("false =>", "_ =>")]
    [Arguments("return payment.Received", "if (state.Balance == 0) return payment.Received")]
    public async Task MissingOrOverlappingOutcomesNeverEmitPartialArtifacts(string from, string to)
    {
        var source = ImperativeCompiler.Read(Body).Replace(from, to, StringComparison.Ordinal);
        var input = ImperativeCompiler.Replace(ImperativeCompiler.Input(Control, Body), Body, source);
        var output = ImperativeCompiler.Run(input);
        await Assert.That(output.Sources).IsEmpty();
        await Assert.That(output.Diagnostics.Any(d => d.Severity == DiagnosticSeverity.Error && d.Location.SourceTree == input.SyntaxTrees.Last())).IsTrue();
    }

    [Test]
    public async Task ClosedBusinessSwitchAndNestedApprovalUseExistingTypedRoutes()
    {
        const string orders = "Controls/Order.cs";
        var source = """
            using System;
            using Bifrost.Experimental;
            using Bifrost.Services;
            namespace Bifrost.ImperativeProbe;
            internal sealed class Pay : IWorkflow<Order>
            {
                [DurableBody("pay", 1, "order.v1")]
                private static async WorkflowTask<Order> ExecuteAsync(WorkflowContext workflow, Order state)
                {
                    await workflow.DispatchAsync("charge", OrderCatalog.Charge,
                        OrderBindings.Id(state), OrderBindings.Deadline(state), maxAttempts: 3,
                        onFailure: nameof(OrderBindings.Failed), onCancelled: nameof(OrderBindings.Cancelled),
                        onSuperseded: nameof(OrderBindings.Superseded), onReviewRequired: nameof(OrderBindings.OperatorReview),
                        success: nameof(OrderBindings.Charged), reducers: typeof(OrderBindings));
                    switch (workflow.Route("decision", OrderBindings.Choose(state)))
                    {
                        case OrderBindings.Destination.Accept:
                            workflow.Label("authorized");
                            workflow.Step("approve", OrderBindings.Approved(state));
                            return workflow.Finish("paid", state);
                        case OrderBindings.Destination.Decline:
                            workflow.Label("declined");
                            workflow.Step("refuse", OrderBindings.Declined(state));
                            return workflow.Finish("refused", state);
                        case OrderBindings.Destination.Review:
                            workflow.Label("requires-review");
                            workflow.Step("refer", OrderBindings.Manual(state));
                            if (await workflow.ApproveAsync("review", "billing.review", TimeSpan.FromDays(1)))
                            {
                                workflow.Step("accept", OrderBindings.Approved(state));
                                return workflow.Finish("yes", state);
                            }
                            else
                            {
                                workflow.Step("reject", OrderBindings.Rejected(state));
                                return workflow.Finish("no", state);
                            }
                        default:
                            return workflow.Unreachable<Order>();
                    }
                }
            }
            """;
        var input = ImperativeCompiler.Replace(ImperativeCompiler.Input(orders, Body), Body, source);
        var method = ImperativeCompiler.Run(input).Activate("OrderCatalog");
        var baseline = ImperativeCompiler.Run(ImperativeCompiler.Input(orders), false).Activate("OrderCatalog");
        await Assert.That(TraceComparison.Artifacts(method.Service)).IsEqualTo(TraceComparison.Artifacts(baseline.Service));
        var missing = source.Remove(source.IndexOf("case OrderBindings.Destination.Accept", StringComparison.Ordinal),
            source.IndexOf("case OrderBindings.Destination.Decline", StringComparison.Ordinal) -
            source.IndexOf("case OrderBindings.Destination.Accept", StringComparison.Ordinal));
        var output = ImperativeCompiler.Run(ImperativeCompiler.Replace(input, Body, missing));
        await Assert.That(output.Diagnostics.Any(d => d.Id == "BF124")).IsTrue();
        await Assert.That(output.Sources).IsEmpty();
    }

    [Test]
    public async Task RepeatedDispatchKeysStayDistinctThroughCanonicalBindingAndSourceMapping()
    {
        const string control = "Controls/Sequential.cs";
        var input = ImperativeCompiler.Input(control, Body);
        var source = CounterProgram("first");
        var compiled = ImperativeCompiler.Replace(input, Body, source);
        var method = ImperativeCompiler.Run(compiled).Activate("SequentialCatalog");
        var baseline = ImperativeCompiler.Run(ImperativeCompiler.Input(control), false).Activate("SequentialCatalog");
        await Assert.That(TraceComparison.Artifacts(method.Service)).IsEqualTo(TraceComparison.Artifacts(baseline.Service));
        var inferred = ImperativeCompiler.Replace(compiled, Body, source.Replace("\"first\", SequentialCatalog", "SequentialCatalog", StringComparison.Ordinal));
        var rejected = ImperativeCompiler.Run(inferred);
        await Assert.That(rejected.Diagnostics.Any(d => d.Id == "BF115")).IsTrue();
        await Assert.That(rejected.Sources).IsEmpty();
        var ambiguous = ImperativeCompiler.Run(ImperativeCompiler.Replace(input, Body, CounterProgram("second")));
        await Assert.That(ambiguous.Diagnostics.Any(d => d.Id == "BF116")).IsTrue();
        await Assert.That(ambiguous.Sources).IsEmpty();
    }

    internal static string CounterProgram(string firstKey)
    {
        static string Dispatch(string key) => $$"""
            await workflow.DispatchAsync("{{key}}", SequentialCatalog.Increment, CounterBindings.Value(state),
                CounterBindings.Deadline(state), success: nameof(CounterBindings.Apply),
                onReviewRequired: nameof(CounterBindings.Review), reducers: typeof(CounterBindings));
            """;
        string Declare(string name, string id, string tail) => $$"""
            internal sealed class {{name}} : IWorkflow<Counter>
            {
                [DurableBody("{{id}}", 1, "counter.v1")]
                private static async WorkflowTask<Counter> ExecuteAsync(WorkflowContext workflow, Counter state)
                {
                    {{Dispatch(firstKey)}}
                    {{Dispatch("second")}}
                    {{tail}}
                    return workflow.Finish("done", state);
                }
            }
            """;
        return $$"""
            using Bifrost.Experimental;
            using Bifrost.Services;
            namespace Bifrost.ImperativeProbe;
            {{Declare("Twice", "twice", "")}}
            {{Declare("Direct", "direct", Dispatch("third"))}}
            """;
    }

    private static string[] Live(CSharpCompilation input)
    {
        var tree = input.SyntaxTrees.Last();
        var syntax = tree.GetRoot().DescendantNodes().OfType<MethodDeclarationSyntax>().Single(m => m.Identifier.ValueText == "ExecuteAsync");
        var graph = ControlFlowGraph.Create(syntax, input.GetSemanticModel(tree))!;
        return Flow.Analyze(graph, CancellationToken.None).OrderBy(p => p.Key.Start)
            .Select(p => string.Join(",", p.Value.Select(v => v.Name))).ToArray();
    }

    private static CSharpCompilation Plan(string statements)
    {
        var source = $$"""
            using System;
            using Bifrost.Experimental;
            using Bifrost.Services;
            using Bifrost.Services.Routes;
            namespace Bifrost.ImperativeProbe;
            internal static class Decisions
            {
                [Binding("owes")]
                public static bool Owes(Invoice state) => state.Balance > 0;
                [Binding("increase")]
                public static Invoice Increase(Invoice state) => state with { Balance = state.Balance + 1 };
                [Binding("decrease")]
                public static Invoice Decrease(Invoice state) => state with { Balance = state.Balance - 1 };
            }
            internal sealed class Reminder : IWorkflow<Invoice>
            {
                [DurableBody("reminder", 1, "invoice.receipt.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext workflow, Invoice state)
                {
                    {{statements}}
                }
            }
            """;
        return ImperativeCompiler.Replace(ImperativeCompiler.Input(Control, Body), Body, source);
    }
}
