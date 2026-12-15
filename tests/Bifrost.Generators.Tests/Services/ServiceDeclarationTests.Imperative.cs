// =============================================================================
// <copyright file="ServiceDeclarationTests.Imperative.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string SharedInvoiceHeader = """
        #nullable enable
        using System;
        using Bifrost.Execution;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace ImperativeFixtures;

        public sealed record Invoice(int Balance, DateTimeOffset Deadline, string Status = "issued", string? ReceiptId = null);
        public sealed record Receipt(string MessageId);

        [Service("billing")]
        [IncludesWorkflow<Reminder>]
        public static partial class Billing
        {
            public static Pool BillingPool { get; } = new("billing");

            public static Job<int, Receipt> Send { get; } = new("send", 1)
            {
                InputSchema = "durable.value",
                ResultSchema = "reminder.receipt.v1",
                Pool = BillingPool,
                HandlerKey = "billing.send",
                Recovery = JobRecovery.Idempotent,
            };

            public static WorkflowSignal<int> Payment { get; } = new("payment", new("durable.value", 1));
        }

        public static class InvoiceBindings
        {
            [Binding("invoice.balance")]
            public static int Balance(Invoice state) => state.Balance;

            [Binding("invoice.deadline")]
            public static DateTimeOffset Deadline(Invoice state) => state.Deadline;

            [Binding("invoice.sent")]
            public static Invoice Sent(Invoice state, Receipt receipt) => state with { ReceiptId = receipt.MessageId, Status = "reminded" };

            [Binding("invoice.failed")]
            public static Invoice Failed(Invoice state, DispatchFailure failure) => state with { Status = "failed" };

            [Binding("invoice.cancelled")]
            public static Invoice Cancelled(Invoice state, DispatchCancellation cancellation) => state with { Status = "cancelled" };

            [Binding("invoice.superseded")]
            public static Invoice Superseded(Invoice state, DispatchSupersession supersession) => state with { Status = "superseded" };

            [Binding("invoice.review")]
            public static Invoice Review(Invoice state, DispatchReviewRequired review) => state with { Status = "review" };

            [Binding("invoice.paid")]
            public static Invoice Paid(Invoice state, int payment) =>
                state with { Balance = state.Balance - payment, Status = "paid", ReceiptId = null };

            [Binding("invoice.overdue")]
            public static Invoice Overdue(Invoice state) =>
                state with { Status = "overdue", ReceiptId = null };
        }
        """;

    private const string DeclarativeInvoice = SharedInvoiceHeader + """
        [Workflow("reminder", 1, "invoice.receipt.v1")]
        public sealed class Reminder : Workflow<Invoice>
        {
            public override WorkflowPlan<Invoice> Flow =>
            [
                Delay("grace", TimeSpan.FromDays(3)),
                Dispatch("send", Billing.Send, InvoiceBindings.Balance, InvoiceBindings.Deadline, InvoiceBindings.Sent,
                    onFailure: InvoiceBindings.Failed, onCancelled: InvoiceBindings.Cancelled,
                    onSuperseded: InvoiceBindings.Superseded, onReviewRequired: InvoiceBindings.Review,
                    policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
                AwaitSignal("payment", Billing.Payment, InvoiceBindings.Paid,
                    timeout: TimeSpan.FromDays(7), onTimedOut: InvoiceBindings.Overdue,
                    ifTimedOut: [Finish("unpaid")]),
                Finish("settled"),
            ];
        }
        """;

    private const string ImperativeInvoice = SharedInvoiceHeader + """
        public sealed class Reminder : IWorkflow<Invoice>
        {
            [DurableBody("reminder", 1, "invoice.receipt.v1")]
            private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
            {
                await workflow.DelayAsync("grace", TimeSpan.FromDays(3));
                await workflow.DispatchAsync("send", Billing.Send,
                    InvoiceBindings.Balance(state), InvoiceBindings.Deadline(state),
                    onSuccess: InvoiceBindings.Sent,
                    onFailure: InvoiceBindings.Failed,
                    onCancelled: InvoiceBindings.Cancelled,
                    onSuperseded: InvoiceBindings.Superseded,
                    onReviewRequired: InvoiceBindings.Review,
                    policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero)));

                var payment = await workflow.WaitForSignalAsync("payment", Billing.Payment, TimeSpan.FromDays(7));
                return payment.Received switch
                {
                    true => workflow.Finish("settled", InvoiceBindings.Paid(state, payment.Value)),
                    false => workflow.Finish("unpaid", InvoiceBindings.Overdue(state)),
                };
            }
        }
        """;

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task ImperativeInvoiceMatchesDeclarativeCompiledRoleOutput(string role)
    {
        var declarative = RunForRole(role, DeclarativeInvoice);
        var imperative = RunForRole(role, ImperativeInvoice);

        await Assert.That(declarative.Diagnostics).IsEmpty();
        await Assert.That(imperative.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imperative)).IsEqualTo(Artifacts(declarative));
    }

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task ImperativeOrderWithRouteAndApprovalMatchesDeclarativeCompiledRoleOutput(string role)
    {
        const string shared = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace OrderFixtures;

            public enum Decision { Accept, Decline, Review }

            public sealed record Order(int Id, DateTimeOffset Deadline, Decision Outcome = Decision.Accept, string Status = "new");

            [Service("orders")]
            [IncludesWorkflow<Pay>]
            public static partial class OrderCatalog
            {
                public static Pool Pool { get; } = new("orders");

                public static Job<int, Decision> Charge { get; } = new("charge", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "order.decision.v1",
                    Pool = Pool,
                    HandlerKey = "orders.charge",
                    Recovery = JobRecovery.Idempotent,
                };
            }

            public static class OrderBindings
            {
                [Binding("order.id")] public static int Id(Order state) => state.Id;
                [Binding("order.deadline")] public static DateTimeOffset Deadline(Order state) => state.Deadline;
                [Binding("order.charged")] public static Order Charged(Order state, Decision decision) => state with { Outcome = decision };
                [Binding("order.approved")] public static Order Approved(Order state) => state with { Status = "approved" };
                [Binding("order.declined")] public static Order Declined(Order state) => state with { Status = "declined" };
                [Binding("order.manual")] public static Order Manual(Order state) => state with { Status = "manual" };
                [Binding("order.rejected")] public static Order Rejected(Order state) => state with { Status = "rejected" };
                [Binding("order.operator-review")] public static Order OperatorReview(Order state, DispatchReviewRequired review) => state with { Status = "operator-review" };
                public static Decision Choose(Order state) => state.Outcome;
            }
            """;

        const string declarative = shared + """
            [Workflow("pay", 1, "order.v1")]
            public sealed class Pay : Workflow<Order>
            {
                public override WorkflowPlan<Order> Flow =>
                [
                    Dispatch("charge", OrderCatalog.Charge, OrderBindings.Id, OrderBindings.Deadline, OrderBindings.Charged,
                        onReviewRequired: OrderBindings.OperatorReview,
                        policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
                    Branch("decision", OrderBindings.Choose,
                    [
                        When(Decision.Accept, "authorized", [Step("approve", OrderBindings.Approved), Finish("paid")]),
                        When(Decision.Decline, "declined", [Step("refuse", OrderBindings.Declined), Finish("refused")]),
                        When(Decision.Review, "requires-review",
                        [
                            Step("refer", OrderBindings.Manual),
                            Approve("review", "billing.review", timeout: TimeSpan.FromDays(1),
                                onRejectedOrTimedOut: [Step("reject", OrderBindings.Rejected), Finish("no")]),
                            Step("accept", OrderBindings.Approved),
                            Finish("yes"),
                        ]),
                    ]),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class Pay : IWorkflow<Order>
            {
                [DurableBody("pay", 1, "order.v1")]
                private static async WorkflowTask<Order> ExecuteAsync(WorkflowContext<Order> workflow, Order state)
                {
                    await workflow.DispatchAsync("charge", OrderCatalog.Charge,
                        OrderBindings.Id(state), OrderBindings.Deadline(state),
                        onSuccess: OrderBindings.Charged,
                        onReviewRequired: OrderBindings.OperatorReview,
                        policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero)));

                    switch (workflow.Route("decision", OrderBindings.Choose(state)))
                    {
                        case Decision.Accept:
                            workflow.Label("authorized");
                            state = workflow.Step("approve", OrderBindings.Approved(state));
                            return workflow.Finish("paid", state);
                        case Decision.Decline:
                            workflow.Label("declined");
                            state = workflow.Step("refuse", OrderBindings.Declined(state));
                            return workflow.Finish("refused", state);
                        case Decision.Review:
                            workflow.Label("requires-review");
                            state = workflow.Step("refer", OrderBindings.Manual(state));
                            if (await workflow.ApproveAsync("review", "billing.review", TimeSpan.FromDays(1)))
                            {
                                state = workflow.Step("accept", OrderBindings.Approved(state));
                                return workflow.Finish("yes", state);
                            }
                            else
                            {
                                state = workflow.Step("reject", OrderBindings.Rejected(state));
                                return workflow.Finish("no", state);
                            }
                        default:
                            return workflow.Unreachable();
                    }
                }
            }
            """;

        var decResult = RunForRole(role, declarative);
        var impResult = RunForRole(role, imperative);

        await Assert.That(decResult.Diagnostics).IsEmpty();
        await Assert.That(impResult.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(impResult)).IsEqualTo(Artifacts(decResult));
        if (role == "Coordinator")
        {
            await Assert.That(string.Join("\n", impResult.GeneratedTrees)).Contains("Enum.IsDefined(selected)");
        }
    }

    [Test]
    public async Task ImperativeInlineExpressionsAndOutcomeHandlersCompileWithoutBindingClass()
    {
        const string source = """
            #nullable enable
            using System;
            using Bifrost.Execution;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace InlineImperative;

            public sealed record Invoice(int Balance, DateTimeOffset Deadline, string Status = "issued", string? ReceiptId = null);
            public sealed record Receipt(string MessageId);

            [Service("billing")]
            [IncludesWorkflow<Reminder>]
            public static partial class Billing
            {
                public static Pool BillingPool { get; } = new("billing");

                public static Job<int, Receipt> Send { get; } = new("send", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "reminder.receipt.v1",
                    Pool = BillingPool,
                    HandlerKey = "billing.send",
                    Recovery = JobRecovery.Idempotent,
                };

                public static WorkflowSignal<int> Payment { get; } = new("payment", new("durable.value", 1));
            }

            public sealed class Reminder : IWorkflow<Invoice>
            {
                private static DispatchOutcomeHandlers<Invoice> DefaultOutcomes { get; } = new(
                    OnFailure: static (s, _) => s with { Status = "failed" },
                    OnCancelled: static (s, _) => s with { Status = "cancelled" },
                    OnReviewRequired: static (s, _) => s with { Status = "review" });

                [DurableBody("reminder", 1, "invoice.receipt.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
                {
                    await workflow.DelayAsync("grace", TimeSpan.FromDays(3));
                    await workflow.DispatchAsync(Billing.Send,
                        state.Balance, state.Deadline,
                        onSuccess: static (s, r) => s with { ReceiptId = r.MessageId, Status = "reminded" },
                        outcomes: DefaultOutcomes,
                        policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero)));

                    var payment = await workflow.WaitForSignalAsync("payment", Billing.Payment, TimeSpan.FromDays(7));
                    return payment.Received switch
                    {
                        true => workflow.Finish("settled", state with { Balance = state.Balance - payment.Value, Status = "paid", ReceiptId = null }),
                        false => workflow.Finish("unpaid", state with { Status = "overdue", ReceiptId = null }),
                    };
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics).IsEmpty();
        var allGenerated = string.Join("\n", result.GeneratedTrees.Select(t => t.ToString()));
        await Assert.That(allGenerated).Contains("Inline0");
    }

    [Test]
    public async Task ImperativeChainedSecondSignalWaitCompilesCleanly()
    {
        const string source = """
            #nullable enable
            using System;
            using Bifrost.Execution;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace SecondReminder;

            public sealed record Invoice(int Balance, DateTimeOffset Deadline, string Status = "issued", string? ReceiptId = null);
            public sealed record Receipt(string MessageId);

            [Service("billing")]
            [IncludesWorkflow<TwoReminders>]
            public static partial class Billing
            {
                public static Pool BillingPool { get; } = new("billing");

                public static Job<int, Receipt> Send { get; } = new("send", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "reminder.receipt.v1",
                    Pool = BillingPool,
                    HandlerKey = "billing.send",
                    Recovery = JobRecovery.Idempotent,
                };

                public static WorkflowSignal<int> Payment { get; } = new("payment", new("durable.value", 1));
            }

            public sealed class TwoReminders : IWorkflow<Invoice>
            {
                private static DispatchOutcomeHandlers<Invoice> DefaultOutcomes { get; } = new(
                    OnReviewRequired: static (s, _) => s with { Status = "review" });

                [DurableBody("two-reminders", 1, "invoice.receipt.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
                {
                    await workflow.DelayAsync("grace1", TimeSpan.FromDays(3));
                    await workflow.DispatchAsync("send1", Billing.Send,
                        state.Balance, state.Deadline,
                        onSuccess: static (s, r) => s with { ReceiptId = r.MessageId, Status = "reminded-1" },
                        outcomes: DefaultOutcomes);

                    var first = await workflow.WaitForSignalAsync("payment1", Billing.Payment, TimeSpan.FromDays(7));
                    if (first.Received)
                    {
                        return workflow.Finish("settled1", state with { Balance = state.Balance - first.Value, Status = "paid", ReceiptId = null });
                    }
                    else
                    {
                        await workflow.DelayAsync("grace2", TimeSpan.FromDays(2));
                        await workflow.DispatchAsync("send2", Billing.Send,
                            state.Balance, state.Deadline,
                            onSuccess: static (s, r) => s with { ReceiptId = r.MessageId, Status = "reminded-2" },
                            outcomes: DefaultOutcomes);

                        var second = await workflow.WaitForSignalAsync("payment2", Billing.Payment, TimeSpan.FromDays(7));
                        return second.Received switch
                        {
                            true => workflow.Finish("settled2", state with { Balance = state.Balance - second.Value, Status = "paid", ReceiptId = null }),
                            false => workflow.Finish("unpaid", state with { Status = "overdue", ReceiptId = null }),
                        };
                    }
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics).IsEmpty();
        var generated = Artifacts(result);
        await Assert.That(generated).Contains("payment1");
        await Assert.That(generated).Contains("payment2");
    }

    [Test]
    public async Task ImperativeAmbientClockReportsBf125()
    {
        const string source = SharedInvoiceHeader + """
            public sealed class Reminder : IWorkflow<Invoice>
            {
                [DurableBody("reminder", 1, "invoice.receipt.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
                {
                    await workflow.DispatchAsync("send", Billing.Send,
                        state.Balance, DateTimeOffset.UtcNow,
                        onSuccess: InvoiceBindings.Sent);
                    return workflow.Finish("done", state);
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF125")).IsTrue();
    }

    [Test]
    public async Task ImperativeTryCatchReportsBf126()
    {
        const string source = SharedInvoiceHeader + """
            public sealed class Reminder : IWorkflow<Invoice>
            {
                [DurableBody("reminder", 1, "invoice.receipt.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
                {
                    try
                    {
                        await workflow.DelayAsync("grace", TimeSpan.FromDays(1));
                    }
                    catch (Exception)
                    {
                    }
                    return workflow.Finish("done", state);
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF126")).IsTrue();
    }

    [Test]
    public async Task ImperativeRepeatedInferredDispatchKeyReportsBf115()
    {
        const string source = SharedInvoiceHeader + """
            public sealed class Reminder : IWorkflow<Invoice>
            {
                [DurableBody("reminder", 1, "invoice.receipt.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
                {
                    await workflow.DispatchAsync(Billing.Send, state.Balance, state.Deadline, onSuccess: InvoiceBindings.Sent);
                    await workflow.DispatchAsync(Billing.Send, state.Balance, state.Deadline, onSuccess: InvoiceBindings.Sent);
                    return workflow.Finish("done", state);
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF115")).IsTrue();
    }

    [Test]
    public async Task ImperativeBoundedLoopMatchesDeclarativeRepeatWhile()
    {
        const string shared = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace LoopFixtures;

            public sealed record PollState(int Attempts, DateTimeOffset Deadline);

            [Service("poller")]
            [IncludesWorkflow<Poller>]
            public static partial class PollerCatalog
            {
                public static Pool Pool { get; } = new("poller");
                public static Job<int, int> Check { get; } = new("check", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "durable.value",
                    Pool = Pool,
                    HandlerKey = "poller.check",
                    Recovery = JobRecovery.Idempotent,
                };
            }

            public static class PollBindings
            {
                [Binding("poll.more")] public static bool More(PollState s) => s.Attempts < 3;
                [Binding("poll.input")] public static int Input(PollState s) => s.Attempts;
                [Binding("poll.deadline")] public static DateTimeOffset Deadline(PollState s) => s.Deadline;
                [Binding("poll.apply")] public static PollState Apply(PollState s, int next) => s with { Attempts = next };
                [Binding("poll.review")] public static PollState Review(PollState s, DispatchReviewRequired r) => s;
            }
            """;

        const string declarative = shared + """
            [Workflow("poll", 1, "poll.v1")]
            public sealed class Poller : Workflow<PollState>
            {
                public override WorkflowPlan<PollState> Flow =>
                [
                    RepeatWhile("loop", 3, PollBindings.More,
                    [
                        Delay("backoff", TimeSpan.FromSeconds(5)),
                        Dispatch("check", PollerCatalog.Check, PollBindings.Input, PollBindings.Deadline, PollBindings.Apply,
                            onReviewRequired: PollBindings.Review),
                    ]),
                    Finish("done"),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class Poller : IWorkflow<PollState>
            {
                [DurableBody("poll", 1, "poll.v1")]
                private static async WorkflowTask<PollState> ExecuteAsync(WorkflowContext<PollState> workflow, PollState state)
                {
                    while (workflow.ContinueLoop("loop", 3, PollBindings.More(state)))
                    {
                        await workflow.DelayAsync("backoff", TimeSpan.FromSeconds(5));
                        await workflow.DispatchAsync("check", PollerCatalog.Check,
                            PollBindings.Input(state), PollBindings.Deadline(state),
                            onSuccess: PollBindings.Apply,
                            onReviewRequired: PollBindings.Review);
                    }

                    return workflow.Finish("done", state);
                }
            }
            """;

        var dec = RunForRole("Coordinator", declarative);
        var imp = RunForRole("Coordinator", imperative);
        await Assert.That(dec.Diagnostics).IsEmpty();
        await Assert.That(imp.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imp)).IsEqualTo(Artifacts(dec));
    }

    [Test]
    public async Task ImperativeCallAsyncAndParallelAsyncCompileCleanly()
    {
        const string source = """
            #nullable enable
            using System;
            using System.Collections.Immutable;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace StructuredFixtures;

            public sealed record ParentState(int Id, int Sum, DateTimeOffset Deadline);
            public sealed record ChildState(int Value);

            [Service("structured")]
            [IncludesWorkflow<ChildFlow>]
            [IncludesWorkflow<ParentFlow>]
            public static partial class StructuredCatalog
            {
                public static Pool Pool { get; } = new("structured");
                public static Job<int, int> Work { get; } = new("work", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "durable.value",
                    Pool = Pool,
                    HandlerKey = "structured.work",
                    Recovery = JobRecovery.Idempotent,
                };
            }

            public sealed class ChildFlow : IWorkflow<ChildState>
            {
                [DurableBody("child", 1, "child.v1")]
                private static async WorkflowTask<ChildState> ExecuteAsync(WorkflowContext<ChildState> workflow, ChildState state)
                {
                    await workflow.DelayAsync("pause", TimeSpan.FromSeconds(1));
                    return workflow.Finish("child-done", state);
                }
            }

            public sealed class ParentFlow : IWorkflow<ParentState>
            {
                [Binding("parent.merge")]
                public static ParentState Merge(ParentState state, ImmutableArray<JoinedWorkflowArm<ParentState>> arms) =>
                    state with { Sum = arms.Length };

                [Binding("parent.review")]
                public static ParentState Review(ParentState state, DispatchReviewRequired review) => state;

                [DurableBody("parent", 1, "parent.v1")]
                private static async WorkflowTask<ParentState> ExecuteAsync(WorkflowContext<ParentState> workflow, ParentState state)
                {
                    await workflow.CallAsync<ChildState, ChildFlow>(
                        "run-child",
                        new ChildState(state.Id),
                        onCompleted: static (s, c) => s with { Sum = c.Value });

                    await workflow.ParallelAsync(
                        "fanout",
                        "fanin",
                        Merge,
                        async (w, s) =>
                        {
                            var amount = await w.DispatchAsync("left", StructuredCatalog.Work, s.Id, s.Deadline,
                                onSuccess: static (st, r) => st with { Sum = r },
                                onReviewRequired: Review);
                            await w.DispatchAsync("second-left", StructuredCatalog.Work, s.Id, s.Deadline,
                                onReviewRequired: Review);
                            s = w.Step("record", s with { Sum = amount + 1 });
                            return s;
                        },
                        async (w, s) =>
                        {
                            await w.DispatchAsync("right", StructuredCatalog.Work, s.Id, s.Deadline,
                                onSuccess: static (st, r) => st with { Sum = r },
                                onReviewRequired: Review);
                            return s;
                        });

                    return workflow.Finish("done", state);
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics).IsEmpty();
        var artifacts = Artifacts(result);
        await Assert.That(artifacts).Contains("Subworkflow");
        await Assert.That(artifacts).Contains("Fork");
        await Assert.That(artifacts).Contains("Join");
        await Assert.That(artifacts).Contains("record");
        var assigned = RunForRole("Coordinator", source
            .Replace("Job<int, int>", "Job<int, ParentState>", StringComparison.Ordinal)
            .Replace("var amount = await", "s = await", StringComparison.Ordinal)
            .Replace("Sum = r", "Sum = r.Sum", StringComparison.Ordinal)
            .Replace("amount + 1", "s.Sum + 1", StringComparison.Ordinal));
        await Assert.That(assigned.Diagnostics.Any(d => d.Id == "BF124")).IsTrue();
        var captured = RunForRole("Coordinator", source.Replace("s = w.Step", "state = w.Step", StringComparison.Ordinal));
        await Assert.That(captured.Diagnostics.Any(d => d.Id == "BF125")).IsTrue();
    }

    [Test]
    public async Task ImperativeDispatchOutcomeAsyncRedirectsReviewRequiredAndSupportsOperationKey()
    {
        const string source = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace RedirectFixtures;

            public sealed record Order(string Id, DateTimeOffset Deadline, string Status = "new");

            [Service("orders")]
            [IncludesWorkflow<PayFlow>]
            public static partial class OrderCatalog
            {
                public static Pool Pool { get; } = new("orders");
                public static Job<string, string> Charge { get; } = new("charge", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "durable.value",
                    Pool = Pool,
                    HandlerKey = "orders.charge",
                    Recovery = JobRecovery.Idempotent,
                };
            }

            public sealed class PayFlow : IWorkflow<Order>
            {
                [DurableBody("pay", 1, "order.v1")]
                private static async WorkflowTask<Order> ExecuteAsync(WorkflowContext<Order> workflow, Order state)
                {
                    var outcome = await workflow.DispatchOutcomeAsync(
                        "charge",
                        OrderCatalog.Charge,
                        state.Id,
                        state.Deadline,
                        operationKey: new OperationKey(state.Id));

                    switch (outcome)
                    {
                        case DispatchOutcome<string>.Succeeded ok:
                            state = state with { Status = ok.Result };
                            break;
                        case DispatchOutcome<string>.ReviewRequired:
                            if (await workflow.ApproveAsync("manual-review", "billing.review", TimeSpan.FromDays(1)))
                            {
                                return workflow.Finish("approved-after-review", state with { Status = "approved" });
                            }
                            else
                            {
                                return workflow.Finish("rejected-after-review", state with { Status = "rejected" });
                            }
                        case DispatchOutcome<string>.Failed:
                            return workflow.Finish("failed", state with { Status = "failed" });
                    }

                    return workflow.Finish("paid", state);
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics).IsEmpty();
        var artifacts = Artifacts(result);
        await Assert.That(artifacts).Contains("operationKey");
        await Assert.That(artifacts).Contains("manual-review");
        await Assert.That(artifacts).Contains("approved-after-review:state");
        var unsupported = RunForRole("Coordinator", source.Replace("case DispatchOutcome<string>.Failed:", "default:", StringComparison.Ordinal));
        await Assert.That(unsupported.Diagnostics.Any(d => d.Id == "BF124")).IsTrue();
        await Assert.That(artifacts).Contains("ReviewRequired");
    }

    [Test]
    public async Task ImperativeCrossWaitLiveLocalRewritesToPersistedStateSlot()
    {
        const string source = """
            #nullable enable
            using System;
            using Bifrost.Execution;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace CrossWaitFixtures;

            public sealed record Receipt(string MessageId);
            public sealed record Invoice(int Balance, DateTimeOffset Deadline, Receipt? Receipt = null, string? CollectionId = null, string Status = "issued");

            [Service("billing")]
            [IncludesWorkflow<Reminder>]
            public static partial class Billing
            {
                public static Pool Pool { get; } = new("billing");
                public static Job<int, Receipt> Send { get; } = new("send", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "reminder.receipt.v1",
                    Pool = Pool,
                    HandlerKey = "billing.send",
                    Recovery = JobRecovery.Idempotent,
                };
                public static WorkflowSignal<int> Payment { get; } = new("payment", new("durable.value", 1));
            }

            public sealed class Reminder : IWorkflow<Invoice>
            {
                [DurableBody("reminder", 1, "invoice.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
                {
                    var receipt = await workflow.DispatchAsync(
                        "send",
                        Billing.Send,
                        state.Balance,
                        state.Deadline,
                        onSuccess: static (s, r) => s with { Receipt = r, Status = "reminded" },
                        onReviewRequired: static (s, _) => s with { Status = "review" });

                    var payment = await workflow.WaitForSignalAsync("payment", Billing.Payment, TimeSpan.FromDays(7));
                    return payment.Received switch
                    {
                        true => workflow.Finish("settled", state with { Balance = state.Balance - payment.Value, Receipt = null, Status = "paid" }),
                        false => workflow.Finish("unpaid", state with { CollectionId = receipt.MessageId, Receipt = null, Status = "overdue" }),
                    };
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics).IsEmpty();
        var allGenerated = string.Join("\n", result.GeneratedTrees.Select(t => t.ToString()));
        await Assert.That(allGenerated).Contains("@Receipt)!");
        var overwritten = RunForRole("Coordinator", source.Replace(
            "var payment =", "state = workflow.Step(\"overwrite\", state with { Receipt = null }); var payment =", StringComparison.Ordinal));
        await Assert.That(overwritten.Diagnostics.Any(d => d.Id == "BF123")).IsTrue();
        var unwritten = RunForRole("Coordinator", source.Replace("Receipt = r, ", "", StringComparison.Ordinal));
        await Assert.That(unwritten.Diagnostics.Any(d => d.Id == "BF123")).IsTrue();
    }

    [Test]
    public async Task ImperativeCrossWaitLiveLocalWithoutStateSlotReportsBf123()
    {
        const string source = """
            #nullable enable
            using System;
            using Bifrost.Execution;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace UnmappedCrossWaitFixtures;

            public sealed record Receipt(string MessageId);
            public sealed record Invoice(int Balance, DateTimeOffset Deadline, string? CollectionId = null);

            [Service("billing")]
            [IncludesWorkflow<Reminder>]
            public static partial class Billing
            {
                public static Pool Pool { get; } = new("billing");
                public static Job<int, Receipt> Send { get; } = new("send", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "reminder.receipt.v1",
                    Pool = Pool,
                    HandlerKey = "billing.send",
                    Recovery = JobRecovery.Idempotent,
                };
                public static WorkflowSignal<int> Payment { get; } = new("payment", new("durable.value", 1));
            }

            public sealed class Reminder : IWorkflow<Invoice>
            {
                [DurableBody("reminder", 1, "invoice.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice state)
                {
                    var receipt = await workflow.DispatchAsync("send", Billing.Send, state.Balance, state.Deadline);
                    var payment = await workflow.WaitForSignalAsync("payment", Billing.Payment, TimeSpan.FromDays(7));
                    return payment.Received switch
                    {
                        true => workflow.Finish("settled", state),
                        false => workflow.Finish("unpaid", state with { CollectionId = receipt.MessageId }),
                    };
                }
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF123")).IsTrue();
    }

    [Test]
    public async Task ImperativeDynamicDelayMatchesDeclarativeDynamicDelay()
    {
        const string shared = """
            #nullable enable
            using System;
            using Bifrost.Services;

            namespace DynamicDelayFixtures;

            public sealed record WaitState(int Seconds);

            [Service("waiter")]
            [IncludesWorkflow<WaitFlow>]
            public static partial class WaitCatalog;
            """;

        const string declarative = shared + """
            [Workflow("wait", 1, "wait.v1")]
            public sealed class WaitFlow : Workflow<WaitState>
            {
                public override WorkflowPlan<WaitState> Flow =>
                [
                    Delay("backoff", static s => TimeSpan.FromSeconds(s.Seconds)),
                    Finish("done"),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class WaitFlow : IWorkflow<WaitState>
            {
                [DurableBody("wait", 1, "wait.v1")]
                private static async WorkflowTask<WaitState> ExecuteAsync(WorkflowContext<WaitState> workflow, WaitState state)
                {
                    await workflow.DelayAsync("backoff", TimeSpan.FromSeconds(state.Seconds));
                    return workflow.Finish("done", state);
                }
            }
            """;

        var dec = RunForRole("Coordinator", declarative);
        var imp = RunForRole("Coordinator", imperative);
        await Assert.That(dec.Diagnostics).IsEmpty();
        await Assert.That(imp.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imp)).IsEqualTo(Artifacts(dec));
    }

    [Test]
    public async Task ImperativeEmitWithMessageContractAndReceiptMatchesDeclarativeEmit()
    {
        const string shared = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace EmitFixtures;

            public sealed record OrderState(string Id);
            public sealed record OrderDone(string Id, string Workflow);

            [Service("orders")]
            [IncludesWorkflow<EmitFlow>]
            public static partial class OrderCatalog
            {
                public static MessageContract<OrderDone> Completed { get; } = new("order.completed", 1);
            }
            """;

        const string declarative = shared + """
            [Workflow("emit-flow", 1, "order.v1")]
            public sealed class EmitFlow : Workflow<OrderState>
            {
                public override WorkflowPlan<OrderState> Flow =>
                [
                    Emit("done", OrderCatalog.Completed, static (s, receipt) => new OrderDone(s.Id, receipt.Workflow.Name)),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class EmitFlow : IWorkflow<OrderState>
            {
                [DurableBody("emit-flow", 1, "order.v1")]
                private static async WorkflowTask<OrderState> ExecuteAsync(WorkflowContext<OrderState> workflow, OrderState state)
                {
                    return workflow.Emit("done", OrderCatalog.Completed, static (s, receipt) => new OrderDone(s.Id, receipt.Workflow.Name), state);
                }
            }
            """;

        var dec = RunForRole("Coordinator", declarative);
        var imp = RunForRole("Coordinator", imperative);
        await Assert.That(dec.Diagnostics).IsEmpty();
        await Assert.That(imp.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imp)).IsEqualTo(Artifacts(dec));
    }

    [Test]
    public async Task ImperativeParallelAsyncWithLabeledArmsAndJoinPolicyMatchesDeclarativeParallel()
    {
        const string shared = """
            #nullable enable
            using System;
            using System.Collections.Immutable;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace ParallelParityFixtures;

            public sealed record WorkState(int Id, int Total, DateTimeOffset Deadline);

            [Service("par")]
            [IncludesWorkflow<ParFlow>]
            public static partial class ParCatalog
            {
                public static Pool Pool { get; } = new("par");
                public static Job<int, int> Work { get; } = new("work", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "durable.value",
                    Pool = Pool,
                    HandlerKey = "par.work",
                    Recovery = JobRecovery.Idempotent,
                };
            }

            public static class ParBindings
            {
                [Binding("par.in")] public static int In(WorkState s) => s.Id;
                [Binding("par.dl")] public static DateTimeOffset Dl(WorkState s) => s.Deadline;
                [Binding("par.ok")] public static WorkState Ok(WorkState s, int r) => s with { Total = r };
                [Binding("par.rev")] public static WorkState Rev(WorkState s, DispatchReviewRequired r) => s;
                [Binding("par.merge")] public static WorkState Merge(WorkState s, ImmutableArray<JoinedWorkflowArm<WorkState>> arms) => s with { Total = arms.Length };
            }
            """;

        const string declarative = shared + """
            [Workflow("par-flow", 1, "work.v1")]
            public sealed class ParFlow : Workflow<WorkState>
            {
                public override WorkflowPlan<WorkState> Flow =>
                [
                    Parallel(
                        "fanout",
                        "fanin",
                        [
                            Arm("arm-a", [Dispatch("left", ParCatalog.Work, ParBindings.In, ParBindings.Dl, ParBindings.Ok, onReviewRequired: ParBindings.Rev)]),
                            Arm("arm-b", [Dispatch("right", ParCatalog.Work, ParBindings.In, ParBindings.Dl, ParBindings.Ok, onReviewRequired: ParBindings.Rev)]),
                        ],
                        ParBindings.Merge,
                        joinPolicy: new(Diagnostic: "join.diag")),
                    Finish("done"),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class ParFlow : IWorkflow<WorkState>
            {
                [DurableBody("par-flow", 1, "work.v1")]
                private static async WorkflowTask<WorkState> ExecuteAsync(WorkflowContext<WorkState> workflow, WorkState state)
                {
                    await workflow.ParallelAsync(
                        "fanout",
                        "fanin",
                        ParBindings.Merge,
                        joinPolicy: new(Diagnostic: "join.diag"),
                        arms:
                        [
                            workflow.Arm("arm-a", async (w, s) =>
                            {
                                await w.DispatchAsync("left", ParCatalog.Work, ParBindings.In(s), ParBindings.Dl(s), onSuccess: ParBindings.Ok, onReviewRequired: ParBindings.Rev);
                                return s;
                            }),
                            workflow.Arm("arm-b", async (w, s) =>
                            {
                                await w.DispatchAsync("right", ParCatalog.Work, ParBindings.In(s), ParBindings.Dl(s), onSuccess: ParBindings.Ok, onReviewRequired: ParBindings.Rev);
                                return s;
                            }),
                        ]);
                    return workflow.Finish("done", state);
                }
            }
            """;

        var dec = RunForRole("Coordinator", declarative);
        var imp = RunForRole("Coordinator", imperative);
        await Assert.That(dec.Diagnostics).IsEmpty();
        await Assert.That(imp.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imp)).IsEqualTo(Artifacts(dec));
    }

    [Test]
    public async Task ImperativeScopeAsyncMatchesDeclarativeScope()
    {
        const string shared = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace ScopeParityFixtures;

            public sealed record JobState(int Count, DateTimeOffset Deadline);

            [Service("scoped")]
            [IncludesWorkflow<ScopedFlow>]
            public static partial class ScopedCatalog
            {
                public static Pool Pool { get; } = new("scoped");
                public static Job<int, int> Work { get; } = new("work", 1)
                {
                    InputSchema = "durable.value",
                    ResultSchema = "durable.value",
                    Pool = Pool,
                    HandlerKey = "scoped.work",
                    Recovery = JobRecovery.Idempotent,
                };
            }

            public static class ScopedBindings
            {
                [Binding("scoped.in")] public static int In(JobState s) => s.Count;
                [Binding("scoped.dl")] public static DateTimeOffset Dl(JobState s) => s.Deadline;
                [Binding("scoped.ok")] public static JobState Ok(JobState s, int r) => s with { Count = r };
                [Binding("scoped.rev")] public static JobState Rev(JobState s, DispatchReviewRequired r) => s;
            }
            """;

        const string declarative = shared + """
            [Workflow("scoped-flow", 1, "job.v1")]
            public sealed class ScopedFlow : Workflow<JobState>
            {
                private WorkflowPlan<JobState> Phase =>
                [
                    Delay("pause", TimeSpan.FromSeconds(5)),
                    Dispatch("run", ScopedCatalog.Work, ScopedBindings.In, ScopedBindings.Dl, ScopedBindings.Ok, onReviewRequired: ScopedBindings.Rev),
                ];

                public override WorkflowPlan<JobState> Flow =>
                [
                    .. Scope("first", Phase),
                    .. Scope("second", Phase),
                    Finish("done"),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class ScopedFlow : IWorkflow<JobState>
            {
                private static async WorkflowTask<JobState> PhaseAsync(WorkflowContext<JobState> workflow, JobState state)
                {
                    await workflow.DelayAsync("pause", TimeSpan.FromSeconds(5));
                    await workflow.DispatchAsync("run", ScopedCatalog.Work,
                        ScopedBindings.In(state), ScopedBindings.Dl(state),
                        onSuccess: ScopedBindings.Ok, onReviewRequired: ScopedBindings.Rev);
                    return state;
                }

                [DurableBody("scoped-flow", 1, "job.v1")]
                private static async WorkflowTask<JobState> ExecuteAsync(WorkflowContext<JobState> workflow, JobState state)
                {
                    state = await workflow.ScopeAsync("first", PhaseAsync);
                    state = await workflow.ScopeAsync("second", PhaseAsync);
                    return workflow.Finish("done", state);
                }
            }
            """;

        var dec = RunForRole("Coordinator", declarative);
        var imp = RunForRole("Coordinator", imperative);
        await Assert.That(dec.Diagnostics).IsEmpty();
        await Assert.That(imp.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imp)).IsEqualTo(Artifacts(dec));
    }

    [Test]
    public async Task ImperativeDecideWhenChainMatchesDeclarativeSwitch()
    {
        const string shared = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace SwitchParityFixtures;

            public sealed record ScoreState(int Score, string Grade = "");

            [Service("grading")]
            [IncludesWorkflow<GradeFlow>]
            public static partial class GradeCatalog;

            public static class GradeBindings
            {
                [Binding("grade.high")] public static bool IsHigh(ScoreState s) => s.Score >= 90;
                [Binding("grade.mid")] public static bool IsMid(ScoreState s) => s.Score >= 70;
                [Binding("grade.a")] public static ScoreState MarkA(ScoreState s) => s with { Grade = "A" };
                [Binding("grade.b")] public static ScoreState MarkB(ScoreState s) => s with { Grade = "B" };
                [Binding("grade.c")] public static ScoreState MarkC(ScoreState s) => s with { Grade = "C" };
            }
            """;

        const string declarative = shared + """
            [Workflow("grade", 1, "score.v1")]
            public sealed class GradeFlow : Workflow<ScoreState>
            {
                public override WorkflowPlan<ScoreState> Flow =>
                [
                    Switch("tier",
                        [
                            When("high", GradeBindings.IsHigh, [Step("a", GradeBindings.MarkA), Finish("done-a")]),
                            When("mid", GradeBindings.IsMid, [Step("b", GradeBindings.MarkB), Finish("done-b")]),
                        ],
                        otherwise: [Step("c", GradeBindings.MarkC), Finish("done-c")],
                        otherwiseLabel: "low"),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class GradeFlow : IWorkflow<ScoreState>
            {
                [DurableBody("grade", 1, "score.v1")]
                private static async WorkflowTask<ScoreState> ExecuteAsync(WorkflowContext<ScoreState> workflow, ScoreState state)
                {
                    if (workflow.Decide("tier", GradeBindings.IsHigh(state), label: "high", otherwiseLabel: "low"))
                    {
                        state = workflow.Step("a", GradeBindings.MarkA(state));
                        return workflow.Finish("done-a", state);
                    }
                    else if (workflow.When(GradeBindings.IsMid(state), label: "mid"))
                    {
                        state = workflow.Step("b", GradeBindings.MarkB(state));
                        return workflow.Finish("done-b", state);
                    }
                    else
                    {
                        state = workflow.Step("c", GradeBindings.MarkC(state));
                        return workflow.Finish("done-c", state);
                    }
                }
            }
            """;

        var dec = RunForRole("Coordinator", declarative);
        var imp = RunForRole("Coordinator", imperative);
        await Assert.That(dec.Diagnostics).IsEmpty();
        await Assert.That(imp.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imp)).IsEqualTo(Artifacts(dec));
    }

    [Test]
    public async Task ImperativeCustomEdgeLabelsMatchDeclarativeLabels()
    {
        const string shared = """
            #nullable enable
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace LabelParityFixtures;

            public sealed record ReviewState(string Status);

            [Service("reviews")]
            [IncludesWorkflow<LabelFlow>]
            public static partial class ReviewCatalog;

            public static class ReviewBindings
            {
                [Binding("rev.prep")] public static ReviewState Prep(ReviewState s) => s with { Status = "ready" };
                [Binding("rev.ok")] public static ReviewState Ok(ReviewState s) => s with { Status = "ok" };
                [Binding("rev.no")] public static ReviewState No(ReviewState s) => s with { Status = "no" };
            }
            """;

        const string declarative = shared + """
            [Workflow("labeled", 1, "review.v1")]
            public sealed class LabelFlow : Workflow<ReviewState>
            {
                public override WorkflowPlan<ReviewState> Flow =>
                [
                    Delay("cooldown", TimeSpan.FromMinutes(5), nextLabel: "elapsed"),
                    Step("prep", ReviewBindings.Prep, nextLabel: "prepared"),
                    Approve("gate", "reviews.approve", timeout: TimeSpan.FromHours(1),
                        approvedLabel: "granted", rejectedLabel: "denied",
                        onRejectedOrTimedOut: [Step("reject", ReviewBindings.No), Finish("end-no")]),
                    Step("accept", ReviewBindings.Ok),
                    Finish("end-ok"),
                ];
            }
            """;

        const string imperative = shared + """
            public sealed class LabelFlow : IWorkflow<ReviewState>
            {
                [DurableBody("labeled", 1, "review.v1")]
                private static async WorkflowTask<ReviewState> ExecuteAsync(WorkflowContext<ReviewState> workflow, ReviewState state)
                {
                    await workflow.DelayAsync("cooldown", TimeSpan.FromMinutes(5), nextLabel: "elapsed");
                    state = workflow.Step("prep", ReviewBindings.Prep(state), nextLabel: "prepared");
                    if (await workflow.ApproveAsync("gate", "reviews.approve", TimeSpan.FromHours(1),
                        approvedLabel: "granted", rejectedLabel: "denied"))
                    {
                        state = workflow.Step("accept", ReviewBindings.Ok(state));
                        return workflow.Finish("end-ok", state);
                    }
                    else
                    {
                        state = workflow.Step("reject", ReviewBindings.No(state));
                        return workflow.Finish("end-no", state);
                    }
                }
            }
            """;

        var dec = RunForRole("Coordinator", declarative);
        var imp = RunForRole("Coordinator", imperative);
        await Assert.That(dec.Diagnostics).IsEmpty();
        await Assert.That(imp.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(imp)).IsEqualTo(Artifacts(dec));
    }

    [Test]
    [Arguments("payload")]
    [Arguments("_ignored")]
    public async Task ImperativeSignalPreservesStepAndDisambiguatesReducerNames(string parameter)
    {
        var source = SharedInvoiceHeader + """
            public sealed class Reminder : IWorkflow<Invoice>
            {
                [DurableBody("reminder", 1, "invoice.receipt.v1")]
                private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext<Invoice> workflow, Invoice current)
                {
                    var payment = await workflow.WaitForSignalAsync("payment", Billing.Payment, TimeSpan.FromDays(7));
                    if (payment.Received)
                    {
                        current = workflow.Step("mark", current with { Status = "received" });
                        return workflow.Finish("settled", current);
                    }
                    else
                    {
                        return workflow.Finish("unpaid", current);
                    }
                }
            }
            """.Replace("current", parameter, StringComparison.Ordinal);
        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(result)).Contains("mark");
        var inline = RunForRole("Coordinator", source.Replace(
            "workflow.Step(\"mark\", " + parameter + " with { Status = \"received\" })",
            parameter + " with { Balance = payment.Value }", StringComparison.Ordinal));
        await Assert.That(inline.Diagnostics).IsEmpty();
        await Assert.That(string.Join("\n", inline.GeneratedTrees)).DoesNotContain("@payload, int @payload");
    }

    [Test]
    public async Task ImperativeExplicitNullClearsGroupedOutcome()
    {
        var baseline = ImperativeInvoice.Replace("onFailure: InvoiceBindings.Failed, ", "", StringComparison.Ordinal);
        var overridden = baseline.Replace("onCancelled: InvoiceBindings.Cancelled,",
            "outcomes: new DispatchOutcomeHandlers<Invoice>(OnFailure: InvoiceBindings.Failed) { OnFailure = null }, onCancelled: InvoiceBindings.Cancelled,",
            StringComparison.Ordinal);
        var result = RunForRole("Coordinator", overridden);
        await Assert.That(result.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(result)).IsEqualTo(Artifacts(RunForRole("Coordinator", baseline)));
    }
}
