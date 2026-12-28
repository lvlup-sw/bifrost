using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task SleepAndSignalNodesMatchPortableGraphAndPromotedWorkflow(string role)
    {
        var services = await VerifyServiceInputs(role, "SleepSignal", "sleep-signal");
        var promoted = RunForRole(role, PromotedSleepSignalSource);
        await Assert.That(promoted.Diagnostics.ExceptReviewReducers()).IsEmpty();
        var promotedCompiled = ServiceCompiler.CompileJson(PortableJson(promoted)).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(promotedCompiled.Digest).IsEqualTo(services[0].Digest);
        await Assert.That(RoleArtifact(promoted)).IsEqualTo(
            RoleArtifact(RunForRole(role, Fixture("SleepSignalRoutes.cs.txt"))));

        foreach (var service in services)
        {
            var flow = service.Transitions.Single();
            var fixedSleep = flow.Nodes["cooldown-sleep"];
            await Assert.That(fixedSleep.Kind).IsEqualTo(NodeKind.Sleep);
            await Assert.That(fixedSleep.Timeout).IsEqualTo(TimeSpan.FromSeconds(30));
            await Assert.That(fixedSleep.Function).IsNull();

            var dynamicSleep = flow.Nodes["dynamic-backoff"];
            await Assert.That(dynamicSleep.Kind).IsEqualTo(NodeKind.Sleep);
            await Assert.That(dynamicSleep.Timeout).IsNull();
            await Assert.That(TestValue.Required(dynamicSleep.Function).Id).IsEqualTo("payment.backoff");
            await Assert.That(dynamicSleep.Function.OutputSchema).IsEqualTo(PlatformSchemas.Duration);

            var signal = flow.Nodes["await-webhook"];
            await Assert.That(signal.Kind).IsEqualTo(NodeKind.Signal);
            await Assert.That(signal.Timeout).IsEqualTo(TimeSpan.FromMinutes(15));
            await Assert.That(signal.Signal).IsEqualTo(new SignalDefinition("payment.captured", "payment.webhook.v1"));
            await Assert.That((flow.FindEdge("await-webhook", EdgeKind.Signaled) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsEqualTo("dynamic-backoff");
            await Assert.That((flow.FindEdge("await-webhook", EdgeKind.TimedOut) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsNull();
        }
    }

    private const string PromotedSleepSignalSource = """
        using System;
        using Bifrost.Definitions;
        using Bifrost.Ontology;
        using Bifrost.Ontology.Builder;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        internal sealed class PaymentOrder
        {
            public int Stage { get; set; }
        }

        internal sealed class PaymentOrdersOntology : DomainOntology
        {
            public override string DomainName => "payments";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.Object<PaymentOrder>("PaymentOrder", obj =>
                {
                    obj.Action("settle-flow")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage)
                        .BoundToWorkflow("settle-payment");

                    obj.Action("authorize")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage);

                    obj.Action("capture")
                        .Requires(order => order.Stage == 1)
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage);
                });
            }
        }

        [Service("sleep-signal")]
        [IncludesWorkflow<SettlePaymentFlow>]
        internal static partial class SleepSignalCatalog
        {
            public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };

            public static Pool Payments { get; } = new("payments");

            public static MessageContract<int> WebhookContract { get; } = new("payment.webhook.v1", 1);

            public static Job<int, int> Authorize { get; } = new("authorize", 1)
            {
                InputSchema = "payment.v1",
                ResultSchema = "payment.v1",
                Pool = Payments,
                HandlerKey = "payment.authorize",
            };

            public static Job<int, int> Capture { get; } = new("capture", 1)
            {
                InputSchema = "payment.v1",
                ResultSchema = "payment.v1",
                Pool = Payments,
                HandlerKey = "payment.capture",
            };
        }

        [Workflow("settle-payment", 1, "payment.v1")]
        internal sealed class SettlePaymentFlow : Workflow<int>
        {
            public override WorkflowPlan<int> Flow =>
            [
                Dispatch(
                    "authorize-step",
                    SleepSignalCatalog.Authorize,
                    SleepSignalBindings.ProjectRequest,
                    SleepSignalBindings.SelectDeadline,
                    SleepSignalBindings.ApplyDelta,
                    policy: new VisitPolicy<int>(Action: new WorkflowActionReference("payments", "PaymentOrder", "authorize"))),
                Delay("cooldown-sleep", TimeSpan.FromSeconds(30), policy: new VisitPolicy<int>(Timeout: TimeSpan.FromSeconds(5))),
                AwaitSignal<int>(
                    "await-webhook",
                    "payment.captured",
                    SleepSignalCatalog.WebhookContract,
                    SleepSignalBindings.ApplySignal,
                    timeout: TimeSpan.FromMinutes(15),
                    onTimedOut: SleepSignalBindings.MarkExpired),
                Delay("dynamic-backoff", SleepSignalBindings.SelectBackoff),
                Dispatch(
                    "capture-step",
                    SleepSignalCatalog.Capture,
                    SleepSignalBindings.ProjectRequest,
                    SleepSignalBindings.SelectDeadline,
                    SleepSignalBindings.ApplyDelta,
                    policy: new VisitPolicy<int>(Action: new WorkflowActionReference("payments", "PaymentOrder", "capture"))),
                Finish("done-end"),
            ];
        }

        internal static class SleepSignalBindings
        {
            [Binding("payment.request")]
            public static int ProjectRequest(int state) => state;

            [Binding("payment.deadline")]
            public static DateTimeOffset SelectDeadline(int state) => DateTimeOffset.UnixEpoch;

            [Binding("payment.apply")]
            public static int ApplyDelta(int state, int delta) => state + delta;

            [Binding("payment.on-signal")]
            public static int ApplySignal(int state, int signalAmount) => state + signalAmount;

            [Binding("payment.on-timeout")]
            public static int MarkExpired(int state) => -1;

            [Binding("payment.backoff")]
            public static TimeSpan SelectBackoff(int state) => TimeSpan.FromSeconds(5);
        }
        """;
}
