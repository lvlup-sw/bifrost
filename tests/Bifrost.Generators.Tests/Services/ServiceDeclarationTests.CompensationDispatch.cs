using Bifrost.Definitions;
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
    public async Task AsyncCompensationDispatchAndActionReferencesMatchPortableGraphAndPromotedWorkflow(string role)
    {
        var services = await VerifyServiceInputs(role, "CompensationDispatch", "compensation-dispatch");
        var promoted = RunForRole(role, PromotedCompensationDispatchSource);
        await Assert.That(promoted.Diagnostics.ExceptReviewReducers()).IsEmpty();
        var promotedCompiled = ServiceCompiler.CompileJson(PortableJson(promoted)).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(promotedCompiled.Digest).IsEqualTo(services[0].Digest);
        await Assert.That(RoleArtifact(promoted)).IsEqualTo(
            RoleArtifact(RunForRole(role, Fixture("CompensationDispatchRoutes.cs.txt"))));

        foreach (var service in services)
        {
            var flow = service.Transitions.Single();
            var node = flow.Nodes["reserve-step"];
            await Assert.That(node.Action).IsEqualTo(new WorkflowActionReference("orders", "Order", "reserve"));
            var context = new CompensationContext("visit-1", "effect-1", Guid.Empty, 1, "reserve-step");
            var compensation = flow.FindCompensation("reserve-step", context) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(compensation.Compensation).IsEqualTo("release-reservation");
            await Assert.That(compensation.Function).IsNull();
            await Assert.That((compensation.Dispatch ?? throw new InvalidOperationException("Expected non-null value.")).Job).IsEqualTo(new VersionedKey("release", 1));
            await Assert.That((compensation.Dispatch.Operation ?? throw new InvalidOperationException("Expected non-null value.")).Id).IsEqualTo("reserve.comp.operation");
            await Assert.That(compensation.Dispatch.Retry).IsEqualTo(new RetryPolicy(2, TimeSpan.FromSeconds(5)));
            await Assert.That(TestValue.Required(node.Compensation).InverseAction)
                .IsEqualTo(new WorkflowActionReference("orders", "Order", "release"));
        }
    }

    private const string PromotedCompensationDispatchSource = """
        using System;
        using Bifrost.Definitions;
        using Bifrost.Ontology;
        using Bifrost.Ontology.Builder;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        internal sealed class ReserveOrder
        {
            public int Stage { get; set; }
        }

        internal sealed class ReserveOrdersOntology : DomainOntology
        {
            public override string DomainName => "orders";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.Object<ReserveOrder>("Order", obj =>
                {
                    obj.Action("reserve-flow")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage)
                        .BoundToWorkflow("reserve-process");

                    obj.Action("reserve")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage);

                    obj.Action("release")
                        .Requires(order => order.Stage == 1)
                        .Ensures(order => order.Stage == 0)
                        .Modifies(order => order.Stage);
                });
            }
        }

        [Service("compensation-dispatch")]
        [IncludesWorkflow<ReserveProcess>]
        internal static partial class CompensationCatalog
        {
            public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };

            public static Pool Reservations { get; } = new("reservations");

            public static Job<int, int> Reserve { get; } = new("reserve", 1)
            {
                InputSchema = "reserve.v1",
                ResultSchema = "reserve.v1",
                Pool = Reservations,
                HandlerKey = "reserve.apply",
            };

            public static Job<int, int> Release { get; } = new("release", 1)
            {
                InputSchema = "reserve.v1",
                ResultSchema = "reserve.v1",
                Pool = Reservations,
                Recovery = JobRecovery.Idempotent,
                HandlerKey = "reserve.release",
            };
        }

        [Workflow("reserve-process", 1, "reserve.v1")]
        internal sealed class ReserveProcess : Workflow<int>
        {
            public override WorkflowPlan<int> Flow =>
            [
                Dispatch(
                    "reserve-step",
                    CompensationCatalog.Reserve,
                    ReserveBindings.ProjectRequest,
                    ReserveBindings.SelectDeadline,
                    ReserveBindings.ApplyResult,
                    policy: new VisitPolicy<int>(
                        Action: new WorkflowActionReference("orders", "Order", "reserve"),
                        Compensation: CompensateJob(
                            "release-reservation",
                            CompensationCatalog.Release,
                            ReserveBindings.ProjectCompRequest,
                            onSuccess: ReserveBindings.ApplyCompResult,
                            operationKey: ReserveBindings.ProjectCompOperation,
                            admissionDeadline: ReserveBindings.SelectCompDeadline,
                            retry: new RetryPolicy(2, TimeSpan.FromSeconds(5)),
                            inverseAction: new WorkflowActionReference("orders", "Order", "release")))),
                Finish("done"),
            ];
        }

        internal static class ReserveBindings
        {
            [Binding("reserve.request")]
            public static int ProjectRequest(int state) => state;

            [Binding("reserve.deadline")]
            public static DateTimeOffset SelectDeadline(int state) => DateTimeOffset.UnixEpoch;

            [Binding("reserve.on-success")]
            public static int ApplyResult(int state, int delta) => state + delta;

            [Binding("reserve.comp.request")]
            public static int ProjectCompRequest(int state, CompensationContext context) => state;

            [Binding("reserve.comp.operation")]
            public static OperationKey ProjectCompOperation(int state, CompensationContext context) => new("undo:" + context.InvocationId);

            [Binding("reserve.comp.deadline")]
            public static DateTimeOffset SelectCompDeadline(int state, CompensationContext context) => DateTimeOffset.UnixEpoch;

            [Binding("reserve.comp.on-success")]
            public static int ApplyCompResult(int state, int delta) => state - delta;
        }
        """;
}
