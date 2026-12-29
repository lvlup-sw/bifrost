// -----------------------------------------------------------------------
// <copyright file="WorkflowBindingProofAnalyzerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Microsoft.CodeAnalysis;

using Bifrost.Generators.Tests.Fixtures;

namespace Bifrost.Generators.Tests.Proof;

/// <summary>
/// End-to-end generator tests for compilation-local workflow/action refinement, authority,
/// occurrence action resolution, and typed compensation proofs on canonical <c>[Service]</c>
/// + <c>Workflow&lt;TState&gt;</c> and <c>Routes.WorkflowDefinition&lt;TState&gt;</c> declarations.
/// </summary>
[Property("Category", "Integration")]
public sealed class WorkflowBindingProofAnalyzerTests
{
    private static readonly string[] ProofIds = ["AGWF039", "AGWF040", "AGWF041", "AGWF042", "AGWF044", "AGWF045", "AGWF050"];

    [Test]
    public async Task RecursiveWorkflowBindingNamesTheActionThatClosesTheCycle()
    {
        var source = LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: ActionPolicy("fulfill"),
            secondPolicy: ActionPolicy("complete"));

        var diagnostic = SingleBindingDiagnostic(source);
        await Assert.That(diagnostic.Id).IsEqualTo("AGWF042");
        await Assert.That(diagnostic.GetMessage()).Contains(
            "recursive workflow binding cycle: orders/Order/fulfill -> orders/Order/fulfill");
    }

    [Test]
    public async Task ValidLinearWorkflow_WithStringBinding_CompilesAndReportsNoBindingDiagnostic()
    {
        var source = LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: ActionPolicy("receive"),
            secondPolicy: ActionPolicy("complete"));

        var diagnostics = BindingDiagnostics(source);
        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task CanonicalRouteDsl_And_PromotedWorkflow_ProduceIdenticalProofAndRefutation()
    {
        foreach (int secondReq in new[] { 1, 99 })
        {
            var promoted = LinearSource(
                "fulfill-order",
                Action("receive", 0, 1),
                Action("complete", secondReq, 2),
                ActionPolicy("receive"),
                ActionPolicy("complete"));
            var routes = RouteLinearSource(secondReq);

            var promotedDiags = BindingDiagnostics(promoted);
            var routesDiags = BindingDiagnostics(routes);

            await Assert.That(routesDiags.Select(d => d.Id))
                .IsEquivalentTo(promotedDiags.Select(d => d.Id));
            if (secondReq == 99)
            {
                await Assert.That(promotedDiags.Single().Id).IsEqualTo("AGWF041");
            }
            else
            {
                await Assert.That(promotedDiags).IsEmpty();
            }
        }
    }

    [Test]
    public async Task EntryStepRequirementNotImpliedByBoundAction_ReportsAgwf041()
    {
        var diagnostic = SingleBindingDiagnostic(LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 99, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: ActionPolicy("receive"),
            secondPolicy: ActionPolicy("complete")));

        await Assert.That(diagnostic.Id).IsEqualTo("AGWF041");
        await Assert.That(diagnostic.GetMessage()).Contains("ReceiveStep");
    }

    [Test]
    public async Task ExitStepGuaranteeDoesNotImplyBoundGuarantee_ReportsAgwf041()
    {
        var diagnostic = SingleBindingDiagnostic(LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 1),
            firstPolicy: ActionPolicy("receive"),
            secondPolicy: ActionPolicy("complete")));

        await Assert.That(diagnostic.Id).IsEqualTo("AGWF041");
        await Assert.That(diagnostic.GetMessage()).Contains("CompleteStep");
    }

    [Test]
    public async Task DispatchWithoutActionReferenceInBoundWorkflow_ReportsAgwf040()
    {
        var diagnostic = SingleBindingDiagnostic(LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: "null",
            secondPolicy: ActionPolicy("complete"),
            useDispatchForFirst: true));

        await Assert.That(diagnostic.Id).IsEqualTo("AGWF040");
        await Assert.That(diagnostic.GetMessage()).Contains("ReceiveStep");
    }

    [Test]
    public async Task UnresolvedActionIdentityInBoundWorkflow_ReportsAgwf040()
    {
        var diagnostic = SingleBindingDiagnostic(LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: ActionPolicy("nonexistent"),
            secondPolicy: ActionPolicy("complete")));

        await Assert.That(diagnostic.Id).IsEqualTo("AGWF040");
        await Assert.That(diagnostic.GetMessage()).Contains("orders/Order/nonexistent");
    }

    [Test]
    public async Task NonConstantActionIdentity_ReportsAgwf040_AndDynamicBoundToWorkflow_ReportsAgwf042()
    {
        var dynamicAction = SingleBindingDiagnostic(LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: "new VisitPolicy<FlowState>(Action: new WorkflowActionReference(\"orders\", \"Order\", DynamicName()))",
            secondPolicy: ActionPolicy("complete")));

        await Assert.That(dynamicAction.Id).IsEqualTo("AGWF040");

        var dynamicBindingSource = LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: ActionPolicy("receive"),
            secondPolicy: ActionPolicy("complete"))
            .Replace(".BoundToWorkflow(\"fulfill-order\")", ".BoundToWorkflow(DomainName + \"-flow\")", StringComparison.Ordinal);

        var dynamicBinding = SingleBindingDiagnostic(dynamicBindingSource);
        await Assert.That(dynamicBinding.Id).IsEqualTo("AGWF042");
    }

    [Test]
    public async Task DuplicateWorkflowKeyAcrossServices_ReportsAgwf039()
    {
        var source = LinearSource(
            boundWorkflowName: "fulfill-order",
            firstAction: Action("receive", 0, 1),
            secondAction: Action("complete", 1, 2),
            firstPolicy: ActionPolicy("receive"),
            secondPolicy: ActionPolicy("complete")) + """

            [Service("duplicate-orders-service")]
            [IncludesWorkflow<SecondFulfillWorkflow>]
            internal static partial class DuplicateOrdersService
            {
            }

            [Workflow("fulfill-order", 2, "orders.flow.v1")]
            internal sealed class SecondFulfillWorkflow : Workflow<FlowState>
            {
                public override WorkflowPlan<FlowState> Flow => [Finish("done")];
            }
            """;

        var diagnostic = SingleBindingDiagnostic(source);
        await Assert.That(diagnostic.Id).IsEqualTo("AGWF039");
    }

    [Test]
    public async Task AuthorityLattice_LegalAndExceedingJoin_AreProvedAndRefuted()
    {
        var legal = BindingDiagnostics(AuthoritySource("manager"));
        await Assert.That(legal).IsEmpty();

        var exceeded = SingleBindingDiagnostic(AuthoritySource("director"));
        await Assert.That(exceeded.Id).IsEqualTo("AGWF041");
        await Assert.That(exceeded.GetMessage()).Contains("authority");
    }

    [Test]
    public async Task TypedCompensateJob_WithMatchingInverseAction_IsProved()
    {
        var diagnostics = BindingDiagnostics(CompensationSource(
            inverseActionName: "release",
            includeSecondInverse: true));

        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task TypedCompensateJob_WithDisagreeingInverseAction_ReportsAgwf044()
    {
        var diagnostic = SingleBindingDiagnostic(CompensationSource(
            inverseActionName: "wrong-inverse",
            includeSecondInverse: true));

        await Assert.That(diagnostic.Id).IsEqualTo("AGWF044");
        await Assert.That(diagnostic.GetMessage()).Contains("wrong-inverse");
    }

    [Test]
    public async Task TypedCompensation_MissingInverseOnEarlierMutatingDispatch_ReportsAgwf045()
    {
        var diagnostic = SingleBindingDiagnostic(CompensationSource(
            inverseActionName: "release",
            includeSecondInverse: false));

        await Assert.That(diagnostic.Id).IsEqualTo("AGWF045");
    }

    private static Diagnostic[] BindingDiagnostics(string source)
    {
        var result = GeneratorTestHelper.RunGeneratorWithValidInput(source, ProofIds);
        return result.Diagnostics
            .Where(d => ProofIds.Contains(d.Id))
            .ToArray();
    }

    private static Diagnostic SingleBindingDiagnostic(string source)
    {
        var diagnostics = BindingDiagnostics(source);
        if (diagnostics.Length != 1)
        {
            throw new InvalidOperationException(
                $"Expected 1 proof diagnostic, got {diagnostics.Length}: "
                + string.Join(" | ", diagnostics.Select(d => $"{d.Id}: {d.GetMessage()}")));
        }

        return diagnostics[0];
    }

    private static string Action(string name, int requires, int ensures) => $$"""
        obj.Action("{{name}}")
            .Requires(order => order.Stage == {{requires}})
            .Ensures(order => order.Stage == {{ensures}})
            .Modifies(order => order.Stage);
        """;

    private static string ActionPolicy(string name) =>
        $"new VisitPolicy<FlowState>(Action: new WorkflowActionReference(\"orders\", \"Order\", \"{name}\"))";

    private static string LinearSource(
        string boundWorkflowName,
        string firstAction,
        string secondAction,
        string firstPolicy,
        string secondPolicy,
        bool useDispatchForFirst = false)
    {
        var firstItem = useDispatchForFirst
            ? $"Dispatch(\"ReceiveStep\", OrdersService.Work, ProjectReq, SelectDeadline, ApplyRes, policy: {firstPolicy})"
            : $"Step(\"ReceiveStep\", Identity, policy: {firstPolicy})";

        return $$"""
            using System;
            using Bifrost.Definitions;
            using Bifrost.Ontology;
            using Bifrost.Ontology.Builder;
            using Bifrost.Ontology.Descriptors;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace BindingProofTests;

            public sealed class Order { public int Stage { get; set; } }

            public sealed class OrdersOntology : DomainOntology
            {
                public override string DomainName => "orders";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.Object<Order>("Order", obj =>
                    {
                        obj.Action("fulfill")
                            .Requires(order => order.Stage == 0)
                            .Ensures(order => order.Stage == 2)
                            .Modifies(order => order.Stage)
                            .BoundToWorkflow("{{boundWorkflowName}}");

                        {{firstAction}}
                        {{secondAction}}
                    });
                }
            }

            public sealed record FlowState(int Stage);

            [Service("orders-service")]
            [IncludesWorkflow<FulfillWorkflow>]
            internal static partial class OrdersService
            {
                public static Pool Main { get; } = new("main");
                public static Job<int, int> Work { get; } =
                    new("work-job", 1) { InputSchema = "req.v1", ResultSchema = "res.v1", Pool = Main, HandlerKey = "worker.work" };
            }

            [Workflow("{{boundWorkflowName}}", 1, "orders.flow.v1")]
            internal sealed class FulfillWorkflow : Workflow<FlowState>
            {
                public override WorkflowPlan<FlowState> Flow =>
                [
                    {{firstItem}},
                    Step("CompleteStep", Identity, policy: {{secondPolicy}}),
                    Finish("done"),
                ];

                private static string DynamicName() => "receive";

                [Binding("orders.identity")]
                private static FlowState Identity(FlowState state) => state;

                [Binding("orders.req")]
                private static int ProjectReq(FlowState state) => state.Stage;

                [Binding("orders.dl")]
                private static DateTimeOffset SelectDeadline(FlowState _) => DateTimeOffset.UnixEpoch;

                [Binding("orders.apply")]
                private static FlowState ApplyRes(FlowState state, int _) => state;
            }
            """;
    }

    private static string RouteLinearSource(int secondRequirement) => $$"""
        using System;
        using Bifrost.Definitions;
        using Bifrost.Ontology;
        using Bifrost.Ontology.Builder;
        using Bifrost.Ontology.Descriptors;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace BindingProofRoutesTests;

        public sealed class Order { public int Stage { get; set; } }

        public sealed class OrdersOntology : DomainOntology
        {
            public override string DomainName => "orders";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.Object<Order>("Order", obj =>
                {
                    obj.Action("fulfill")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage)
                        .BoundToWorkflow("fulfill-order");

                    obj.Action("receive")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage);

                    obj.Action("complete")
                        .Requires(order => order.Stage == {{secondRequirement}})
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage);
                });
            }
        }

        public sealed record FlowState(int Stage);

        [Service("orders-route-service")]
        [IncludesWorkflow(typeof(FulfillRouteWorkflow))]
        internal static partial class OrdersRouteService
        {
            public static Pool Main { get; } = new("main");
        }

        [Workflow("fulfill-order", 1, "orders.flow.v1")]
        internal sealed class FulfillRouteWorkflow : Bifrost.Services.Routes.WorkflowDefinition<FlowState>
        {
            public override void Define(WorkflowRoute<FlowState> flow) =>
                flow.StartWith(Receive).Then(CompleteNode).FinishWith(Done);

            [Node("ReceiveStep")]
            public Step<FlowState> Receive { get; } = new()
            {
                Run = Identity,
                Action = new WorkflowActionReference("orders", "Order", "receive"),
            };

            [Node("CompleteStep")]
            public Step<FlowState> CompleteNode { get; } = new()
            {
                Run = Identity,
                Action = new WorkflowActionReference("orders", "Order", "complete"),
            };

            [Node("done")]
            public End<FlowState> Done { get; } = new();

            [Binding("orders.route.identity")]
            private static FlowState Identity(FlowState state) => state;
        }
        """;

    private static string AuthoritySource(string secondAuthority) => $$"""
        using System;
        using Bifrost.Definitions;
        using Bifrost.Ontology;
        using Bifrost.Ontology.Builder;
        using Bifrost.Ontology.Descriptors;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace BindingAuthorityProofTests;

        public sealed class Order { public int Stage { get; set; } }

        public sealed class OrdersOntology : DomainOntology
        {
            public override string DomainName => "orders";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.AuthorityAxis("approval", "clerk", "manager", "director");
                builder.Authority("clerk").At("approval", "clerk");
                builder.Authority("manager").At("approval", "manager");
                builder.Authority("director").At("approval", "director");

                builder.Object<Order>("Order", obj =>
                {
                    obj.Action("fulfill")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage)
                        .RequiresAuthority("manager")
                        .BoundToWorkflow("fulfill-order");

                    obj.Action("receive")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage)
                        .RequiresAuthority("clerk");

                    obj.Action("complete")
                        .Requires(order => order.Stage == 1)
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage)
                        .RequiresAuthority("{{secondAuthority}}");
                });
            }
        }

        public sealed record FlowState(int Stage);

        [Service("auth-service")]
        [IncludesWorkflow<AuthWorkflow>]
        internal static partial class AuthService
        {
            public static Pool Main { get; } = new("main");
        }

        [Workflow("fulfill-order", 1, "orders.flow.v1")]
        internal sealed class AuthWorkflow : Workflow<FlowState>
        {
            public override WorkflowPlan<FlowState> Flow =>
            [
                Step("ReceiveStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "receive"))),
                Step("CompleteStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "complete"))),
                Finish("done"),
            ];

            [Binding("auth.identity")]
            private static FlowState Identity(FlowState state) => state;
        }
        """;

    private static string CompensationSource(string inverseActionName, bool includeSecondInverse)
    {
        var firstCompensation = includeSecondInverse
            ? $$"""
                ,
                                Compensation: CompensateJob(
                                    "undo-reserve-comp",
                                    CompService.UndoJob,
                                    ProjectCompReq,
                                    ApplyCompRes,
                                    inverseAction: new WorkflowActionReference("orders", "Order", "{{inverseActionName}}"))
                """
            : string.Empty;

        return $$"""
            using System;
            using Bifrost.Definitions;
            using Bifrost.Ontology;
            using Bifrost.Ontology.Builder;
            using Bifrost.Ontology.Descriptors;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace BindingCompensationProofTests;

            public sealed class Order
            {
                public int Stage { get; set; }
                public bool Charged { get; set; }
            }

            public sealed class OrdersOntology : DomainOntology
            {
                public override string DomainName => "orders";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.Object<Order>("Order", obj =>
                    {
                        obj.Action("fulfill")
                            .Requires(order => order.Stage == 0 && !order.Charged)
                            .Ensures(order => order.Stage == 1 && order.Charged)
                            .Modifies(order => order.Stage)
                            .Modifies(order => order.Charged)
                            .BoundToWorkflow("comp-flow");

                        obj.Action("reserve")
                            .Requires(order => order.Stage == 0 && !order.Charged)
                            .Ensures(order => order.Stage == 1)
                            .Modifies(order => order.Stage);

                        obj.Action("release")
                            .Requires(order => order.Stage == 1 && !order.Charged)
                            .Ensures(order => order.Stage == 0)
                            .Modifies(order => order.Stage);

                        obj.Action("wrong-inverse")
                            .Requires(order => order.Stage == 1 && !order.Charged)
                            .Ensures(order => order.Stage == 99)
                            .Modifies(order => order.Stage);

                        obj.Action("charge")
                            .Requires(order => order.Stage == 1 && !order.Charged)
                            .Ensures(order => order.Charged)
                            .Modifies(order => order.Charged);

                        obj.Action("refund")
                            .Requires(order => order.Stage == 1 && order.Charged)
                            .Ensures(order => !order.Charged)
                            .Modifies(order => order.Charged);
                    });
                }
            }

            public sealed record FlowState(int Stage);

            [Service("comp-service")]
            [IncludesWorkflow<CompWorkflow>]
            internal static partial class CompService
            {
                public static Pool Main { get; } = new("main");
                public static Job<int, int> WorkJob { get; } =
                    new("work-job", 1) { InputSchema = "req.v1", ResultSchema = "res.v1", Pool = Main, HandlerKey = "worker.work" };
                public static Job<int, int> UndoJob { get; } =
                    new("undo-job", 1) { InputSchema = "req.v1", ResultSchema = "res.v1", Pool = Main, HandlerKey = "worker.undo" };
            }

            [Workflow("comp-flow", 1, "orders.comp.v1")]
            internal sealed class CompWorkflow : Workflow<FlowState>
            {
                public override WorkflowPlan<FlowState> Flow =>
                [
                    Dispatch(
                        "ReserveStep",
                        CompService.WorkJob,
                        ProjectReq,
                        SelectDeadline,
                        ApplyRes,
                        policy: new VisitPolicy<FlowState>(
                            Action: new WorkflowActionReference("orders", "Order", "reserve"){{firstCompensation}})),
                    Dispatch(
                        "ChargeStep",
                        CompService.WorkJob,
                        ProjectReq,
                        SelectDeadline,
                        ApplyRes,
                        policy: new VisitPolicy<FlowState>(
                            Action: new WorkflowActionReference("orders", "Order", "charge"),
                            Compensation: CompensateJob(
                                "refund-comp",
                                CompService.UndoJob,
                                ProjectCompReq,
                                ApplyCompRes,
                                inverseAction: new WorkflowActionReference("orders", "Order", "refund")))),
                    Finish("done"),
                ];

                [Binding("comp.req")]
                private static int ProjectReq(FlowState state) => state.Stage;

                [Binding("comp.dl")]
                private static DateTimeOffset SelectDeadline(FlowState _) => DateTimeOffset.UnixEpoch;

                [Binding("comp.apply")]
                private static FlowState ApplyRes(FlowState state, int _) => state;

                [Binding("comp.undo.req")]
                private static int ProjectCompReq(FlowState state, CompensationContext _) => state.Stage;

                [Binding("comp.undo.apply")]
                private static FlowState ApplyCompRes(FlowState state, int _) => state;
            }
            """;
    }
}
