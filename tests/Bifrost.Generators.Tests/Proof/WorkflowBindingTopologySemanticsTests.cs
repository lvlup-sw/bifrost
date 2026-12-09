// -----------------------------------------------------------------------
// <copyright file="WorkflowBindingTopologySemanticsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Microsoft.CodeAnalysis;

using Bifrost.Generators.Tests.Fixtures;

namespace Bifrost.Generators.Tests.Proof;

/// <summary>
/// Exercises workflow/action refinement across <c>Switch</c> (<c>Branch</c>), <c>RepeatWhile</c> (<c>Loop</c>),
/// <c>Approve</c>, <c>Dispatch</c> failure recovery, and <c>Parallel</c> (<c>Fork</c>/<c>Join</c> noninterference
/// and <c>AGWF050</c> frame conflicts) on canonical <c>Workflow&lt;TState&gt;</c> declarations.
/// </summary>
[Property("Category", "Integration")]
public sealed class WorkflowBindingTopologySemanticsTests
{
    private static readonly string[] ProofIds = ["AGWF039", "AGWF040", "AGWF041", "AGWF042", "AGWF044", "AGWF045", "AGWF050"];

    [Test]
    public async Task SwitchBranches_WithLegalIngressAndRejoin_AreProved()
    {
        var diagnostics = RunClosedProof(TopologySource(
            boundContract: BoundStageContract(),
            actionDeclarations: StageActions(
                ("entry", 0, 1),
                ("branch-left", 1, 2),
                ("branch-right", 1, 2),
                ("done", 2, 3)),
            middleItems: SwitchItems()));

        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task SwitchBranch_WithRefutedIngress_ReportsAgwf041()
    {
        var diagnostic = SingleDiagnostic("AGWF041", TopologySource(
            boundContract: BoundStageContract(),
            actionDeclarations: StageActions(
                ("entry", 0, 1),
                ("branch-left", 1, 2),
                ("branch-right", 2, 2),
                ("done", 2, 3)),
            middleItems: SwitchItems()));

        await Assert.That(diagnostic.GetMessage()).Contains("EntryStep");
        await Assert.That(diagnostic.GetMessage()).Contains("BranchRightStep");
    }

    [Test]
    public async Task SwitchBranch_WithRefutedRejoin_ReportsAgwf041()
    {
        var diagnostic = SingleDiagnostic("AGWF041", TopologySource(
            boundContract: BoundStageContract(),
            actionDeclarations: StageActions(
                ("entry", 0, 1),
                ("branch-left", 1, 2),
                ("branch-right", 1, 4),
                ("done", 2, 3)),
            middleItems: SwitchItems()));

        await Assert.That(diagnostic.GetMessage()).Contains("BranchRightStep");
        await Assert.That(diagnostic.GetMessage()).Contains("DoneStep");
    }

    [Test]
    public async Task Loop_WithLegalBackEdgeAndExit_IsProved()
    {
        var diagnostics = RunClosedProof(TopologySource(
            boundContract: BoundStageContract(),
            actionDeclarations: StageActions(
                ("entry", 0, 1),
                ("loop-head", 1, 2),
                ("loop-tail", 2, 1),
                ("done", 1, 3)),
            middleItems: LoopItems()));

        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task Loop_WithRefutedBackEdge_ReportsAgwf041()
    {
        var source = TopologySource(
            boundContract: BoundStageContract(),
            actionDeclarations: """
                obj.Action("entry")
                    .Requires(order => order.Stage == 0)
                    .Ensures(order => order.Stage == 1)
                    .Modifies(order => order.Stage);
                obj.Action("loop-head")
                    .Requires(order => order.Stage == 1)
                    .Ensures(order => order.Stage == 2)
                    .Modifies(order => order.Stage);
                obj.Action("loop-tail")
                    .Requires(order => order.Stage == 2)
                    .Ensures(order => order.Stage == 4)
                    .Modifies(order => order.Stage);
                obj.Action("done")
                    .Requires(order => order.Stage == 1 || order.Stage == 4)
                    .Ensures(order => order.Stage == 3)
                    .Modifies(order => order.Stage);
                """,
            middleItems: LoopItems());

        var diagnostic = SingleDiagnostic("AGWF041", source);
        await Assert.That(diagnostic.GetMessage()).Contains("LoopTailStep");
        await Assert.That(diagnostic.GetMessage()).Contains("LoopHeadStep");
    }

    [Test]
    public async Task Approval_WithLegalApprovedAndRejectedContinuation_IsProved()
    {
        var diagnostics = RunClosedProof(TopologySource(
            boundContract: BoundStageContract(),
            actionDeclarations: StageActions(
                ("entry", 0, 1),
                ("rejected", 1, 3),
                ("done", 1, 3)),
            middleItems: """
                Approve(
                    "Gate",
                    "orders.approve",
                    onRejectedOrTimedOut:
                    [
                        Step("RejectedStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "rejected"))),
                        Finish("rejected-end"),
                    ]),
                """));

        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task DispatchFailureRecovery_MustOnlyAssumePreDispatchFramePreservedFacts()
    {
        var legal = RunClosedProof(FailureRecoverySource(recoveryGuard: 1));
        await Assert.That(legal).IsEmpty();

        var refuted = SingleDiagnostic("AGWF041", FailureRecoverySource(recoveryGuard: 99));
        await Assert.That(refuted.GetMessage()).Contains("RecoveryStep");
    }

    [Test]
    public async Task ParallelFork_DisjointFramesEstablishingConjoinedJoin_IsProved()
    {
        var diagnostics = RunClosedProof(ForkSource(conflictingWrites: false, doneLeftReq: 1, doneRightReq: 1));
        await Assert.That(diagnostics).IsEmpty();
    }

    [Test]
    public async Task ParallelFork_ConflictingSiblingWriteFrames_ReportsAgwf050()
    {
        var diagnostics = RunClosedProof(ForkSource(conflictingWrites: true, doneLeftReq: 1, doneRightReq: 1));
        var agwf050 = diagnostics.Single(d => d.Id == "AGWF050");
        await Assert.That(agwf050.GetMessage()).Contains("Stage");
    }

    [Test]
    public async Task ParallelFork_PostJoinRequirementNotEstablishedByArms_ReportsAgwf041()
    {
        var diagnostic = SingleDiagnostic("AGWF041", ForkSource(conflictingWrites: false, doneLeftReq: 1, doneRightReq: 99));
        await Assert.That(diagnostic.GetMessage()).Contains("DoneStep");
    }

    private static string BoundStageContract() => """
        .Requires(order => order.Stage == 0)
        .Ensures(order => order.Stage == 3)
        .Modifies(order => order.Stage)
        """;

    private static string StageActions(params (string Name, int Req, int Ens)[] items) =>
        string.Join(
            "\n",
            items.Select(i => $$"""
                obj.Action("{{i.Name}}")
                    .Requires(order => order.Stage == {{i.Req}})
                    .Ensures(order => order.Stage == {{i.Ens}})
                    .Modifies(order => order.Stage);
                """));

    private static string SwitchItems() => """
        Switch(
            "RouteSwitch",
            [
                When("left", IsLeft, [Step("BranchLeftStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "branch-left")))]),
            ],
            otherwise: [Step("BranchRightStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "branch-right")))]),
        """;

    private static string LoopItems() => """
        RepeatWhile(
            "RetryLoop",
            3,
            KeepLooping,
            [
                Step("LoopHeadStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "loop-head"))),
                Step("LoopTailStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "loop-tail"))),
            ]),
        """;

    private static string FailureRecoverySource(int recoveryGuard) => TopologySource(
        boundContract: """
            .Requires(order => order.Stage == 0)
            .Requires(order => order.Guard == 1)
            .Ensures(order => order.Stage == 3)
            .Modifies(order => order.Stage)
            """,
        actionDeclarations: $$"""
            obj.Action("entry")
                .Requires(order => order.Stage == 0)
                .Requires(order => order.Guard == 1)
                .Ensures(order => order.Stage == 1)
                .Modifies(order => order.Stage);
            obj.Action("done")
                .Requires(order => order.Stage == 1)
                .Requires(order => order.Guard == 1)
                .Ensures(order => order.Stage == 3)
                .Modifies(order => order.Stage);
            obj.Action("recover")
                .Requires(order => order.Guard == {{recoveryGuard}})
                .Ensures(order => order.Stage == 3)
                .Modifies(order => order.Stage);
            """,
        entryItemOverride: """
            Dispatch(
                "EntryStep",
                TopologyService.Work,
                ProjectReq,
                SelectDeadline,
                ApplyRes,
                ifFailed: "RecoveryStep",
                policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "entry"))),
            """,
        middleItems: string.Empty,
        trailingItems: """
            ,
                    Step("RecoveryStep", Identity, nextLabel: "done-end", policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "recover")))
            """);

    private static string ForkSource(bool conflictingWrites, int doneLeftReq, int doneRightReq)
    {
        var rightField = conflictingWrites ? "Stage" : "Right";
        var leftField = conflictingWrites ? "Stage" : "Left";

        return TopologySource(
            boundContract: $$"""
                .Requires(order => order.Stage == 0 && order.Left == 0 && order.Right == 0)
                .Ensures(order => order.Stage == 3)
                .Modifies(order => order.Stage)
                .Modifies(order => order.Left)
                .Modifies(order => order.Right)
                """,
            actionDeclarations: $$"""
                obj.Action("entry")
                    .Requires(order => order.Stage == 0 && order.Left == 0 && order.Right == 0)
                    .Ensures(order => order.Stage == 1 && order.Left == 0 && order.Right == 0)
                    .Modifies(order => order.Stage);
                obj.Action("fork-left")
                    .Requires(order => order.{{leftField}} == {{(conflictingWrites ? 1 : 0)}})
                    .Ensures(order => order.{{leftField}} == 1)
                    .Modifies(order => order.{{leftField}});
                obj.Action("fork-right")
                    .Requires(order => order.{{rightField}} == {{(conflictingWrites ? 1 : 0)}})
                    .Ensures(order => order.{{rightField}} == 1)
                    .Modifies(order => order.{{rightField}});
                obj.Action("done")
                    .Requires(order => order.{{leftField}} == {{doneLeftReq}} && order.{{rightField}} == {{doneRightReq}})
                    .Ensures(order => order.Stage == 3)
                    .Modifies(order => order.Stage);
                """,
            middleItems: """
                Parallel(
                    "SplitFork",
                    "JoinFork",
                    [
                        Arm("left", [Step("ForkLeftStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "fork-left")))]),
                        Arm("right", [Step("ForkRightStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "fork-right")))]),
                    ],
                    MergeArms),
                """);
    }

    private static Diagnostic[] RunClosedProof(string source)
    {
        var result = GeneratorTestHelper.RunGeneratorWithValidInput(source, ProofIds);
        return result.Diagnostics
            .Where(d => ProofIds.Contains(d.Id))
            .ToArray();
    }

    private static Diagnostic SingleDiagnostic(string expectedId, string source)
    {
        var diagnostics = RunClosedProof(source);
        if (diagnostics.Length != 1 || diagnostics[0].Id != expectedId)
        {
            throw new InvalidOperationException(
                $"Expected one {expectedId} diagnostic, found {diagnostics.Length}: "
                + string.Join(" | ", diagnostics.Select(d => $"{d.Id}: {d.GetMessage()}")));
        }

        return diagnostics[0];
    }

    private static string TopologySource(
        string boundContract,
        string actionDeclarations,
        string middleItems,
        string? entryItemOverride = null,
        string trailingItems = "")
    {
        var entryItem = entryItemOverride ?? """
            Step("EntryStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "entry"))),
            """;

        return $$"""
            using System;
            using System.Collections.Immutable;
            using Bifrost.Definitions;
            using Bifrost.Ontology;
            using Bifrost.Ontology.Builder;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            namespace BindingTopologyProof;

            public sealed class Order
            {
                public int Stage { get; set; }
                public int Guard { get; set; }
                public int Left { get; set; }
                public int Right { get; set; }
            }

            public sealed class OrdersOntology : DomainOntology
            {
                public override string DomainName => "orders";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.Object<Order>("Order", obj =>
                    {
                        obj.Action("run")
                            {{boundContract}}
                            .BoundToWorkflow("topology-semantics");

                        {{actionDeclarations}}
                    });
                }
            }

            public sealed record FlowState(int Route, bool Done);

            [Service("topology-service")]
            [IncludesWorkflow<TopologyWorkflow>]
            internal static partial class TopologyService
            {
                public static Pool Main { get; } = new("main");
                public static Job<int, int> Work { get; } =
                    new("work-job", 1) { InputSchema = "req.v1", ResultSchema = "res.v1", Pool = Main, HandlerKey = "worker.work" };
            }

            [Workflow("topology-semantics", 1, "orders.topology.v1")]
            internal sealed class TopologyWorkflow : Workflow<FlowState>
            {
                public override WorkflowPlan<FlowState> Flow =>
                [
                    {{entryItem}}
                    {{middleItems}}
                    Step("DoneStep", Identity, policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "done"))),
                    Finish("done-end"){{trailingItems}},
                ];

                [Binding("topo.identity")]
                private static FlowState Identity(FlowState state) => state;

                [Binding("topo.left")]
                private static bool IsLeft(FlowState state) => state.Route == 0;

                [Binding("topo.loop")]
                private static bool KeepLooping(FlowState state) => !state.Done;

                [Binding("topo.merge")]
                private static FlowState MergeArms(FlowState seed, ImmutableArray<JoinedWorkflowArm<FlowState>> _) => seed;

                [Binding("topo.req")]
                private static int ProjectReq(FlowState state) => state.Route;

                [Binding("topo.dl")]
                private static DateTimeOffset SelectDeadline(FlowState _) => DateTimeOffset.UnixEpoch;

                [Binding("topo.apply")]
                private static FlowState ApplyRes(FlowState state, int _) => state;
            }
            """;
    }
}
