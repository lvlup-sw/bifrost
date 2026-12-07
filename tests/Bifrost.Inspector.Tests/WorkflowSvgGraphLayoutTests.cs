using System.Xml.Linq;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using BifrostStarter.Catalog;

namespace Bifrost.Inspector.Tests;

public sealed class WorkflowSvgGraphLayoutTests
{
    [Test]
    public async Task LinearWorkflowComputesDeterministicMonotonicRanksAndCleanSvg()
    {
        var compiled = RequireCompiled(new ServiceDefinition(
            ServiceKey: "linear-suite",
            FormatVersion: 1,
            Pools: [new PoolDefinition("default", PoolOrdering.TenantRotation, 32, 1, 1, 64)],
            Jobs: [new JobDefinition(
                new VersionedKey("run-task", 1),
                "default",
                "suite.in.v1",
                "suite.out.v1",
                JobRecovery.Idempotent,
                null,
                null,
                new BindingReference("suite.handler", ["suite.in.v1"], "suite.out.v1"))],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("linear-flow", 1),
                    "suite.state.v1",
                    "prepare",
                    [
                        new NodeDefinition(
                            "prepare",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "execute")],
                            Function: new BindingReference("suite.prepare", ["suite.state.v1"], "suite.state.v1")),
                        new NodeDefinition(
                            "execute",
                            NodeKind.Dispatch,
                            [
                                new EdgeDefinition(
                                    EdgeKind.Success,
                                    "success",
                                    "gate",
                                    new BindingReference("suite.apply", ["suite.state.v1", "suite.out.v1"], "suite.state.v1")),
                                new EdgeDefinition(EdgeKind.Failure, "failure"),
                                new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                                new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                                new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
                            ],
                            Dispatch: new DispatchDefinition(
                                new VersionedKey("run-task", 1),
                                new BindingReference("suite.req", ["suite.state.v1"], "suite.in.v1"),
                                new BindingReference("suite.op", ["suite.state.v1"], PlatformSchemas.OperationKey),
                                new BindingReference("suite.dl", ["suite.state.v1"], PlatformSchemas.Instant))),
                        new NodeDefinition(
                            "gate",
                            NodeKind.Approval,
                            [
                                new EdgeDefinition(EdgeKind.Approved, "approved", "done"),
                                new EdgeDefinition(EdgeKind.Rejected, "rejected", "done"),
                            ],
                            ApprovalGrant: "suite.approve"),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: []));

        var table = compiled.Transitions.Single();
        var first = WorkflowSvgGraphLayout.Compute(table);
        var second = WorkflowSvgGraphLayout.Compute(table);

        await Assert.That(first.Nodes.Select(n => (n.Key, n.Rank, n.X, n.Y)))
            .IsEquivalentTo(second.Nodes.Select(n => (n.Key, n.Rank, n.X, n.Y)));

        var byKey = first.Nodes.ToDictionary(n => n.Key, StringComparer.Ordinal);
        await Assert.That(byKey["prepare"].Rank).IsEqualTo(0);
        await Assert.That(byKey["prepare"].IsEntry).IsTrue();
        await Assert.That(byKey["execute"].Rank).IsEqualTo(1);
        await Assert.That(byKey["gate"].Rank).IsEqualTo(2);
        await Assert.That(byKey["done"].Rank).IsEqualTo(3);
        await Assert.That(byKey["prepare"].X).IsLessThan(byKey["execute"].X);
        await Assert.That(byKey["execute"].X).IsLessThan(byKey["gate"].X);
        await Assert.That(byKey["gate"].X).IsLessThan(byKey["done"].X);
        await Assert.That(first.Edges.All(e => !e.IsBackEdge)).IsTrue();

        var svg = WorkflowSvgGraphLayout.RenderSvg(first);
        var secondSvg = WorkflowSvgGraphLayout.RenderSvg(second);
        await Assert.That(svg).IsEqualTo(secondSvg);
        await Assert.That(svg).DoesNotContain("style=");
        await Assert.That(svg).DoesNotContain("<script");
        _ = XDocument.Parse(svg);
    }

    [Test]
    public async Task ForkJoinWorkflowPlacesParallelArmsOnSharedLayerAndConvergesAtJoin()
    {
        var compiled = RequireCompiled(new ServiceDefinition(
            ServiceKey: "fork-join-suite",
            FormatVersion: 1,
            Pools: [],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("parallel-flow", 1),
                    "suite.state.v1",
                    "split",
                    [
                        new NodeDefinition(
                            "split",
                            NodeKind.Fork,
                            [
                                new EdgeDefinition(EdgeKind.Next, "alpha", "arm-alpha"),
                                new EdgeDefinition(EdgeKind.Next, "beta", "arm-beta"),
                                new EdgeDefinition(EdgeKind.Next, "gamma", "arm-gamma"),
                            ]),
                        new NodeDefinition(
                            "arm-alpha",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "converge")],
                            Function: new BindingReference("suite.alpha", ["suite.state.v1"], "suite.state.v1")),
                        new NodeDefinition(
                            "arm-beta",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "converge")],
                            Function: new BindingReference("suite.beta", ["suite.state.v1"], "suite.state.v1")),
                        new NodeDefinition(
                            "arm-gamma",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "converge")],
                            Function: new BindingReference("suite.gamma", ["suite.state.v1"], "suite.state.v1")),
                        new NodeDefinition(
                            "converge",
                            NodeKind.Join,
                            [new EdgeDefinition(EdgeKind.Next, "next", "complete")],
                            Function: new BindingReference("suite.merge", ["suite.state.v1", PlatformSchemas.JoinArms], "suite.state.v1"),
                            JoinSources: ["arm-alpha", "arm-beta", "arm-gamma"]),
                        new NodeDefinition("complete", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: []));

        var layout = WorkflowSvgGraphLayout.Compute(compiled.Transitions.Single());
        var byKey = layout.Nodes.ToDictionary(n => n.Key, StringComparer.Ordinal);

        await Assert.That(byKey["split"].Rank).IsEqualTo(0);
        await Assert.That(byKey["arm-alpha"].Rank).IsEqualTo(1);
        await Assert.That(byKey["arm-beta"].Rank).IsEqualTo(1);
        await Assert.That(byKey["arm-gamma"].Rank).IsEqualTo(1);
        await Assert.That(byKey["converge"].Rank).IsEqualTo(2);
        await Assert.That(byKey["complete"].Rank).IsEqualTo(3);

        var armYs = new[] { byKey["arm-alpha"].Y, byKey["arm-beta"].Y, byKey["arm-gamma"].Y };
        await Assert.That(armYs.Distinct().Count()).IsEqualTo(3);
        await Assert.That(byKey["arm-alpha"].Y).IsLessThan(byKey["arm-beta"].Y);
        await Assert.That(byKey["arm-beta"].Y).IsLessThan(byKey["arm-gamma"].Y);

        var svg = WorkflowSvgGraphLayout.RenderSvg(layout);
        await Assert.That(svg).Contains("bf-node-fork");
        await Assert.That(svg).Contains("bf-node-join");
    }

    [Test]
    public async Task BranchWorkflowFromStarterTemplateCatalogRendersGuardedPathsAndApprovalGate()
    {
        var compiled = OrderFulfillmentCatalog.CompiledService;
        var table = compiled.Transitions.Single(t => t.Key.Name == FulfillOrder.WorkflowId);

        var stateProvider = new InMemoryInspectorStateProvider(compiled);
        stateProvider.ParkForApproval(
            runId: "run-order-42",
            workflow: table.Key,
            nodeKey: "approve-high-value",
            tenant: "tenant-b",
            scope: "ord-42",
            summary: "High-value order awaiting executive sign-off.",
            approvalId: "apr-42");

        var runtime = await stateProvider.GetWorkflowRuntimeAsync(table.Key);
        var layout = WorkflowSvgGraphLayout.Compute(table, runtime);
        var byKey = layout.Nodes.ToDictionary(n => n.Key, StringComparer.Ordinal);

        await Assert.That(byKey["validate-and-price"].Rank).IsEqualTo(0);
        await Assert.That(byKey["route-by-value"].Rank).IsEqualTo(1);
        await Assert.That(byKey["approve-high-value"].Rank).IsEqualTo(2);
        await Assert.That(byKey["approve-high-value"].ParkedCount).IsEqualTo(1);
        await Assert.That(byKey["fulfilled"].Rank).IsEqualTo(3);
        await Assert.That(byKey["rejected"].Rank).IsEqualTo(3);

        var svg = WorkflowSvgGraphLayout.RenderSvg(layout);
        await Assert.That(svg).Contains("bf-node-dispatch");
        await Assert.That(svg).Contains("bf-node-branch");
        await Assert.That(svg).Contains("bf-node-approval");
        await Assert.That(svg).Contains("bf-node-end");
        await Assert.That(svg).Contains("bf-cursor-pulse");
        await Assert.That(svg).Contains("WAIT 1");
    }

    [Test]
    public async Task LoopAndSubworkflowGraphBreaksCycleDeterministicallyWithBackEdgeArc()
    {
        var compiled = RequireCompiled(new ServiceDefinition(
            ServiceKey: "loop-suite",
            FormatVersion: 1,
            Pools: [],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("child-check", 1),
                    "suite.child.v1",
                    "child-end",
                    [new NodeDefinition("child-end", NodeKind.End, [])]),
                new WorkflowDefinition(
                    new VersionedKey("refinement-loop", 1),
                    "suite.state.v1",
                    "evaluate-loop",
                    [
                        new NodeDefinition(
                            "evaluate-loop",
                            NodeKind.Loop,
                            [
                                new EdgeDefinition(
                                    EdgeKind.Iterate,
                                    "iterate",
                                    "call-child",
                                    new BindingReference("suite.keep-going", ["suite.state.v1"], PlatformSchemas.Boolean)),
                                new EdgeDefinition(EdgeKind.Exit, "exit", "finished"),
                            ],
                            MaxIterations: 3),
                        new NodeDefinition(
                            "call-child",
                            NodeKind.Subworkflow,
                            [new EdgeDefinition(EdgeKind.Next, "next", "refine-step")],
                            Subworkflow: new SubworkflowDefinition(
                                new VersionedKey("child-check", 1),
                                new BindingReference("suite.child-in", ["suite.state.v1"], "suite.child.v1"),
                                new BindingReference("suite.child-out", ["suite.state.v1", "suite.child.v1"], "suite.state.v1"))),
                        new NodeDefinition(
                            "refine-step",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "evaluate-loop")],
                            Function: new BindingReference("suite.refine", ["suite.state.v1"], "suite.state.v1")),
                        new NodeDefinition("finished", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: []));

        var table = compiled.Transitions.Single(t => t.Key.Name == "refinement-loop");
        var layout = WorkflowSvgGraphLayout.Compute(table);
        var byKey = layout.Nodes.ToDictionary(n => n.Key, StringComparer.Ordinal);

        await Assert.That(byKey["evaluate-loop"].Rank).IsEqualTo(0);
        await Assert.That(byKey["call-child"].Rank).IsEqualTo(1);
        await Assert.That(byKey["refine-step"].Rank).IsEqualTo(2);
        await Assert.That(byKey["finished"].Rank).IsGreaterThan(byKey["evaluate-loop"].Rank);

        var backEdges = layout.Edges.Where(e => e.IsBackEdge).ToArray();
        await Assert.That(backEdges).HasSingleItem();
        await Assert.That(backEdges[0].Source).IsEqualTo("refine-step");
        await Assert.That(backEdges[0].Target).IsEqualTo("evaluate-loop");

        var svg = WorkflowSvgGraphLayout.RenderSvg(layout);
        await Assert.That(svg).Contains("bf-node-loop");
        await Assert.That(svg).Contains("bf-node-subworkflow");
        await Assert.That(svg).Contains("data-back-edge=\"true\"");
        await Assert.That(svg).Contains("bf-edge-back");
        _ = XDocument.Parse(svg);
    }

    private static CompiledService RequireCompiled(ServiceDefinition definition)
    {
        var result = ServiceCompiler.Compile(definition);
        if (!result.IsSuccess || result.Service is null)
        {
            throw new InvalidOperationException(string.Join("\n", result.Diagnostics.Select(d => $"{d.Code}: {d.Message}")));
        }

        return result.Service;
    }
}
