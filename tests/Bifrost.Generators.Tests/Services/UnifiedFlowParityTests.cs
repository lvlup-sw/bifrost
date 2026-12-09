// =============================================================================
// <copyright file="UnifiedFlowParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text;
using System.Text.Json.Nodes;
using Bifrost.Models;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Generators.Tests.Services;

/// <summary>
/// Verifies byte-for-byte <see cref="CompiledService.PortableJson"/>, <see cref="CompiledService.Digest"/>,
/// role manifest, approval review parity, and live runtime AST fidelity for <see cref="Workflow{TState}"/>.
/// </summary>
public sealed class UnifiedFlowParityTests
{
    private static string Fixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Services", "RouteFixtures", name));

    [Test]
    public async Task ParallelWithoutMergeIsACompilationError()
    {
        const string source = """
            using Bifrost.Services;

            internal sealed class MissingMerge : Workflow<int>
            {
                public override WorkflowPlan<int> Flow =>
                [
                    Parallel("fork", "join", [[Step("left", Copy)], [Step("right", Copy)]]),
                    Finish("done"),
                ];

                private static int Copy(int state) => state;
            }
            """;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            () => Task.FromResult(RunForRole("Coordinator", source)));
        await Assert.That(error!.Message).Contains("CS7036");
        await Assert.That(error.Message).Contains("merge");
    }

    [Test]
    [Arguments("Coordinator", false)]
    [Arguments("Dispatcher", false)]
    [Arguments("Worker", false)]
    [Arguments("Coordinator", true)]
    [Arguments("Dispatcher", true)]
    [Arguments("Worker", true)]
    public async Task RepairFindingUnifiedFlowMatchesCanonicalRoutesAndJsonFixturesByteForByte(string role, bool emit)
    {
        var unifiedSource = BuildUnifiedAssuranceSource(emit, includeReview: false);
        var routesSource = BuildRoutesAssuranceSource(emit, includeReview: false);
        var goldenJson = Fixture(emit ? "emitting.service.json" : "assurance.service.json");

        var unified = RunForRole(role, unifiedSource);
        var routes = RunForRole(role, routesSource);
        var imported = RunForRole(role, string.Empty, new TestFile("assurance.service.json", goldenJson));

        await Assert.That(unified.Diagnostics).IsEmpty();
        await Assert.That(routes.Diagnostics).IsEmpty();
        await Assert.That(imported.Diagnostics).IsEmpty();

        var goldenCompiled = ServiceCompiler.CompileJson(goldenJson).Service!;
        var routesCompiled = ServiceCompiler.CompileJson(PortableJson(routes)).Service!;
        var unifiedCompiled = ServiceCompiler.CompileJson(PortableJson(unified)).Service!;

        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(routesCompiled.PortableJson);
        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(goldenCompiled.PortableJson);
        await Assert.That(unifiedCompiled.Digest).IsEqualTo(routesCompiled.Digest);
        await Assert.That(unifiedCompiled.Digest).IsEqualTo(goldenCompiled.Digest);
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(routes));
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(imported));
        await Assert.That(AllArtifacts(unified)).IsEqualTo(AllArtifacts(routes));
    }

    [Test]
    public async Task RepairFindingUnifiedFlowPreservesApprovalReviewContracts()
    {
        var unifiedSource = BuildUnifiedAssuranceSource(emit: true, includeReview: true);
        var routesSource = BuildRoutesAssuranceSource(emit: true, includeReview: true);

        var unifiedResult = GenerateWithOutput("Coordinator", unifiedSource, out var unifiedCompilation);
        var routesResult = GenerateWithOutput("Coordinator", routesSource, out var routesCompilation);

        await Assert.That(unifiedResult.Diagnostics).IsEmpty();
        await Assert.That(routesResult.Diagnostics).IsEmpty();
        await Assert.That(PortableJson(unifiedResult)).IsEqualTo(PortableJson(routesResult));
        await Assert.That(RoleArtifact(unifiedResult)).IsEqualTo(RoleArtifact(routesResult));

        var unifiedReviews = LoadCatalogReviews(unifiedCompilation, "Assurance");
        var routesReviews = LoadCatalogReviews(routesCompilation, "Assurance");

        await Assert.That(unifiedReviews.Length).IsEqualTo(1);
        var review = unifiedReviews.Single();
        var expected = routesReviews.Single();
        await Assert.That(review.ServiceKey).IsEqualTo(expected.ServiceKey);
        await Assert.That(review.Workflow).IsEqualTo(expected.Workflow);
        await Assert.That(review.Node).IsEqualTo("approve-patch");
        await Assert.That(review.RequiredGrant).IsEqualTo("assurance.repair.apply");
        await Assert.That(review.ApproverId).IsEqualTo("engineer");
        await Assert.That(review.Prompt).IsEqualTo("Review the change.");
        await Assert.That(review.Options.SequenceEqual(expected.Options)).IsTrue();
        await Assert.That(review.DecisionFor("ship")).IsEqualTo(ApprovalDecision.Approved);
        await Assert.That(review.DecisionFor("hold")).IsEqualTo(ApprovalDecision.Rejected);
    }

    // The published route fixture predates required flow merges. Certify the same graph with an explicit merge.
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task OrderExportUnifiedFlowMatchesCanonicalRoutesAndJsonFixturesByteForByte(string role)
    {
        var unified = RunForRole(role, UnifiedOrderExportSource);
        var routes = RunForRole(role, Fixture("OrderExportRoutes.cs.txt")
            .Replace("public Join MetadataReady { get; } = new();",
                "public Join<ExportState> MetadataReady { get; } = new() { Merge = ExportFlow.MergeMetadata };",
                StringComparison.Ordinal)
            .Replace("internal static class ExportFlow\n{", "internal static class ExportFlow\n{\n" + MetadataMerge,
                StringComparison.Ordinal));

        var graph = JsonNode.Parse(Fixture("order-export.service.json"))!;
        var workflow = graph["workflows"]!.AsArray().Single(entry => entry!["key"]!["name"]!.GetValue<string>() == "prepare-export")!;
        var join = workflow["nodes"]!.AsArray().Single(node => node!["key"]!.GetValue<string>() == "metadata-ready")!;
        join["function"] = JsonNode.Parse("""
            {"id":"orders.export.merge-metadata","inputSchemas":["orders.state.v1","bifrost.join-arms.v1"],"outputSchema":"orders.state.v1"}
            """);
        var goldenJson = graph.ToJsonString();
        var imported = RunForRole(role, string.Empty, new TestFile("order-export.service.json", goldenJson));

        await Assert.That(unified.Diagnostics).IsEmpty();
        await Assert.That(routes.Diagnostics).IsEmpty();
        await Assert.That(imported.Diagnostics).IsEmpty();

        var goldenCompiled = ServiceCompiler.CompileJson(goldenJson).Service!;
        var routesCompiled = ServiceCompiler.CompileJson(PortableJson(routes)).Service!;
        var unifiedCompiled = ServiceCompiler.CompileJson(PortableJson(unified)).Service!;

        await Assert.That(unifiedCompiled.Digest).IsEqualTo(routesCompiled.Digest);
        await Assert.That(unifiedCompiled.Digest).IsEqualTo(goldenCompiled.Digest);
        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(routesCompiled.PortableJson);
        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(goldenCompiled.PortableJson);
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(routes));
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(imported));
        await Assert.That(AllArtifacts(unified)).IsEqualTo(AllArtifacts(routes));
    }

    [Test]
    public async Task BareCollectionParallelArmsSharedPoliciesJoinPoliciesAndRejectionBranchesLowerCleanly()
    {
        const string source = """
            using System;
            using System.Collections.Immutable;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            [Service("policy-flow")]
            [IncludesWorkflow<CountWorkflow>]
            internal static partial class PolicyCatalog
            {
                public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };
                public static Pool Counts { get; } = new("counts");
                public static Job<int, int> Count { get; } = new("count", 1)
                {
                    InputSchema = "count.v1",
                    ResultSchema = "count.v1",
                    Pool = Counts,
                    HandlerKey = "count.handle",
                };
                public static VisitPolicy<int> StandardDispatchPolicy { get; } = new(
                    Retry: new(3, TimeSpan.FromSeconds(4)),
                    Timeout: TimeSpan.FromMinutes(2),
                    Context: "count.context",
                    Diagnostic: "count.diagnostic");
            }

            [Workflow("process", 1, "count.v1")]
            internal sealed class CountWorkflow : Workflow<int>
            {
                private WorkflowTerminalTarget<int> FailedEnd { get; } = Finish("failed-end");

                private static VisitPolicy<int> JoinVisitPolicy { get; } = new()
                {
                    Timeout = TimeSpan.FromSeconds(15),
                    Diagnostic = "join.diagnostic",
                };

                public override WorkflowPlan<int> Flow =>
                [
                    Parallel(
                        "fork",
                        "join",
                        [
                            [Step("right", PolicyBindings.Copy)],
                            [Step("left", PolicyBindings.Copy)],
                        ],
                        merge: PolicyBindings.Merge,
                        joinPolicy: JoinVisitPolicy),
                    Approve(
                        "gate",
                        "count.approve",
                        timeout: TimeSpan.FromMinutes(10),
                        onRejectedOrTimedOut:
                        [
                            Step("audit-rejection", PolicyBindings.Copy),
                            FailedEnd,
                        ]),
                    Dispatch(
                        "dispatch",
                        PolicyCatalog.Count,
                        PolicyBindings.Request,
                        PolicyBindings.StringOperationKey,
                        PolicyBindings.Deadline,
                        PolicyBindings.Add,
                        onFailure: PolicyBindings.Fail,
                        ifFailed: FailedEnd,
                        policy: PolicyCatalog.StandardDispatchPolicy),
                    Finish("done"),
                ];
            }

            internal static class PolicyBindings
            {
                [Binding("count.copy")]
                public static int Copy(int state) => state;

                [Binding("count.merge")]
                public static int Merge(int forkState, ImmutableArray<JoinedWorkflowArm<int>> arms) => forkState + arms.Length;

                [Binding("count.request")]
                public static int Request(int state) => state;

                [Binding("count.operation")]
                public static string StringOperationKey(int state) => "op-" + state;

                [Binding("count.deadline")]
                public static DateTimeOffset Deadline(int state) => DateTimeOffset.UnixEpoch;

                [Binding("count.add")]
                public static int Add(int state, int delta) => state + delta;

                [Binding("count.fail")]
                public static int Fail(int state, DispatchFailure failure) => state;
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics).IsEmpty();
        var compiled = ServiceCompiler.CompileJson(PortableJson(result)).Service!;
        var flow = compiled.Transitions.Single(t => t.Key.Name == "process");
        await Assert.That(flow.Entry).IsEqualTo("fork");
        await Assert.That(flow.Nodes["fork"].Edges.Select(e => e.Label)).IsEquivalentTo(["right", "left"]);
        await Assert.That(flow.Nodes["dispatch"].Dispatch!.Operation!.Id).IsEqualTo("count.operation");
        await Assert.That(flow.Nodes["dispatch"].Timeout).IsEqualTo(TimeSpan.FromMinutes(2));
        await Assert.That(flow.Nodes["dispatch"].Context).IsEqualTo("count.context");
        await Assert.That(flow.Nodes["dispatch"].Diagnostic).IsEqualTo("count.diagnostic");
        await Assert.That(flow.FindEdge("dispatch", EdgeKind.Failure)!.Target).IsEqualTo("failed-end");
        await Assert.That(flow.FindEdge("gate", EdgeKind.Rejected)!.Target).IsEqualTo("audit-rejection");
        await Assert.That(flow.FindEdge("audit-rejection", EdgeKind.Next)!.Target).IsEqualTo("failed-end");
        await Assert.That(flow.Nodes["join"].Function!.Id).IsEqualTo("count.merge");
        await Assert.That(flow.Nodes["join"].Timeout).IsEqualTo(TimeSpan.FromSeconds(15));
        await Assert.That(flow.Nodes["join"].Diagnostic).IsEqualTo("join.diagnostic");
    }

    [Test]
    public async Task MissingWorkflowAttributeOnWorkflowReportsDeclarationDiagnostic()
    {
        var invalid = BuildUnifiedAssuranceSource(emit: false, includeReview: false)
            .Replace(
                "[Workflow(\"review-generation\", 1, \"assurance.evaluation.v1\")]",
                string.Empty,
                StringComparison.Ordinal);

        var result = RunForRole("Worker", invalid);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF002")).IsTrue();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task ServiceWorkflowFlowRetainsFullTypedRuntimeAstWithoutCompilation()
    {
        var workflow = new RuntimeAstParentWorkflow();
        var plan = workflow.Flow;

        await Assert.That(plan.Count).IsEqualTo(6);

        var parallel = (WorkflowParallelItem<int>)plan[0];
        await Assert.That(parallel.Key).IsEqualTo("fork");
        await Assert.That(parallel.JoinKey).IsEqualTo("join");
        await Assert.That(parallel.Arms.Length).IsEqualTo(2);
        await Assert.That(parallel.Arms[0].Label).IsNull();
        await Assert.That(((WorkflowStepItem<int>)parallel.Arms[0].Flow[0]).Key).IsEqualTo("arm-a");
        await Assert.That(parallel.Arms[1].Label).IsEqualTo("custom-b");
        await Assert.That(parallel.JoinPolicy!.Timeout).IsEqualTo(TimeSpan.FromSeconds(20));

        var call = (WorkflowCallItem<int, int, RuntimeAstChildWorkflow>)plan[1];
        await Assert.That(call.WorkflowType).IsEqualTo(typeof(RuntimeAstChildWorkflow));
        await Assert.That(call.Input(4)).IsEqualTo(5);
        await Assert.That(call.OnCompleted(4, 10)).IsEqualTo(14);

        var loop = (WorkflowRepeatItem<int>)plan[2];
        await Assert.That(loop.MaxIterations).IsEqualTo(3);
        await Assert.That(loop.Condition(2)).IsTrue();
        await Assert.That(loop.Body.Count).IsEqualTo(1);

        var sw = (WorkflowSwitchItem<int>)plan[3];
        await Assert.That(sw.Cases.Length).IsEqualTo(1);
        await Assert.That(sw.Cases[0].Label).IsEqualTo("positive");
        await Assert.That(sw.Cases[0].Guard(1)).IsTrue();
        await Assert.That(sw.Otherwise!.Count).IsEqualTo(1);

        var approval = (WorkflowApprovalItem<int>)plan[4];
        await Assert.That(approval.Grant).IsEqualTo("orders.approve");
        await Assert.That(approval.Timeout).IsEqualTo(TimeSpan.FromHours(2));
        await Assert.That(approval.OnRejectedOrTimedOut!.Count).IsEqualTo(1);

        var terminal = (WorkflowTerminalTarget<int>)plan[5];
        await Assert.That(terminal.Key).IsEqualTo("emitted");
        await Assert.That(terminal.MessageSchema).IsEqualTo("orders.done.v1");
        await Assert.That(terminal.MessageVersion).IsEqualTo(1);
    }

    private static string BuildUnifiedAssuranceSource(bool emit, bool includeReview)
    {
        var reviewArg = includeReview
            ? """
            ,
                        review: new ApprovalReview<RepairFinding>("engineer")
                        {
                            Prompt = "Review the change.",
                            Options =
                            [
                                new("ship", "Ship", "Publish it", Bifrost.Models.ApprovalDecision.Approved),
                                new("hold", "Hold", "Request changes", Bifrost.Models.ApprovalDecision.Rejected),
                            ],
                        }
            """
            : string.Empty;

        var assessedTerminal = emit
            ? "Emit(\"done\", AssuranceContracts.ReviewAssessed, EmitAssessed.Project)"
            : "Finish(\"done\")";
        var closedTerminal = emit
            ? "Emit(\"closed-without-change\", AssuranceContracts.RepairClosed, EmitClosed.Project)"
            : "Finish(\"closed-without-change\")";
        var authorizedTerminal = emit
            ? "Emit(\"publication-authorized\", AssuranceContracts.PatchAuthorized, EmitAuthorized.Project)"
            : "Finish(\"publication-authorized\")";
        var roleContracts = emit
            ? """
                public static ServiceOptions Options { get; } = new()
                {
                    RoleContracts =
                    [
                        new(ServiceRole.Coordinator, 2, ["bifrost.terminal-emission.postgresql.v1"]),
                    ],
                };
            """
            : string.Empty;
        var contractHelpers = emit
            ? """
            internal static class AssuranceContracts
            {
                public static MessageContract<string> ReviewAssessed { get; } = new("assurance.review-assessed.v1", 1);
                public static MessageContract<string> PatchAuthorized { get; } = new("assurance.patch-authorized.v1", 1);
                public static MessageContract<string> RepairClosed { get; } = new("assurance.repair-closed.v1", 1);
            }

            internal static class EmitAssessed
            {
                [Bifrost.Services.Routes.Binding("assurance.emit-review-assessed")]
                public static string Project(ReviewState state, CompletionReceipt receipt) => receipt.End;
            }

            internal static class EmitAuthorized
            {
                [Bifrost.Services.Routes.Binding("assurance.emit-patch-authorized")]
                public static string Project(RepairState state, CompletionReceipt receipt) => receipt.End;
            }

            internal static class EmitClosed
            {
                [Bifrost.Services.Routes.Binding("assurance.emit-repair-closed")]
                public static string Project(RepairState state, CompletionReceipt receipt) => receipt.End;
            }
            """
            : string.Empty;

        return $$"""
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            [Service("pr-assurance")]
            [IncludesWorkflow<ReviewGeneration>]
            [IncludesWorkflow<RepairFinding>]
            internal static partial class Assurance
            {
            {{roleContracts}}
                public static Pool Reviews { get; } = new("reviews")
                {
                    PerTenantConcurrency = 1,
                    PendingCapacity = new() { Default = 16, Minimum = 1, Maximum = 64 },
                };

                public static Pool Repairs { get; } = new("repairs")
                {
                    PerTenantConcurrency = 1,
                    PendingCapacity = new() { Default = 8, Minimum = 1, Maximum = 32 },
                };

                public static Job<ReviewRequest, Report> Review { get; } =
                    new("static-review", 1)
                    { InputSchema = "assurance.review-request.v1", ResultSchema = "assurance.evidence-artifact.v1", Pool = Reviews, HandlerKey = "assurance.static-review", Recovery = JobRecovery.Idempotent };

                public static Job<RepairRequest, Patch> Repair { get; } =
                    new("prepare-patch", 1)
                    { InputSchema = "assurance.repair-request.v1", ResultSchema = "assurance.patch.v1", Pool = Repairs, HandlerKey = "assurance.repair.run" };
            }

            [Workflow("review-generation", 1, "assurance.evaluation.v1")]
            internal sealed class ReviewGeneration : Workflow<ReviewState>
            {
                public override WorkflowPlan<ReviewState> Flow =>
                [
                    Dispatch(
                        "review",
                        Assurance.Review,
                        Bindings.ReviewRequest,
                        Bindings.ReviewKey,
                        Bindings.ReviewDeadline,
                        Bindings.AttachReport),
                    {{assessedTerminal}},
                ];
            }

            [Workflow("repair-finding", 1, "assurance.repair-state.v1")]
            internal sealed class RepairFinding : Workflow<RepairState>
            {
                private WorkflowTerminalTarget<RepairState> Closed { get; } = {{closedTerminal}};

                public override WorkflowPlan<RepairState> Flow =>
                [
                    Approve(
                        "authorize-repair",
                        "assurance.repair.spend",
                        TimeSpan.FromHours(24),
                        onRejectedOrTimedOut: Closed),
                    Dispatch(
                        "prepare-patch",
                        Assurance.Repair,
                        Bindings.RepairRequest,
                        Bindings.RepairKey,
                        Bindings.RepairDeadline,
                        Bindings.AttachPatch),
                    Approve(
                        "approve-patch",
                        "assurance.repair.apply",
                        TimeSpan.FromHours(24),
                        onRejectedOrTimedOut: Closed{{reviewArg}}),
                    {{authorizedTerminal}},
                ];
            }

            {{Fixture("AssuranceBindings.cs.txt")}}
            {{contractHelpers}}
            """;
    }

    private static string BuildRoutesAssuranceSource(bool emit, bool includeReview)
    {
        var source = Fixture("AssuranceRoutes.cs.txt") + "\n" + Fixture("AssuranceBindings.cs.txt");
        if (includeReview)
        {
            const string grant = "RequiredGrant = \"assurance.repair.apply\",";
            const string reviewInit = """
                Review = new ApprovalReview<RepairFinding>("engineer")
                {
                    Prompt = "Review the change.",
                    Options =
                    [
                        new("ship", "Ship", "Publish it", Bifrost.Models.ApprovalDecision.Approved),
                        new("hold", "Hold", "Request changes", Bifrost.Models.ApprovalDecision.Rejected),
                    ],
                },
                """;
            source = source.Replace(grant, grant + "\n" + reviewInit, StringComparison.Ordinal);
        }

        if (!emit)
        {
            return source;
        }

        source = source.Replace(
            "public static Pool Reviews",
            """
            public static ServiceOptions Options { get; } = new()
            {
                RoleContracts =
                [
                    new(ServiceRole.Coordinator, 2, ["bifrost.terminal-emission.postgresql.v1"]),
                ],
            };
            public static Pool Reviews
            """,
            StringComparison.Ordinal);

        foreach (var (state, property, contract) in new[]
        {
            ("ReviewState", "Assessed", "review-assessed"),
            ("RepairState", "Authorized", "patch-authorized"),
            ("RepairState", "Closed", "repair-closed"),
        })
        {
            var schema = $"\"assurance.{contract}.v1\"";
            var binding = $"\"assurance.emit-{contract}\"";
            source = source.Replace(
                $"End<{state}> {property} {{ get; }} = new();",
                $"End<{state}, string> {property} {{ get; }} = new({schema}, 1) {{ Emit = Emit{property}.Project }};",
                StringComparison.Ordinal);
            source += $"\ninternal static class Emit{property} {{ [Bifrost.Services.Routes.Binding({binding})] " +
                $"public static string Project({state} state, CompletionReceipt receipt) => receipt.End; }}";
        }

        return source;
    }

    private const string MetadataMerge = """
        [Binding("orders.export.merge-metadata")]
        public static ExportState MergeMetadata(
            ExportState state,
            System.Collections.Immutable.ImmutableArray<Bifrost.Services.JoinedWorkflowArm<ExportState>> arms) => state;
        """;

    private static readonly string UnifiedOrderExportSource = $$$"""
        using System;
        using System.Globalization;
        using Bifrost.Contracts;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace OrderExport.Design;

        [Service("order-export")]
        [IncludesWorkflow<PrepareExport>]
        [IncludesWorkflow<GroupOrders>]
        internal static partial class Orders
        {
            public static Pool Exports { get; } = new("exports")
            {
                PerTenantConcurrency = 2,
                PendingCapacity = new() { Default = 64, Minimum = 1, Maximum = 256 },
            };

            public static Job<ExportOrders, ArtifactRefV1> Export { get; } =
                new("export-orders", 1)
                {
                    InputSchema = "orders.request.v1",
                    ResultSchema = "orders.file.v1",
                    Pool = Exports,
                    HandlerKey = "orders.export.write",
                    Recovery = JobRecovery.Idempotent,
                };

            public static Job<ExportOrders, ArtifactRefV1> Preview { get; } =
                new("preview-orders", 1)
                {
                    InputSchema = "orders.request.v1",
                    ResultSchema = "orders.preview.v1",
                    Pool = Exports,
                    HandlerKey = "orders.export.preview",
                };

            public static Schedule<ExportOrders> Overnight { get; } = new("overnight", generation: 3)
            {
                Job = Export,
                Cadence = CadenceDefinition.CronExpression("30 2 * * *"),
                TimeZone = "America/Los_Angeles",
                Missed = MissedOccurrencePolicy.Replay,
                ReplayLimit = 2,
                Input = ExportFlow.FromOccurrence,
            };
        }

        [Workflow("prepare-export", 2, "orders.state.v1")]
        internal sealed class PrepareExport : Workflow<ExportState>
        {
            private WorkflowTerminalTarget<ExportState> Closed { get; } = Finish("closed");

            public override WorkflowPlan<ExportState> Flow =>
            [
                Parallel(
                    "load-metadata",
                    "metadata-ready",
                    [
                        [Step("load-window", ExportFlow.LoadWindow)],
                        [Step("load-columns", ExportFlow.LoadColumns)],
                    ],
                    ExportFlow.MergeMetadata),
                Call<GroupingState, GroupOrders>("group-orders", ExportFlow.StartGrouping, ExportFlow.FinishGrouping),
                RepeatWhile("page-orders", 5, ExportFlow.HasMorePages, [
                    Step("consume-page", ExportFlow.ConsumePage),
                ]),
                Switch(
                    "preview-policy",
                    [
                        When("preview", ExportFlow.NeedsPreview, [
                            Dispatch(
                                "preview",
                                Orders.Preview,
                                ExportFlow.Request,
                                ExportFlow.PreviewOperation,
                                ExportFlow.Deadline,
                                ExportFlow.AttachPreview,
                                policy: new(Compensation: new("release-preview", ExportFlow.ReleasePreview))),
                            Approve("preview-approval", "orders.export.approve", onRejectedOrTimedOut: Closed),
                        ]),
                    ]),
                Dispatch(
                    "write",
                    Orders.Export,
                    ExportFlow.Request,
                    ExportFlow.ExportOperation,
                    ExportFlow.Deadline,
                    ExportFlow.AttachFile),
                Closed,
            ];
        }

        [Workflow("group-orders", 1, "orders.grouping-state.v1")]
        internal sealed class GroupOrders : Workflow<GroupingState>
        {
            public override WorkflowPlan<GroupingState> Flow =>
            [
                Finish("grouping-done"),
            ];
        }

        internal sealed record ExportOrders(string Batch);
        internal sealed record GroupingState(string Batch);
        internal sealed record ExportState(
            ExportOrders Request,
            DateTimeOffset Deadline,
            int Pages,
            bool PreviewRequested,
            ArtifactRefV1? Preview = null,
            ArtifactRefV1? File = null);

        internal static class ExportFlow
        {
            {{{MetadataMerge}}}

            [Binding("orders.export.load-window")]
            public static ExportState LoadWindow(ExportState state) => state;

            [Binding("orders.export.load-columns")]
            public static ExportState LoadColumns(ExportState state) => state;

            [Binding("orders.export.start-group")]
            public static GroupingState StartGrouping(ExportState state) => new(state.Request.Batch);

            [Binding("orders.export.finish-group")]
            public static ExportState FinishGrouping(ExportState state, GroupingState grouping) =>
                state with { Request = new ExportOrders(grouping.Batch) };

            [Binding("orders.export.more-pages")]
            public static bool HasMorePages(ExportState state) => state.Pages > 0;

            [Binding("orders.export.consume-page")]
            public static ExportState ConsumePage(ExportState state) => state with { Pages = state.Pages - 1 };

            [Binding("orders.export.preview-required")]
            public static bool NeedsPreview(ExportState state) => state.PreviewRequested;

            [Binding("orders.export.request")]
            public static ExportOrders Request(ExportState state) => state.Request;

            [Binding("orders.export.preview-operation")]
            public static OperationKey PreviewOperation(ExportState state) => new("preview:" + state.Request.Batch);

            [Binding("orders.export.write-operation")]
            public static OperationKey ExportOperation(ExportState state) => new("export:" + state.Request.Batch);

            [Binding("orders.export.deadline")]
            public static DateTimeOffset Deadline(ExportState state) => state.Deadline;

            [Binding("orders.export.attach-preview")]
            public static ExportState AttachPreview(ExportState state, ArtifactRefV1 artifact) =>
                state with { Preview = artifact };

            [Binding("orders.export.attach-file")]
            public static ExportState AttachFile(ExportState state, ArtifactRefV1 artifact) =>
                state with { File = artifact };

            [Binding("orders.export.release-preview")]
            public static ExportState ReleasePreview(ExportState state, CompensationContext context) =>
                state with { Preview = null };

            [Binding("orders.export.scheduled-request")]
            public static ExportOrders FromOccurrence(ScheduleOccurrence occurrence) =>
                new(occurrence.OccursAt.ToUniversalTime().ToString("yyyyMMddHHmm", CultureInfo.InvariantCulture));
        }
        """;

    private sealed class RuntimeAstChildWorkflow : Workflow<int>
    {
        public override WorkflowPlan<int> Flow => [Finish("child-done")];
    }

    private sealed class RuntimeAstParentWorkflow : Workflow<int>
    {
        private static MessageContract<string> DoneContract { get; } = new("orders.done.v1", 1);

        private WorkflowTerminalTarget<int> Rejected { get; } = Finish("rejected");

        public override WorkflowPlan<int> Flow =>
        [
            Parallel(
                "fork",
                "join",
                [
                    [Step("arm-a", static s => s + 1)],
                    Arm("custom-b", [Step("arm-b", static s => s + 2)]),
                ],
                merge: static (state, _) => state,
                joinPolicy: new(Timeout: TimeSpan.FromSeconds(20))),
            Call<int, RuntimeAstChildWorkflow>(
                "call-child",
                static s => s + 1,
                static (parent, child) => parent + child),
            RepeatWhile(
                "loop",
                3,
                static s => s > 0,
                [Step("decrement", static s => s - 1)]),
            Switch(
                "branch",
                [When("positive", static s => s > 0, [Step("boost", static s => s * 2)])],
                otherwise: [Step("zero", static s => s)]),
            Approve(
                "approve",
                "orders.approve",
                timeout: TimeSpan.FromHours(2),
                onRejectedOrTimedOut: Rejected),
            Emit("emitted", DoneContract, static (state, receipt) => $"{receipt.End}:{state}"),
        ];
    }

    private static ImmutableArray<ApprovalReviewContract> LoadCatalogReviews(
        Compilation compilation,
        string catalogName)
    {
        using var binary = new MemoryStream();
        var emitted = compilation.Emit(binary);
        if (!emitted.Success)
        {
            throw new InvalidOperationException(string.Join("\n", emitted.Diagnostics));
        }

        var assembly = System.Reflection.Assembly.Load(binary.ToArray());
        var catalog = assembly.GetType(catalogName, throwOnError: true)!;
        return (ImmutableArray<ApprovalReviewContract>)catalog.GetProperty("ApprovalReviews")!.GetValue(null)!;
    }

    private static string RoleArtifact(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("BifrostService_", StringComparison.Ordinal)).ToString();

    private static string AllArtifacts(GeneratorDriverRunResult result) =>
        string.Join("\n", result.GeneratedTrees.OrderBy(tree => tree.FilePath, StringComparer.Ordinal).Select(tree => tree.ToString()));

    private static string PortableJson(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("BifrostHandles_", StringComparison.Ordinal))
            .GetRoot().DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Single(call => call.Expression.ToString().EndsWith(".CompileJson", StringComparison.Ordinal))
            .ArgumentList.Arguments.First().Expression.GetFirstToken().ValueText;

    private static GeneratorDriverRunResult RunForRole(string role, string source, params AdditionalText[] additionalFiles) =>
        GenerateWithOutput(role, source, out _, additionalFiles);

    private static GeneratorDriverRunResult GenerateWithOutput(
        string role,
        string source,
        out Compilation output,
        params AdditionalText[] additionalFiles)
    {
        var parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var files = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Append(typeof(ServiceDefinition).Assembly.Location)
            .Distinct(StringComparer.Ordinal);
        var syntaxTrees = string.IsNullOrEmpty(source)
            ? Array.Empty<SyntaxTree>()
            : [CSharpSyntaxTree.ParseText(source, parse, "AuthoredService.cs")];
        var compilation = CSharpCompilation.Create(
            "Bifrost.UnifiedFlowFixture",
            syntaxTrees,
            files.Select(path => MetadataReference.CreateFromFile(path)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        var driver = CSharpGeneratorDriver.Create(
            [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalFiles,
            parse,
            new RoleOptions(role));
        var result = driver.RunGeneratorsAndUpdateCompilation(compilation, out output, out var diagnostics)
            .GetRunResult();
        if (diagnostics.IsEmpty)
        {
            var errors = output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
            if (errors.Length > 0)
            {
                throw new InvalidOperationException(string.Join("\n", errors.Select(e => e.ToString())));
            }
        }

        return result;
    }

    private sealed class TestFile(string path, string content) : AdditionalText
    {
        public override string Path => path;

        public override SourceText GetText(CancellationToken cancellationToken = default) =>
            SourceText.From(content, Encoding.UTF8);
    }

    private sealed class RoleOptions(string role) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new Options(role);

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => new Options(null);

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => new Options(null);

        private sealed class Options(string? selectedRole) : AnalyzerConfigOptions
        {
            public override bool TryGetValue(string key, out string value)
            {
                var match = selectedRole is not null && key == "build_property.BifrostServiceRole";
                value = match ? selectedRole! : string.Empty;
                return match;
            }
        }
    }
}
