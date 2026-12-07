// =============================================================================
// <copyright file="SagaWorkflowGeneratorTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Abstractions;
using Bifrost.Steps;
using Bifrost.Steps.Declarations;
using Bifrost.Generators.Tests.Fixtures;

namespace Bifrost.Generators.Tests;

/// <summary>
/// Verifies that <see cref="SagaWorkflow{TState}"/> (<c>Flow =&gt; [...]</c>) and <see cref="StepPlan{TState}"/>
/// collection expressions lower at compile time with zero diagnostics into identical saga phases, handlers,
/// commands, events, transitions, context assemblers, and diagrams.
/// </summary>
public sealed class SagaWorkflowGeneratorTests
{
    private static string StepMigrationFixture =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Parity", "StepMigration.cs.txt"));

    [Test]
    public async Task SagaWorkflowProducesIdenticalSagasPhasesHandlersCommandsEventsAndDiagramsAsStepPlan()
    {
        var expected = GeneratedByHint(StepMigrationFixture);
        var actual = GeneratedByHint(SagaMigrationSource);

        foreach (var workflow in new[] { "ClaimReview", "OrderRouting" })
        {
            foreach (var artifact in new[] { "Saga", "Phase", "Handlers", "Commands", "Events", "Transitions", "Diagram" })
            {
                var hintName = workflow + artifact + ".g.cs";
                await Assert.That(actual.Keys).Contains(hintName);
                await Assert.That(actual[hintName]).IsEqualTo(expected[hintName]).Because(hintName);
            }

            await Assert.That(actual.Keys).Contains(workflow + "Extensions.g.cs");
            await Assert.That(actual[$"StepMigration.{workflow}.StepPlan.g.cs"].Contains("Bifrost.Builders", StringComparison.Ordinal)).IsFalse();
            await Assert.That(actual[$"StepMigration.{workflow}.StepPlan.g.cs"].Contains("BifrostStepAnalysis", StringComparison.Ordinal)).IsFalse();
            await Assert.That(actual[workflow + "Extensions.g.cs"]).Contains($"_ = {workflow}.Definition;");
        }
    }

    [Test]
    public async Task SagaWorkflowSupportsConfidenceRoutingAndRetrievalContextWithIdenticalEmission()
    {
        const string sagaSource = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Abstractions;
            using Bifrost.Agents.Abstractions;
            using Bifrost.Agents.Models;
            using Bifrost.Attributes;
            using Bifrost.Steps;
            using Bifrost.Steps.Declarations;

            namespace AgentSagaParity;

            [WorkflowState]
            public sealed partial record TriageState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public string Query { get; init; } = string.Empty;
                public int Severity { get; init; }

                public TriageState ApplyEvent(object workflowEvent) => this;
            }

            public static class TriageQueries
            {
                public static string BuildQuery(TriageState state) => state.Query;

                public static int SelectSeverity(TriageState state) => state.Severity;
            }

            public abstract class TriageStep : IWorkflowStep<TriageState>
            {
                public Task<StepResult<TriageState>> ExecuteAsync(TriageState state, StepContext context, CancellationToken ct) =>
                    Task.FromResult(StepResult<TriageState>.FromState(state));
            }

            public sealed class IntakeTicket : TriageStep;
            public sealed class ClassifyTicket : TriageStep, IContextAwareStep
            {
                public void ReceiveContext(AssembledContext context)
                {
                }
            }

            public sealed class ManualEscalation : TriageStep;
            public sealed class ResolveTicket : TriageStep;
            public sealed class PolicyCollection;

            [Workflow("ticket-triage", Persistence = PersistenceMode.EventSourced)]
            public sealed partial class TicketTriage : SagaWorkflow<TriageState>
            {
                public override StepPlan<TriageState> Flow =>
                [
                    Step<IntakeTicket>(),
                    Step<ClassifyTicket>(
                        confidence: 0.85,
                        onLowConfidence: [Step<ManualEscalation>(), Complete],
                        context:
                        [
                            StateContext(state => state.Query),
                            Retrieve<PolicyCollection>(
                                queryFrom: TriageQueries.BuildQuery,
                                topK: 5,
                                minRelevance: 0.75m,
                                filters:
                                [
                                    Filter("tier", "enterprise"),
                                    Filter("severity", TriageQueries.SelectSeverity),
                                ]),
                            LiteralContext("Escalate ambiguous severity ratings."),
                        ],
                        retryCount: 2,
                        timeout: TimeSpan.FromSeconds(45)),
                    Step<ResolveTicket>(),
                ];
            }
            """;

        const string planSource = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Abstractions;
            using Bifrost.Agents.Abstractions;
            using Bifrost.Agents.Models;
            using Bifrost.Attributes;
            using Bifrost.Steps;
            using Bifrost.Steps.Declarations;

            namespace AgentSagaParity;

            [WorkflowState]
            public sealed partial record TriageState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public string Query { get; init; } = string.Empty;
                public int Severity { get; init; }

                public TriageState ApplyEvent(object workflowEvent) => this;
            }

            public static class TriageQueries
            {
                public static string BuildQuery(TriageState state) => state.Query;

                public static int SelectSeverity(TriageState state) => state.Severity;
            }

            public abstract class TriageStep : IWorkflowStep<TriageState>
            {
                public Task<StepResult<TriageState>> ExecuteAsync(TriageState state, StepContext context, CancellationToken ct) =>
                    Task.FromResult(StepResult<TriageState>.FromState(state));
            }

            public sealed class IntakeTicket : TriageStep;
            public sealed class ClassifyTicket : TriageStep, IContextAwareStep
            {
                public void ReceiveContext(AssembledContext context)
                {
                }
            }

            public sealed class ManualEscalation : TriageStep;
            public sealed class ResolveTicket : TriageStep;
            public sealed class PolicyCollection;

            [Workflow("ticket-triage", Persistence = PersistenceMode.EventSourced)]
            public static partial class TicketTriageWorkflowDefinition
            {
                public static StepPlan<TriageState> Plan =>
                [
                    new RunStep<TriageState, IntakeTicket>(),
                    new RunStep<TriageState, ClassifyTicket>
                    {
                        Options = new()
                        {
                            RequiredConfidence = 0.85,
                            OnLowConfidence = [new RunStep<TriageState, ManualEscalation>(), new Complete<TriageState>()],
                            Context =
                            [
                                new StateContext<TriageState, string> { Selector = state => state.Query },
                                new RetrievalContext<TriageState, PolicyCollection>
                                {
                                    QueryFrom = TriageQueries.BuildQuery,
                                    TopK = 5,
                                    MinRelevance = 0.75m,
                                    Filters =
                                    [
                                        new FixedFilter<TriageState> { Key = "tier", Value = "enterprise" },
                                        new StateFilter<TriageState, int> { Key = "severity", Selector = TriageQueries.SelectSeverity },
                                    ],
                                },
                                new LiteralContext<TriageState> { Text = "Escalate ambiguous severity ratings." },
                            ],
                            Retry = new() { MaxAttempts = 2 },
                            Timeout = TimeSpan.FromSeconds(45),
                        },
                    },
                    new RunStep<TriageState, ResolveTicket>(),
                ];
            }
            """;

        var sagaGenerated = GeneratedByHint(sagaSource);
        var planGenerated = GeneratedByHint(planSource);

        foreach (var artifact in new[] { "Saga", "Phase", "Handlers", "Commands", "Events", "Transitions", "Assemblers", "Diagram" })
        {
            var hintName = "TicketTriage" + artifact + ".g.cs";
            await Assert.That(sagaGenerated.Keys).Contains(hintName);
            await Assert.That(sagaGenerated[hintName]).IsEqualTo(planGenerated[hintName]).Because(hintName);
        }

        await Assert.That(sagaGenerated["TicketTriageSaga.g.cs"]).Contains("0.85");
        await Assert.That(sagaGenerated["TicketTriageSaga.g.cs"]).Contains("StartManualEscalationCommand");
        await Assert.That(sagaGenerated["TicketTriageAssemblers.g.cs"]).Contains("ClassifyTicketContextAssembler");
    }

    [Test]
    public async Task StepPlanCollectionBuilderCompilesDirectlyAtRuntime()
    {
        var workflow = new RuntimeClaimWorkflow();
        var definition = workflow.Flow.Compile("runtime-claim");

        await Assert.That(definition.Name).IsEqualTo("runtime-claim");
        await Assert.That(definition.Steps.Count).IsEqualTo(3);
        await Assert.That(definition.ApprovalPoints.Count).IsEqualTo(1);
    }

    [Test]
    public async Task InvalidSagaWorkflowEntryReportsPlanDiagnosticFailClosed()
    {
        var invalid = SagaMigrationSource.Replace(
            "Step<OpenClaim>(),",
            "Complete,",
            StringComparison.Ordinal);

        var result = GeneratorTestHelper.RunRejectedTopologyWithValidInput(invalid, "BIFPLAN001");
        var diagnostic = result.Diagnostics.Single(d => d.Id == "BIFPLAN001");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        var generated = result.Results.SelectMany(r => r.GeneratedSources).Select(s => s.HintName).ToArray();
        await Assert.That(generated.Contains("ClaimReviewSaga.g.cs")).IsFalse();
        await Assert.That(generated.Contains("OrderRoutingSaga.g.cs")).IsTrue();
    }

    private static Dictionary<string, string> GeneratedByHint(string source) =>
        GeneratorTestHelper.RunGeneratorWithValidInput(source).Results
            .SelectMany(generator => generator.GeneratedSources)
            .ToDictionary(artifact => artifact.HintName, artifact => artifact.SourceText.ToString(), StringComparer.Ordinal);

    private const string SagaMigrationSource = """
        using System;
        using System.Threading;
        using System.Threading.Tasks;

        using Bifrost.Abstractions;
        using Bifrost.Attributes;
        using Bifrost.Definitions;
        using Bifrost.Steps;
        using ForkTrigger = Bifrost.Contracts.Generated.ForkTrigger;
        using Bifrost.Steps.Declarations;

        namespace StepMigration;

        [WorkflowState]
        public sealed record ClaimState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int Amount { get; init; }
        }

        public abstract class ClaimStep : IWorkflowStep<ClaimState>
        {
            public Task<StepResult<ClaimState>> ExecuteAsync(ClaimState state, StepContext context, CancellationToken ct) =>
                Task.FromResult(StepResult<ClaimState>.FromState(state));
        }

        public sealed class OpenClaim : ClaimStep;
        public sealed class DenyClaim : ClaimStep;
        public sealed class PayClaim : ClaimStep;
        public sealed class OfficerApprover;
        public sealed class SupervisorApprover;

        [Workflow("claim-review")]
        public sealed partial class ClaimReview : SagaWorkflow<ClaimState>
        {
            public override StepPlan<ClaimState> Flow =>
            [
                Step<OpenClaim>(),
                Approve<OfficerApprover>(
                    promptFrom: state => $"Review {state.Amount}",
                    timeout: TimeSpan.FromHours(3),
                    options:
                    [
                        Option("pay", "Pay", "Release the payment.", isDefault: true),
                        Option("deny", "Deny", "Close the claim."),
                    ],
                    metadata:
                    [
                        Metadata("region", "west"),
                        MetadataFrom("amount", state => state.Amount),
                    ],
                    onRejected: [Step<DenyClaim>(), Complete],
                    onTimeout: [Approve<SupervisorApprover>(prompt: "Second review")]),
                Step<PayClaim>(),
            ];
        }

        public sealed class AcceptOrder : ClaimStep;
        public sealed class AmendOrder : ClaimStep;
        public sealed class VerifyAmendment : ClaimStep;
        public sealed class SelectOrder : ClaimStep;
        public sealed class RouteLarge : ClaimStep;
        public sealed class RouteSmall : ClaimStep;
        public sealed class RouteDone : ClaimStep;
        public sealed class PackOrder : ClaimStep;
        public sealed class RepackOrder : ClaimStep;
        public sealed class InvoiceOrder : ClaimStep;
        public sealed class ReleaseOrder : ClaimStep;
        public sealed class CancelOrder : ClaimStep;
        public sealed class CloseOrder : ClaimStep;
        public sealed class UndoOrder : ClaimStep;

        [Workflow("order-routing")]
        public sealed partial class OrderRouting : SagaWorkflow<ClaimState>
        {
            public override StepPlan<ClaimState> Flow =>
            [
                Step<AcceptOrder>(
                    compensate: Compensate<UndoOrder>(),
                    retryCount: 3,
                    retryDelay: TimeSpan.FromSeconds(2)),
                Repeat(
                    "amend",
                    4,
                    state => state.Amount > 0,
                    [
                        Step<AmendOrder>(instanceName: "FirstAmend"),
                        Repeat(
                            "verify",
                            2,
                            state => state.Amount > 5,
                            [Step<VerifyAmendment>()]),
                    ]),
                Inline(
                    "AddFees",
                    (state, context, ct) => Task.FromResult(StepResult<ClaimState>.FromState(state with { Amount = state.Amount + 2 }))),
                Step<SelectOrder>(),
                Switch(
                    state => state.Amount,
                    [
                        Case(10, [Step<RouteLarge>(), Complete]),
                        Default<int>([Step<RouteSmall>(), Rejoin]),
                    ]),
                Step<RouteDone>(),
                Parallel<ReleaseOrder>(
                    [
                        [Step<PackOrder>(), OnFailure([Step<RepackOrder>(), Complete])],
                        [Step<InvoiceOrder>()],
                    ],
                    timeout: TimeSpan.FromSeconds(30)),
                OnFailure([Step<CancelOrder>(), Complete]),
                DiagnosticFork(
                    ["AcceptOrder"],
                    [Trigger(ForkTrigger.RatificationFailure, ["provisionalStampEventId"])],
                    "AcceptOrder",
                    1),
                Step<CloseOrder>(),
            ];
        }
        """;

    private sealed record RuntimeClaimState(Guid WorkflowId, int Amount) : IWorkflowState;

    private abstract class RuntimeClaimStep : IWorkflowStep<RuntimeClaimState>
    {
        public Task<StepResult<RuntimeClaimState>> ExecuteAsync(
            RuntimeClaimState state,
            StepContext context,
            CancellationToken cancellationToken) =>
            Task.FromResult(StepResult<RuntimeClaimState>.FromState(state));
    }

    private sealed class RuntimeOpen : RuntimeClaimStep;

    private sealed class RuntimeAudit : RuntimeClaimStep;

    private sealed class RuntimeClose : RuntimeClaimStep;

    private sealed class RuntimeReviewer;

    private sealed class RuntimeClaimWorkflow : SagaWorkflow<RuntimeClaimState>
    {
        public override StepPlan<RuntimeClaimState> Flow =>
        [
            Step<RuntimeOpen>(),
            Approve<RuntimeReviewer>(
                prompt: "Approve runtime claim",
                options: [Option("ok", "OK")]),
            Step<RuntimeAudit>(),
            Step<RuntimeClose>(),
        ];
    }
}
