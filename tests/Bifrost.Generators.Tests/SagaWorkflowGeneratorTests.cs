// =============================================================================
// <copyright file="SagaWorkflowGeneratorTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Abstractions;
using Bifrost.Generators.Tests.Fixtures;
using Bifrost.Services;
using Bifrost.Steps;
using Bifrost.Steps.Declarations;
using Bifrost.Workflows;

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
    [Arguments("@event")]
    [Arguments("services")]
    public async Task InstanceSelectorAndEscapedDeclarationCompile(string declarationName)
    {
        var source = SagaMigrationSource
            .Replace("partial class ClaimReview", $"partial class {declarationName}", StringComparison.Ordinal)
            .Replace("public override StepPlan<ClaimState> Flow", "private string BuildPrompt(ClaimState state) => state.Amount.ToString();\n    public override StepPlan<ClaimState> Flow", StringComparison.Ordinal)
            .Replace("promptFrom: state => $\"Review {state.Amount}\"", "promptFrom: BuildPrompt", StringComparison.Ordinal);

        var generated = GeneratedByHint(source);
        await Assert.That(generated["ClaimReviewExtensions.g.cs"]).Contains($"global::StepMigration.{declarationName}.Definition");
    }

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
            await Assert.That(actual[workflow + "Extensions.g.cs"]).Contains($"_ = global::StepMigration.{workflow}.Definition;");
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
            using Bifrost.Workflows;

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

        var zeroByDefault = GeneratedByHint(sagaSource.Replace("minRelevance: 0.75m", "minRelevance: default(decimal)", StringComparison.Ordinal));
        var zeroByLiteral = GeneratedByHint(sagaSource.Replace("minRelevance: 0.75m", "minRelevance: 0m", StringComparison.Ordinal));
        await Assert.That(zeroByDefault["TicketTriageAssemblers.g.cs"]).IsEqualTo(zeroByLiteral["TicketTriageAssemblers.g.cs"]);
    }

    [Test]
    public async Task StepPlanCollectionBuilderImplementsReadOnlyListAndCompilesDirectlyAtRuntime()
    {
        var workflow = new RuntimeClaimWorkflow();
        var plan = workflow.Flow;

        await Assert.That(plan.Count).IsEqualTo(4);
        await Assert.That(plan[0]).IsTypeOf<RunStep<RuntimeClaimState, RuntimeOpen>>();
        await Assert.That(plan[1]).IsTypeOf<StepReview<RuntimeClaimState, RuntimeReviewer>>();

        var definition = plan.Compile("runtime-claim");
        await Assert.That(definition.Name).IsEqualTo("runtime-claim");
        await Assert.That(definition.Steps.Count).IsEqualTo(3);
        await Assert.That(definition.ApprovalPoints.Count).IsEqualTo(1);
    }

    [Test]
    public async Task RepeatWhileAndRepeatUntilEvaluateExpectedRuntimeLoopExitPolarity()
    {
        var workflow = new RuntimeLoopPolarityWorkflow();
        var definition = workflow.Flow.Compile("polarity-check");

        await Assert.That(definition.Loops.Count).IsEqualTo(2);

        // RepeatWhile("drain", ..., state => state.Amount > 0, ...):
        // WorkflowConditionRegistry stores exit condition: false while Amount > 0, true once Amount <= 0.
        await Assert.That(WorkflowConditionRegistry.Evaluate("polarity-check-drain", new RuntimeClaimState(Guid.Empty, 5))).IsFalse();
        await Assert.That(WorkflowConditionRegistry.Evaluate("polarity-check-drain", new RuntimeClaimState(Guid.Empty, 0))).IsTrue();

        // RepeatUntil("settle", ..., state => state.Amount >= 10, ...):
        // Exits when Amount >= 10.
        await Assert.That(WorkflowConditionRegistry.Evaluate("polarity-check-settle", new RuntimeClaimState(Guid.Empty, 5))).IsFalse();
        await Assert.That(WorkflowConditionRegistry.Evaluate("polarity-check-settle", new RuntimeClaimState(Guid.Empty, 10))).IsTrue();
    }

    [Test]
    public async Task StepAndParallelMergeBaseOptionsWithInlineOverridesAtCompileTimeAndRuntime()
    {
        var runtime = new RuntimeMergedOptionsWorkflow().Flow.Compile("merged-options");
        var auditStep = runtime.Steps.Single(s => s.StepName == nameof(RuntimeAudit));
        await Assert.That(auditStep.Configuration!.Retry!.MaxAttempts).IsEqualTo(4);
        await Assert.That(auditStep.Configuration.Retry.InitialDelay).IsEqualTo(TimeSpan.FromSeconds(3));
        await Assert.That(auditStep.Configuration.Timeout).IsEqualTo(TimeSpan.FromSeconds(12));
        await Assert.That(auditStep.Configuration.Compensation).IsNotNull();

        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Abstractions;
            using Bifrost.Attributes;
            using Bifrost.Steps;
            using Bifrost.Steps.Declarations;
            using Bifrost.Workflows;

            namespace OptionMergeParity;

            [WorkflowState]
            public sealed record MergeState(Guid WorkflowId, int Amount) : IWorkflowState;

            public abstract class MergeStep : IWorkflowStep<MergeState>
            {
                public Task<StepResult<MergeState>> ExecuteAsync(MergeState s, StepContext ctx, CancellationToken ct) =>
                    Task.FromResult(StepResult<MergeState>.FromState(s));
            }

            public sealed class StartMerge : MergeStep;
            public sealed class WorkA : MergeStep;
            public sealed class WorkB : MergeStep;
            public sealed class JoinWork : MergeStep;
            public sealed class UndoStart : MergeStep;
            public sealed class EndMerge : MergeStep;

            [Workflow("merge-options")]
            public sealed partial class MergeOptionsWorkflow : SagaWorkflow<MergeState>
            {
                private static StepOptions<MergeState> BaseStepPolicy => new()
                {
                    Retry = new() { MaxAttempts = 4, InitialDelay = TimeSpan.FromSeconds(3) },
                    Timeout = TimeSpan.FromSeconds(45),
                };

                public override StepPlan<MergeState> Flow =>
                [
                    Step<StartMerge>(
                        options: BaseStepPolicy,
                        timeout: TimeSpan.FromSeconds(10),
                        compensate: Compensate<UndoStart>()),
                    Parallel<JoinWork>(
                        [
                            [Step<WorkA>()],
                            [Step<WorkB>()],
                        ],
                        options: BaseStepPolicy,
                        retryCount: 2),
                    Step<EndMerge>(),
                ];
            }
            """;

        var generated = GeneratedByHint(source);
        await Assert.That(generated["MergeOptionsSaga.g.cs"]).Contains("UndoStart");
        await Assert.That(generated["MergeOptionsHandlers.g.cs"]).Contains("StartMergeHandler");
    }

    [Test]
    public async Task PredicateGuardSwitchWithMultipleWhenCasesAndOtherwiseLowersNestedBooleanRouting()
    {
        var runtime = new RuntimeGuardSwitchWorkflow().Flow.Compile("guard-switch");
        await Assert.That(runtime.BranchPoints.Count).IsEqualTo(1);
        await Assert.That(runtime.BranchPoints[0].Paths.Count).IsEqualTo(3);

        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Abstractions;
            using Bifrost.Attributes;
            using Bifrost.Steps;
            using Bifrost.Steps.Declarations;
            using Bifrost.Workflows;

            namespace PredicateSwitchParity;

            [WorkflowState]
            public sealed record TierState(Guid WorkflowId, int Amount, bool Expedited) : IWorkflowState;

            public abstract class TierStep : IWorkflowStep<TierState>
            {
                public Task<StepResult<TierState>> ExecuteAsync(TierState s, StepContext ctx, CancellationToken ct) =>
                    Task.FromResult(StepResult<TierState>.FromState(s));
            }

            public sealed class IntakeOrder : TierStep;
            public sealed class CooldownOrder : TierStep;
            public sealed class ExecutiveTrack : TierStep;
            public sealed class FastTrack : TierStep;
            public sealed class StandardTrack : TierStep;
            public sealed class CompleteOrder : TierStep;

            [Workflow("tier-routing")]
            public sealed partial class TierRouting : SagaWorkflow<TierState>
            {
                public override StepPlan<TierState> Flow =>
                [
                    Step<IntakeOrder>(),
                    RepeatWhile("cooldown", 3, state => state.Amount > 500, [Step<CooldownOrder>()]),
                    Switch(
                        [
                            When(state => state.Amount >= 1000, [Step<ExecutiveTrack>(), Complete], label: "executive"),
                            When(state => state.Expedited && state.Amount >= 100, [Step<FastTrack>()]),
                        ],
                        otherwise: [Step<StandardTrack>()]),
                    Step<CompleteOrder>(),
                ];
            }
            """;

        var generated = GeneratedByHint(source);
        var sagaCode = generated["TierRoutingSaga.g.cs"];
        await Assert.That(sagaCode).Contains("(State.Amount >= 1000)");
        await Assert.That(sagaCode).Contains("(State.Expedited && State.Amount >= 100)");
        await Assert.That(sagaCode).Contains("StartExecutiveTrackCommand");
        await Assert.That(sagaCode).Contains("StartFastTrackCommand");
        await Assert.That(sagaCode).Contains("StartStandardTrackCommand");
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
        using Bifrost.Workflows;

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
                RepeatUntil(
                    "amend",
                    4,
                    state => state.Amount > 0,
                    [
                        Step<AmendOrder>(instanceName: "FirstAmend"),
                        RepeatUntil(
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
                        Default([Step<RouteSmall>(), Rejoin]),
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

    private sealed class RuntimeFallback : RuntimeClaimStep;

    private sealed class RuntimeUndo : RuntimeClaimStep;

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

    private sealed class RuntimeLoopPolarityWorkflow : SagaWorkflow<RuntimeClaimState>
    {
        public override StepPlan<RuntimeClaimState> Flow =>
        [
            Step<RuntimeOpen>(),
            RepeatWhile("drain", 3, static s => s.Amount > 0, [Step<RuntimeAudit>()]),
            RepeatUntil("settle", 3, static s => s.Amount >= 10, [Step<RuntimeFallback>()]),
            Step<RuntimeClose>(),
        ];
    }

    private sealed class RuntimeMergedOptionsWorkflow : SagaWorkflow<RuntimeClaimState>
    {
        private static StepOptions<RuntimeClaimState> SharedOptions { get; } = new()
        {
            Retry = new() { MaxAttempts = 4, InitialDelay = TimeSpan.FromSeconds(3) },
            Timeout = TimeSpan.FromSeconds(60),
        };

        public override StepPlan<RuntimeClaimState> Flow =>
        [
            Step<RuntimeOpen>(),
            Step<RuntimeAudit>(
                options: SharedOptions,
                timeout: TimeSpan.FromSeconds(12),
                compensate: Compensate<RuntimeUndo>()),
            Step<RuntimeClose>(),
        ];
    }

    private sealed class RuntimeGuardSwitchWorkflow : SagaWorkflow<RuntimeClaimState>
    {
        public override StepPlan<RuntimeClaimState> Flow =>
        [
            Step<RuntimeOpen>(),
            Switch(
                [
                    When(static s => s.Amount >= 100, [Step<RuntimeAudit>(), Complete], label: "large"),
                    When(static s => s.Amount >= 10, [Step<RuntimeAudit>(instanceName: "MediumAudit")]),
                ],
                otherwise: [Step<RuntimeFallback>()]),
            Step<RuntimeClose>(),
        ];
    }
}
