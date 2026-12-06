using Strategos.Steps.Declarations;

namespace Strategos.Tests.Builders;

/// <summary>Runtime migration of externally supplied conditions, sources and modifiers, outside generator analysis.</summary>
public sealed class StepPlanConfigurationTests
{
    [Test]
    public async Task CompileKeepsConfiguredPoliciesAndLiveRetrievalDelegates()
    {
        var prefix = "old";
        var action = new WorkflowActionReference("orders", "receipt", "write");
        var inverse = new WorkflowActionReference("orders", "receipt", "undo");
        var limit = TimeSpan.FromSeconds(3);
        var plan = new StepPlan<TestWorkflowState>
        {
            Steps =
            [
                new RunStep<TestWorkflowState, ValidateStep>
                {
                    Options = new()
                    {
                        Action = action,
                        RequiredConfidence = 0.72,
                        OnLowConfidence = [new RunStep<TestWorkflowState, NotifyStep>()],
                        Retry = new() { MaxAttempts = 3, InitialDelay = limit },
                        Timeout = limit,
                        Compensation = new StepCompensation<TestWorkflowState, RefundStep> { InverseAction = inverse, Timeout = limit },
                        Validation = new() { Predicate = s => s.QualityScore >= 0m, ErrorMessage = "quality" },
                        Context =
                        [
                            new RetrievalContext<TestWorkflowState, string>
                            {
                                QueryFrom = s => $"{prefix}-{s.OrderId}",
                                TopK = 2,
                                MinRelevance = 0.65m,
                                Filters =
                                [
                                    new FixedFilter<TestWorkflowState> { Key = "archived", Value = false },
                                    new StateFilter<TestWorkflowState, int> { Key = "max", Selector = s => s.IterationCount },
                                ],
                            },
                        ],
                    },
                },
                new RunStep<TestWorkflowState, CompleteStep>(),
            ],
        };
        var actual = plan.Compile("receipts").EntryStep!;
        var settings = actual.Configuration!;
        await Assert.That(actual.Action).IsEqualTo(action);
        await Assert.That(settings.OnLowConfidence!.HandlerSteps.Single().StepType).IsEqualTo(typeof(NotifyStep));
        await Assert.That(settings.ConfidenceThreshold).IsEqualTo(0.72);
        await Assert.That(settings.Retry!.InitialDelay).IsEqualTo(limit);
        await Assert.That(settings.Timeout).IsEqualTo(limit);
        await Assert.That(settings.Compensation!.InverseAction).IsEqualTo(inverse);
        await Assert.That(settings.Compensation.Timeout).IsEqualTo(limit);
        await Assert.That(settings.Validation!.ErrorMessage).IsEqualTo("quality");

        var source = (RetrievalContextSource)settings.Context!.Sources.Single();
        var retrieval = source.Retrieval;
        await Assert.That(retrieval.TopK).IsEqualTo(2);
        await Assert.That(retrieval.MinRelevance).IsEqualTo(0.65m);
        var state = new TestWorkflowState { OrderId = "201", IterationCount = 6 };
        prefix = "current";
        await Assert.That(((Func<TestWorkflowState, string>)retrieval.QueryFactory!)(state)).IsEqualTo("current-201");
        await Assert.That(retrieval.Filters[0].StaticValue).IsEqualTo(false);
        await Assert.That(((Func<TestWorkflowState, int>)retrieval.Filters[1].ValueSelector!)(state)).IsEqualTo(6);
    }

    [Test]
    public async Task CompileDistinguishesOmittedContinuationsFromExplicitEmptyHandlers()
    {
        static StepPlan<TestWorkflowState> Plan(StepReview<TestWorkflowState, Reviewer> review) => new()
        {
            Steps = [new RunStep<TestWorkflowState, ValidateStep>(), review, new RunStep<TestWorkflowState, CompleteStep>()],
        };
        var absent = Plan(new()).Compile("absent").ApprovalPoints.Single();
        var empty = Plan(new() { OnRejection = [], OnTimeout = [] }).Compile("empty").ApprovalPoints.Single();
        await Assert.That(empty.RejectionHandler!.IsTerminal).IsFalse();
        await Assert.That(empty.EscalationHandler!.IsTerminal).IsFalse();
        var explicitReview = new StepReview<TestWorkflowState, Reviewer>
        {
            PromptFrom = s => $"Review {s.OrderId}",
            Metadata = [new() { Key = "iteration", ValueFrom = s => s.IterationCount }],
            OnRejection = [new Complete<TestWorkflowState>()],
            OnTimeout = [new Complete<TestWorkflowState>()],
        };
        var explicitGate = Plan(explicitReview).Compile("explicit").ApprovalPoints.Single();
        await Assert.That(absent.EscalationHandler).IsNull();
        await Assert.That(absent.RejectionHandler).IsNull();
        await Assert.That(explicitGate.EscalationHandler!.IsTerminal).IsTrue();
        await Assert.That(explicitGate.EscalationHandler.Steps.Count).IsEqualTo(0);
        await Assert.That(explicitGate.RejectionHandler!.IsTerminal).IsTrue();
        await Assert.That(explicitGate.RejectionHandler.Steps.Count).IsEqualTo(0);
        var state = new TestWorkflowState { OrderId = "201", IterationCount = 3 };
        await Assert.That(explicitReview.PromptFrom!(state)).IsEqualTo("Review 201");
        await Assert.That(explicitReview.Metadata.Single().ValueFrom!(state)).IsEqualTo(3);
        await Assert.That(explicitGate.Configuration.DynamicMetadataExpressions.ContainsKey("iteration")).IsTrue();
    }

    [Test]
    public async Task StandaloneReviewAndPathCompilationPreserveBuilderObservations()
    {
        var rejection = new StepRejectionPath<TestWorkflowState>
        {
            Steps = [new RunStep<TestWorkflowState, NotifyStep>(), new Complete<TestWorkflowState>()],
        };
        var escalation = new StepEscalationPath<TestWorkflowState>
        {
            Steps =
            [
                new RunStep<TestWorkflowState, LogFailureStep>(),
                new StepReview<TestWorkflowState, Supervisor> { Prompt = "Inspect the claim" },
            ],
        };
        var declared = new StepReview<TestWorkflowState, Reviewer>
        {
            OnRejection = rejection.Steps,
            OnTimeout = escalation.Steps,
            Prompt = "Review the claim",
        };
        var oldRejection = new ApprovalRejectionBuilder<TestWorkflowState>();
        oldRejection.Then<NotifyStep>().Complete();
        var oldEscalation = new ApprovalEscalationBuilder<TestWorkflowState>();
        oldEscalation.Then<LogFailureStep>().EscalateTo<Supervisor>(s => s.WithContext("Inspect the claim"));
        var oldGate = new ApprovalBuilder<TestWorkflowState, Reviewer>("external-step").WithContext("Review the claim").Build();

        var denied = rejection.Compile();
        var timedOut = escalation.Compile();
        var gate = declared.Compile("external-step");
        await Assert.That(gate.PrecedingStepId).IsEqualTo(oldGate.PrecedingStepId);
        await Assert.That(gate.ApproverType).IsEqualTo(oldGate.ApproverType);
        await Assert.That(gate.Configuration.StaticContext).IsEqualTo(oldGate.Configuration.StaticContext);
        await Assert.That(denied.IsTerminal).IsEqualTo(oldRejection.IsTerminal);
        await Assert.That(denied.Steps.Single().StepType).IsEqualTo(oldRejection.Steps.Single().StepType);
        await Assert.That(timedOut.IsTerminal).IsEqualTo(oldEscalation.IsTerminal);
        await Assert.That(timedOut.Steps.Single().StepType).IsEqualTo(oldEscalation.Steps.Single().StepType);
        await Assert.That(timedOut.NestedApprovals.Single().ApproverType).IsEqualTo(oldEscalation.NestedApprovals.Single().ApproverType);
        await Assert.That(gate.RejectionHandler!.IsTerminal).IsTrue();
        await Assert.That(gate.EscalationHandler!.NestedApprovals.Single().Configuration.StaticContext).IsEqualTo("Inspect the claim");
    }

    private sealed class Reviewer;
    private sealed class Supervisor;
}
