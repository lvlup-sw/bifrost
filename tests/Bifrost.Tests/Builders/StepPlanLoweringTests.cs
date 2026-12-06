using Strategos.Steps.Declarations;

namespace Strategos.Tests.Builders;

/// <summary>Exercise the link identities spanning loop, parallel, branch, and approval scopes.</summary>
public sealed class StepPlanLoweringTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NestedPathsKeepTheirOwnersAndRuntimeBindings(bool fluent)
    {
        var name = "lowering-" + (fluent ? "fluent" : "property");
        var threshold = 1;
        Func<TestWorkflowState, bool> until = state => state.IterationCount >= threshold;
        StepDelegate<TestWorkflowState> advance = (state, context, cancellation) =>
        {
            cancellation.ThrowIfCancellationRequested();
            return Task.FromResult(StepResult<TestWorkflowState>.FromState(state with
            {
                IterationCount = state.IterationCount + threshold,
                TestData = context.StepName,
            }));
        };

        var workflow = fluent ? Fluent(name, until, advance) : Plan(until, advance).Compile(name);
        var loop = workflow.Loops.Single();
        var fork = workflow.ForkPoints.Single();
        var branch = workflow.BranchPoints.Single();
        var review = workflow.ApprovalPoints.Single();
        var inline = workflow.Steps.Single(step => step.IsLambdaStep);
        var terminal = workflow.TerminalStep!;

        await Assert.That(loop.FromStepId).IsEqualTo(workflow.EntryStep!.StepId);
        await Assert.That(loop.BodySteps.Select(s => s.StepType).SequenceEqual(
            [typeof(ProcessStep), typeof(RefundStep), typeof(CritiqueStep), typeof(RefineStep)])).IsTrue();
        await Assert.That(loop.BodySteps.All(s => s.IsLoopBodyStep && s.ParentLoopId == loop.LoopId)).IsTrue();
        await Assert.That(fork.Paths.Select(p => p.PathIndex).SequenceEqual([0, 1])).IsTrue();
        await Assert.That(fork.Paths[0].Steps.Single().StepId).IsEqualTo(loop.BodySteps[0].StepId);
        await Assert.That(fork.Paths[0].FailureHandler!.Steps.Single().StepId).IsEqualTo(loop.BodySteps[1].StepId);
        await Assert.That(fork.Paths[1].Steps.Single().StepId).IsEqualTo(loop.BodySteps[2].StepId);
        await Assert.That(fork.JoinStepId).IsEqualTo(loop.BodySteps[3].StepId);
        await Assert.That(branch.FromStepId).IsEqualTo(inline.StepId);
        await Assert.That(branch.Paths[0].Approval!.ApprovalPointId).IsEqualTo(review.ApprovalPointId);
        await Assert.That(review.PrecedingStepId).IsEqualTo(branch.Paths[0].Steps.Single().StepId);
        await Assert.That(branch.RejoinStepId).IsEqualTo(terminal.StepId);
        await Assert.That(workflow.Transitions.Select(edge => (edge.FromStepId, edge.ToStepId)).SequenceEqual(
            [(fork.JoinStepId, inline.StepId), (branch.Paths[1].Steps.Single().StepId, terminal.StepId)])).IsTrue();

        // The compiled loop and inline step must continue to see captured state at invocation time.
        threshold = 3;
        var initial = new TestWorkflowState { IterationCount = 1 };
        var context = StepContext.Create(initial.WorkflowId, inline.StepName, "Assess");
        await Assert.That(WorkflowConditionRegistry.Evaluate(name + "-assess", initial)).IsFalse();
        var dispatch = (StepDelegate<TestWorkflowState>)inline.LambdaDelegate!;
        var next = (await dispatch(initial, context, CancellationToken.None)).UpdatedState;
        await Assert.That(next.TestData).IsEqualTo("advance");
        await Assert.That(next.IterationCount).IsEqualTo(4);
        await Assert.That(WorkflowConditionRegistry.Evaluate(name + "-assess", next)).IsTrue();
    }

    private static WorkflowDefinition<TestWorkflowState> Fluent(string name, Func<TestWorkflowState, bool> until, StepDelegate<TestWorkflowState> advance) =>
        Workflow<TestWorkflowState>.Create(name)
            .StartWith<ValidateStep>()
            .RepeatUntil(until, "assess", loop => loop.Fork(
                first => first.Then<ProcessStep>().OnFailure(failure => failure.Then<RefundStep>().Complete()),
                second => second.Then<CritiqueStep>()).Join<RefineStep>())
            .Then("advance", advance)
            .Branch(state => state.IterationCount,
                BranchCase<TestWorkflowState, int>.When(0, path => path.Then<NotifyStep>().AwaitApproval<Reviewer>(review => review.WithContext("Inspect")).Complete()),
                BranchCase<TestWorkflowState, int>.Otherwise(path => path.Then<AutoProcessStep>().RejoinMainFlow()))
            .Finally<CompleteStep>();

    private static StepPlan<TestWorkflowState> Plan(Func<TestWorkflowState, bool> until, StepDelegate<TestWorkflowState> advance) => new()
    {
        Steps =
        [
            new RunStep<TestWorkflowState, ValidateStep>(),
            new Repeat<TestWorkflowState>
            {
                Name = "assess",
                Until = until,
                Body =
                [
                    new ParallelPaths<TestWorkflowState, RefineStep>
                    {
                        Paths =
                        [
                            [
                                new RunStep<TestWorkflowState, ProcessStep>(),
                                new OnFailure<TestWorkflowState> { Steps = [new RunStep<TestWorkflowState, RefundStep>(), new Complete<TestWorkflowState>()] },
                            ],
                            [new RunStep<TestWorkflowState, CritiqueStep>()],
                        ],
                    },
                ],
            },
            new InlineStep<TestWorkflowState> { Name = "advance", Run = advance },
            new Choose<TestWorkflowState, int>
            {
                Select = state => state.IterationCount,
                Cases =
                [
                    new() { Value = 0, Steps = [new RunStep<TestWorkflowState, NotifyStep>(), new StepReview<TestWorkflowState, Reviewer> { Prompt = "Inspect" }, new Complete<TestWorkflowState>()] },
                    new() { Steps = [new RunStep<TestWorkflowState, AutoProcessStep>(), new Rejoin<TestWorkflowState>()] },
                ],
            },
            new RunStep<TestWorkflowState, CompleteStep>(),
        ],
    };

    private sealed class Reviewer;
}
