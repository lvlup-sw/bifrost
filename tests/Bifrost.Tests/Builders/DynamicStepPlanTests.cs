using Strategos.Steps.Declarations;

namespace Strategos.Tests.Builders;

public sealed class DynamicStepPlanTests
{
    [Test]
    [Arguments(1)]
    [Arguments(3)]
    public async Task RuntimeCompositionPreservesTopologyAndRegistersTheActualLoopDelegate(int count)
    {
        var workflowName = "configured-steps-" + count;
        var names = Enumerable.Range(1, count).Select(index => "pass-" + index).ToArray();
        var plan = new StepPlan<TestWorkflowState>
        {
            Steps =
            [
                new RunStep<TestWorkflowState, ValidateStep>(),
                .. names.Select(name => new RunStep<TestWorkflowState, ProcessStep> { InstanceName = name }),
                new Repeat<TestWorkflowState>
                {
                    Name = "retry",
                    Until = state => state.IterationCount >= count,
                    MaxIterations = count + 1,
                    Body = [new RunStep<TestWorkflowState, RefineStep>()],
                },
                new Choose<TestWorkflowState, int>
                {
                    Select = state => state.IterationCount,
                    Cases =
                    [
                        new() { Value = 0, Steps = [new RunStep<TestWorkflowState, NotifyStep>(), new Complete<TestWorkflowState>()] },
                        new() { Steps = [new RunStep<TestWorkflowState, CritiqueStep>(), new Rejoin<TestWorkflowState>()] },
                    ],
                },
                new RunStep<TestWorkflowState, CompleteStep>(),
            ],
        };

        var fluent = Workflow<TestWorkflowState>.Create(workflowName).StartWith<ValidateStep>();
        foreach (var name in names)
        {
            fluent.Then<ProcessStep>(name);
        }

        var oracle = fluent.RepeatUntil(_ => false, "retry", body => body.Then<RefineStep>(), count + 1)
            .Branch(state => state.IterationCount,
                BranchCase<TestWorkflowState, int>.When(0, path => path.Then<NotifyStep>().Complete()),
                BranchCase<TestWorkflowState, int>.Otherwise(path => path.Then<CritiqueStep>().RejoinMainFlow()))
            .Finally<CompleteStep>();
        var compiled = plan.Compile(workflowName);
        await Assert.That(compiled.Steps.Select(s => (s.StepName, s.StepType, s.InstanceName))
            .SequenceEqual(oracle.Steps.Select(s => (s.StepName, s.StepType, s.InstanceName)))).IsTrue();
        await Assert.That(Edges(compiled).SequenceEqual(Edges(oracle))).IsTrue();
        var branches = compiled.BranchPoints.Single().Paths;
        await Assert.That(branches.Select(path => path.ConditionDescription).SequenceEqual(["When 0", "Otherwise"])).IsTrue();
        await Assert.That(branches[0].IsTerminal).IsTrue();
        await Assert.That(branches[1].IsTerminal).IsFalse();
        var loop = compiled.Loops.Single();
        await Assert.That(loop.BodySteps.Single().ParentLoopId).IsEqualTo(loop.LoopId);
        await Assert.That(loop.MaxIterations).IsEqualTo(count + 1);
        await Assert.That(WorkflowConditionRegistry.Evaluate(workflowName + "-retry", new TestWorkflowState { IterationCount = count })).IsTrue();
        await Assert.That(WorkflowConditionRegistry.Evaluate(workflowName + "-retry", new TestWorkflowState { IterationCount = count - 1 })).IsFalse();
    }

    [Test]
    public async Task UnsupportedPathFailsDuringRuntimeCompilation()
    {
        var plan = new StepPlan<TestWorkflowState>
        {
            Steps = [new RunStep<TestWorkflowState, ValidateStep>(), new Rejoin<TestWorkflowState>(), new RunStep<TestWorkflowState, CompleteStep>()],
        };

        await Assert.That(() => plan.Compile("bad-scope")).Throws<InvalidOperationException>();
    }

    private static IEnumerable<(int From, int To)> Edges(Strategos.Definitions.WorkflowDefinition<TestWorkflowState> workflow)
    {
        var indices = workflow.Steps.Select((s, i) => (s.StepId, i)).ToDictionary(item => item.StepId, item => item.i);
        return workflow.Transitions.Select(edge => (indices[edge.FromStepId], indices[edge.ToStepId]));
    }
}
