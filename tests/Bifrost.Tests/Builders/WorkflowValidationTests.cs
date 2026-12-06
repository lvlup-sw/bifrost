// =============================================================================
// <copyright file="WorkflowValidationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Builders;

/// <summary>
/// Unit tests for workflow validation in <see cref="IWorkflowBuilder{TState}"/>.
/// </summary>
/// <remarks>
/// Tests verify:
/// <list type="bullet">
///   <item><description>Workflow structure validation</description></item>
///   <item><description>Entry step requirement</description></item>
///   <item><description>Transition connectivity</description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public class WorkflowValidationTests
{
    // =============================================================================
    // A. Entry Step Validation (already covered in WorkflowBuilderTests)
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Finally without StartWith throws InvalidOperationException.
    /// This validates the entry step requirement.
    /// </summary>
    [Test]
    public async Task Build_RequiresEntryStep()
    {
        var builder = Workflow<TestWorkflowState>.Create("test-workflow");

        await Assert.That(() => builder.Finally<CompleteStep>())
            .Throws<InvalidOperationException>();
    }

    // =============================================================================
    // B. Workflow Structure Validation
    // =============================================================================

    // Act
    //
    // Assert - Workflow should build successfully with proper structure

    /// <summary>
    /// Verifies that a valid linear workflow passes validation.
    /// </summary>
    [Test]
    public async Task Build_ValidLinearWorkflow_Succeeds()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Finally<CompleteStep>();

        await Assert.That(workflow).IsNotNull();
        await Assert.That(workflow.EntryStep).IsNotNull();
        await Assert.That(workflow.TerminalStep).IsNotNull();
        await Assert.That(workflow.Steps.Count).IsEqualTo(3);
        await Assert.That(workflow.Transitions.Count).IsEqualTo(2);
    }

    // Act
    //
    // Assert - All steps should be connected via transitions
    //
    // First transition: Entry -> Process
    //
    // Second transition: Process -> Terminal

    /// <summary>
    /// Verifies that all steps are reachable from entry step.
    /// </summary>
    [Test]
    public async Task Build_AllStepsReachable_FromEntryStep()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Finally<CompleteStep>();

        var entryId = workflow.EntryStep!.StepId;
        var terminalId = workflow.TerminalStep!.StepId;

        var firstTransition = workflow.Transitions[0];
        await Assert.That(firstTransition.FromStepId).IsEqualTo(entryId);

        var secondTransition = workflow.Transitions[1];
        await Assert.That(secondTransition.ToStepId).IsEqualTo(terminalId);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that minimal workflow (StartWith + Finally) is valid.
    /// </summary>
    [Test]
    public async Task Build_MinimalWorkflow_Succeeds()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Finally<CompleteStep>();

        await Assert.That(workflow.Steps.Count).IsEqualTo(2);
        await Assert.That(workflow.Transitions.Count).IsEqualTo(1);
    }

    // Act
    //
    // Assert - Both branch paths should have transitions to terminal
    //
    // RejoinStepId should be set (the terminal step in this case)

    /// <summary>
    /// Verifies that branching workflow has all paths connected.
    /// </summary>
    [Test]
    public async Task Build_BranchingWorkflow_AllPathsConnected()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Branch(
                state => state.ProcessingMode,
                BranchCase<TestWorkflowState, ProcessingMode>.When(
                    ProcessingMode.Auto,
                    path => path.Then<AutoProcessStep>()),
                BranchCase<TestWorkflowState, ProcessingMode>.Otherwise(
                    path => path.Then<ManualProcessStep>()))
            .Finally<CompleteStep>();

        await Assert.That(workflow.BranchPoints.Count).IsEqualTo(1);

        var branchPoint = workflow.BranchPoints[0];
        await Assert.That(branchPoint.Paths.Count).IsEqualTo(2);

        await Assert.That(branchPoint.RejoinStepId).IsEqualTo(workflow.TerminalStep!.StepId);
    }

    // =============================================================================
    // C. Step ID Uniqueness
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that all step IDs are unique within a workflow.
    /// </summary>
    [Test]
    public async Task Build_StepIds_AreUnique()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Then<NotifyStep>()
            .Finally<CompleteStep>();

        var stepIds = workflow.Steps.Select(s => s.StepId).ToList();
        var uniqueIds = stepIds.Distinct().ToList();

        await Assert.That(uniqueIds.Count).IsEqualTo(stepIds.Count);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that transition IDs are unique.
    /// </summary>
    [Test]
    public async Task Build_TransitionIds_AreUnique()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Then<NotifyStep>()
            .Finally<CompleteStep>();

        var transitionIds = workflow.Transitions.Select(t => t.TransitionId).ToList();
        var uniqueIds = transitionIds.Distinct().ToList();

        await Assert.That(uniqueIds.Count).IsEqualTo(transitionIds.Count);
    }

    // =============================================================================
    // D. Terminal Step Validation
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that terminal step is marked as terminal.
    /// </summary>
    [Test]
    public async Task Build_TerminalStep_IsMarkedAsTerminal()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Finally<CompleteStep>();

        await Assert.That(workflow.TerminalStep!.IsTerminal).IsTrue();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that entry step is not marked as terminal.
    /// </summary>
    [Test]
    public async Task Build_EntryStep_IsNotTerminal()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Finally<CompleteStep>();

        await Assert.That(workflow.EntryStep!.IsTerminal).IsFalse();
    }

    // =============================================================================
    // E. Transition Validation
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that transitions reference valid step IDs.
    /// </summary>
    [Test]
    public async Task Build_Transitions_ReferenceValidSteps()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Finally<CompleteStep>();

        var stepIds = workflow.Steps.Select(s => s.StepId).ToHashSet();

        foreach (var transition in workflow.Transitions)
        {
            await Assert.That(stepIds.Contains(transition.FromStepId)).IsTrue();
            await Assert.That(stepIds.Contains(transition.ToStepId)).IsTrue();
        }
    }

    // Act
    //
    // Assert - Verify chain: Entry -> Process -> Notify -> Terminal
    //
    // First transition starts from entry
    //
    // Last transition ends at terminal
    //
    // Chain is connected: each ToStepId matches next FromStepId

    /// <summary>
    /// Verifies that transitions form a proper chain.
    /// </summary>
    [Test]
    public async Task Build_Transitions_FormProperChain()
    {
        var workflow = Workflow<TestWorkflowState>
            .Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Then<NotifyStep>()
            .Finally<CompleteStep>();

        var transitions = workflow.Transitions.ToList();

        await Assert.That(transitions[0].FromStepId).IsEqualTo(workflow.EntryStep!.StepId);

        await Assert.That(transitions[^1].ToStepId).IsEqualTo(workflow.TerminalStep!.StepId);

        for (int i = 0; i < transitions.Count - 1; i++)
        {
            await Assert.That(transitions[i].ToStepId).IsEqualTo(transitions[i + 1].FromStepId);
        }
    }
}
