// =============================================================================
// <copyright file="CoderWorkflowTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Definitions;
using AgenticCoder.State;
using AgenticCoder.Steps;

namespace AgenticCoder.Tests.Workflow;

/// <summary>
/// Unit tests for the CoderWorkflow definition.
/// </summary>
[Property("Category", "Unit")]
public class CoderWorkflowTests
{
    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create returns a valid workflow definition.
    /// </summary>
    [Test]
    public async Task Create_ReturnsValidDefinition()
    {
        var workflow = CoderWorkflow.Create();

        await Assert.That(workflow).IsNotNull();
        await Assert.That(workflow).IsTypeOf<WorkflowDefinition<CoderState>>();
        await Assert.That(workflow.Name).IsEqualTo("agentic-coder");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the workflow has an entry step.
    /// </summary>
    [Test]
    public async Task Create_HasEntryStep()
    {
        var workflow = CoderWorkflow.Create();

        await Assert.That(workflow.EntryStep).IsNotNull();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the workflow has a terminal step.
    /// </summary>
    [Test]
    public async Task Create_HasTerminalStep()
    {
        var workflow = CoderWorkflow.Create();

        await Assert.That(workflow.TerminalStep).IsNotNull();
        await Assert.That(workflow.TerminalStep!.IsTerminal).IsTrue();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the workflow has a refinement loop.
    /// </summary>
    [Test]
    public async Task Create_HasRefinementLoop()
    {
        var workflow = CoderWorkflow.Create();

        await Assert.That(workflow.Loops).IsNotEmpty();
        await Assert.That(workflow.Loops[0].LoopName).IsEqualTo("Refinement");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the workflow loop has max iterations set to 3.
    /// </summary>
    [Test]
    public async Task Create_RefinementLoop_HasMaxIterations()
    {
        var workflow = CoderWorkflow.Create();

        await Assert.That(workflow.Loops[0].MaxIterations).IsEqualTo(3);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the workflow has an approval point.
    /// </summary>
    [Test]
    public async Task Create_PreservesHumanApprovalContract()
    {
        var workflow = CoderWorkflow.Create();

        var approval = workflow.ApprovalPoints.Single();
        await Assert.That(approval.ApproverType).IsEqualTo(typeof(HumanDeveloper));
        await Assert.That(approval.Configuration.StaticContext).IsEqualTo("Please review the generated code before marking as complete.");
        await Assert.That(approval.Configuration.Options).IsEquivalentTo(
            new ApprovalOptionDefinition[] { new("approve", "Approve", "Accept the implementation"), new("reject", "Reject", "Request changes") },
            TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }
}
