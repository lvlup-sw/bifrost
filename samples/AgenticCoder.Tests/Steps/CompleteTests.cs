// =============================================================================
// <copyright file="CompleteTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using AgenticCoder.State;
using AgenticCoder.Steps;

namespace AgenticCoder.Tests.Steps;

/// <summary>
/// Unit tests for <see cref="Complete"/> step.
/// </summary>
[Property("Category", "Unit")]
public class CompleteTests
{
    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Complete returns the final state unchanged.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_ReturnsFinalState()
    {
        var step = new Complete();
        var state = new CoderState
        {
            WorkflowId = Guid.NewGuid(),
            TaskDescription = "Test task",
            HumanApproved = true,
            AttemptCount = 2,
        };
        var context = TestAttempt.Create();

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.TaskDescription).IsEqualTo("Test task");
        await Assert.That(result.HumanApproved).IsTrue();
    }
}
