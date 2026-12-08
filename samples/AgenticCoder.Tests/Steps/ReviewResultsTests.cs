// =============================================================================
// <copyright file="ReviewResultsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using AgenticCoder.State;
using AgenticCoder.Steps;

namespace AgenticCoder.Tests.Steps;

/// <summary>
/// Unit tests for <see cref="ReviewResults"/> step.
/// </summary>
[Property("Category", "Unit")]
public class ReviewResultsTests
{
    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ReviewResults passes through state when tests pass.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_TestsPassed_ReturnsState()
    {
        var step = new ReviewResults();
        var state = new CoderState
        {
            WorkflowId = Guid.NewGuid(),
            TaskDescription = "Test task",
            LatestTestResults = new TestResults(true, []),
        };
        var context = TestAttempt.Create();

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.LatestTestResults!.Passed).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ReviewResults passes through state when tests fail.
    /// </summary>
    [Test]
    public async Task ExecuteAsync_TestsFailed_ReturnsStateWithFailures()
    {
        var step = new ReviewResults();
        var state = new CoderState
        {
            WorkflowId = Guid.NewGuid(),
            TaskDescription = "Test task",
            LatestTestResults = new TestResults(false, ["Error 1"]),
        };
        var context = TestAttempt.Create();

        var result = await step.HandleAsync(state, context, CancellationToken.None);

        await Assert.That(result.LatestTestResults!.Passed).IsFalse();
    }
}
