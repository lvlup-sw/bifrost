// =============================================================================
// <copyright file="IWorkflowStepTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Steps;

namespace Bifrost.Tests.Abstractions;

/// <summary>
/// Unit tests for <see cref="IWorkflowStep{TState}"/>.
/// </summary>
[Property("Category", "Unit")]
public class IWorkflowStepTests
{
    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IWorkflowStep.ExecuteAsync returns StepResult.
    /// </summary>
    [Test]
    public async Task IWorkflowStep_ExecuteAsync_ReturnsStepResult()
    {
        var step = new TestWorkflowStep();
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), TestData = "initial" };
        var context = new StepContext { WorkflowId = state.WorkflowId, StepName = "TestStep", CurrentPhase = "Testing" };

        var result = await step.ExecuteAsync(state, context, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.UpdatedState).IsNotNull();
        await Assert.That(result.UpdatedState.TestData).IsEqualTo("initial-processed");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that IWorkflowStep implementation respects cancellation.
    /// </summary>
    [Test]
    public async Task IWorkflowStep_RespectsCancellation()
    {
        var step = new CancellableStep();
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid() };
        var context = new StepContext { WorkflowId = state.WorkflowId, StepName = "CancellableStep", CurrentPhase = "Testing" };
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.That(async () => await step.ExecuteAsync(state, context, cts.Token))
            .Throws<OperationCanceledException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IWorkflowStep can return result with confidence.
    /// </summary>
    [Test]
    public async Task IWorkflowStep_CanReturnResultWithConfidence()
    {
        var step = new ConfidenceReturningStep();
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid() };
        var context = new StepContext { WorkflowId = state.WorkflowId, StepName = "ConfidenceStep", CurrentPhase = "Analyzing" };

        var result = await step.ExecuteAsync(state, context, CancellationToken.None);

        await Assert.That(result.Confidence).IsEqualTo(0.85);
    }
}

/// <summary>
/// Test step implementation for basic execution testing.
/// </summary>
internal sealed class TestWorkflowStep : IWorkflowStep<TestWorkflowState>
{
    /// <inheritdoc/>
    public Task<StepResult<TestWorkflowState>> ExecuteAsync(
        TestWorkflowState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        var updatedState = state with { TestData = $"{state.TestData}-processed" };
        return Task.FromResult(StepResult<TestWorkflowState>.FromState(updatedState));
    }
}

/// <summary>
/// Step that respects cancellation token.
/// </summary>
internal sealed class CancellableStep : IWorkflowStep<TestWorkflowState>
{
    /// <inheritdoc/>
    public Task<StepResult<TestWorkflowState>> ExecuteAsync(
        TestWorkflowState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(StepResult<TestWorkflowState>.FromState(state));
    }
}

/// <summary>
/// Step that returns result with confidence score.
/// </summary>
internal sealed class ConfidenceReturningStep : IWorkflowStep<TestWorkflowState>
{
    /// <inheritdoc/>
    public Task<StepResult<TestWorkflowState>> ExecuteAsync(
        TestWorkflowState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        return Task.FromResult(StepResult<TestWorkflowState>.WithConfidence(state, 0.85));
    }
}
