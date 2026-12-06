// =============================================================================
// <copyright file="ForkPathResultTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Definitions;
using Strategos.Steps;

namespace Strategos.Tests.Steps;

/// <summary>
/// Unit tests for <see cref="ForkPathResult{TState}"/>.
/// </summary>
[Property("Category", "Unit")]
public class ForkPathResultTests
{
    // =============================================================================
    // A. Factory Method Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Success creates a result with Success status and state.
    /// </summary>
    [Test]
    public async Task Success_WithState_CreatesSuccessResult()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };

        var result = ForkPathResult<TestWorkflowState>.Success(pathIndex: 0, state);

        await Assert.That(result.PathIndex).IsEqualTo(0);
        await Assert.That(result.Status).IsEqualTo(ForkPathStatus.Success);
        await Assert.That(result.State).IsEqualTo(state);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Success throws for null state.
    /// </summary>
    [Test]
    public async Task Success_WithNullState_ThrowsArgumentNullException()
    {
        await Assert.That(() => ForkPathResult<TestWorkflowState>.Success(0, null!))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Success throws for negative path index.
    /// </summary>
    [Test]
    public async Task Success_WithNegativeIndex_ThrowsArgumentOutOfRangeException()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };

        await Assert.That(() => ForkPathResult<TestWorkflowState>.Success(-1, state))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Failed creates a result with Failed status and null state.
    /// </summary>
    [Test]
    public async Task Failed_CreatesFailedResultWithNullState()
    {
        var result = ForkPathResult<TestWorkflowState>.Failed(pathIndex: 1);

        await Assert.That(result.PathIndex).IsEqualTo(1);
        await Assert.That(result.Status).IsEqualTo(ForkPathStatus.Failed);
        await Assert.That(result.State).IsNull();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Failed throws for negative path index.
    /// </summary>
    [Test]
    public async Task Failed_WithNegativeIndex_ThrowsArgumentOutOfRangeException()
    {
        await Assert.That(() => ForkPathResult<TestWorkflowState>.Failed(-1))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that FailedWithRecovery creates a result with recovery status and state.
    /// </summary>
    [Test]
    public async Task FailedWithRecovery_WithState_CreatesRecoveryResult()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };

        var result = ForkPathResult<TestWorkflowState>.FailedWithRecovery(pathIndex: 2, state);

        await Assert.That(result.PathIndex).IsEqualTo(2);
        await Assert.That(result.Status).IsEqualTo(ForkPathStatus.FailedWithRecovery);
        await Assert.That(result.State).IsEqualTo(state);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that FailedWithRecovery throws for null state.
    /// </summary>
    [Test]
    public async Task FailedWithRecovery_WithNullState_ThrowsArgumentNullException()
    {
        await Assert.That(() => ForkPathResult<TestWorkflowState>.FailedWithRecovery(0, null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. Property Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that IsSuccessful returns true for Success status.
    /// </summary>
    [Test]
    public async Task IsSuccessful_WithSuccessStatus_ReturnsTrue()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var result = ForkPathResult<TestWorkflowState>.Success(0, state);

        await Assert.That(result.IsSuccessful).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that IsSuccessful returns false for Failed status.
    /// </summary>
    [Test]
    public async Task IsSuccessful_WithFailedStatus_ReturnsFalse()
    {
        var result = ForkPathResult<TestWorkflowState>.Failed(0);

        await Assert.That(result.IsSuccessful).IsFalse();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that IsSuccessful returns true for FailedWithRecovery status.
    /// </summary>
    [Test]
    public async Task IsSuccessful_WithRecoveryStatus_ReturnsTrue()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var result = ForkPathResult<TestWorkflowState>.FailedWithRecovery(0, state);

        await Assert.That(result.IsSuccessful).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasState returns true when state is present.
    /// </summary>
    [Test]
    public async Task HasState_WithState_ReturnsTrue()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var result = ForkPathResult<TestWorkflowState>.Success(0, state);

        await Assert.That(result.HasState).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasState returns false when state is null.
    /// </summary>
    [Test]
    public async Task HasState_WithNullState_ReturnsFalse()
    {
        var result = ForkPathResult<TestWorkflowState>.Failed(0);

        await Assert.That(result.HasState).IsFalse();
    }

    // =============================================================================
    // C. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that ForkPathResult is an immutable record.
    /// </summary>
    [Test]
    public async Task ForkPathResult_IsImmutableRecord()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var original = ForkPathResult<TestWorkflowState>.Success(0, state);

        var modified = original with { PathIndex = 5 };

        await Assert.That(original.PathIndex).IsEqualTo(0);
        await Assert.That(modified.PathIndex).IsEqualTo(5);
        await Assert.That(original).IsNotEqualTo(modified);
    }
}
