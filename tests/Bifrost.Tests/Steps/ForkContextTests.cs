// =============================================================================
// <copyright file="ForkContextTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Definitions;
using Strategos.Steps;

namespace Strategos.Tests.Steps;

/// <summary>
/// Unit tests for <see cref="ForkContext{TState}"/>.
/// </summary>
[Property("Category", "Unit")]
public class ForkContextTests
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
    /// Verifies that Create creates a context with path results.
    /// </summary>
    [Test]
    public async Task Create_WithPathResults_CreatesContext()
    {
        var state1 = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var state2 = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-2" };
        var results = new[]
        {
            ForkPathResult<TestWorkflowState>.Success(0, state1),
            ForkPathResult<TestWorkflowState>.Success(1, state2),
        };

        var context = ForkContext<TestWorkflowState>.Create(results);

        await Assert.That(context.PathResults.Count).IsEqualTo(2);
        await Assert.That(context.PathResults[0].State).IsEqualTo(state1);
        await Assert.That(context.PathResults[1].State).IsEqualTo(state2);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null results.
    /// </summary>
    [Test]
    public async Task Create_WithNullResults_ThrowsArgumentNullException()
    {
        await Assert.That(() => ForkContext<TestWorkflowState>.Create(null!))
            .Throws<ArgumentNullException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for empty results.
    /// </summary>
    [Test]
    public async Task Create_WithEmptyResults_ThrowsArgumentException()
    {
        await Assert.That(() => ForkContext<TestWorkflowState>.Create([]))
            .Throws<ArgumentException>();
    }

    // =============================================================================
    // B. Property Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that AllSucceeded returns true when all paths succeed.
    /// </summary>
    [Test]
    public async Task AllSucceeded_WithAllSuccess_ReturnsTrue()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var context = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state),
            ForkPathResult<TestWorkflowState>.Success(1, state),
        ]);

        await Assert.That(context.AllSucceeded).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that AllSucceeded returns false when any path failed.
    /// </summary>
    [Test]
    public async Task AllSucceeded_WithAnyFailed_ReturnsFalse()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var context = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state),
            ForkPathResult<TestWorkflowState>.Failed(1),
        ]);

        await Assert.That(context.AllSucceeded).IsFalse();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that AnyFailed returns true when any path failed terminally.
    /// </summary>
    [Test]
    public async Task AnyFailed_WithFailedPath_ReturnsTrue()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var context = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state),
            ForkPathResult<TestWorkflowState>.Failed(1),
        ]);

        await Assert.That(context.AnyFailed).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that AnyFailed returns false when no paths failed terminally.
    /// </summary>
    [Test]
    public async Task AnyFailed_WithNoFailedPaths_ReturnsFalse()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var context = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state),
            ForkPathResult<TestWorkflowState>.FailedWithRecovery(1, state),
        ]);

        await Assert.That(context.AnyFailed).IsFalse();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that AnyRecovered returns true when any path recovered from failure.
    /// </summary>
    [Test]
    public async Task AnyRecovered_WithRecoveredPath_ReturnsTrue()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var context = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state),
            ForkPathResult<TestWorkflowState>.FailedWithRecovery(1, state),
        ]);

        await Assert.That(context.AnyRecovered).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SuccessfulStates returns states from successful paths.
    /// </summary>
    [Test]
    public async Task SuccessfulStates_ReturnsOnlySuccessfulStates()
    {
        var state1 = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var state2 = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-2" };
        var context = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state1),
            ForkPathResult<TestWorkflowState>.Failed(1),
            ForkPathResult<TestWorkflowState>.FailedWithRecovery(2, state2),
        ]);

        var successfulStates = context.SuccessfulStates.ToList();

        await Assert.That(successfulStates.Count).IsEqualTo(2);
        await Assert.That(successfulStates).Contains(state1);
        await Assert.That(successfulStates).Contains(state2);
    }

    // =============================================================================
    // C. Indexer Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that indexer returns correct path result.
    /// </summary>
    [Test]
    public async Task Indexer_WithValidIndex_ReturnsPathResult()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var result = ForkPathResult<TestWorkflowState>.Success(0, state);
        var context = ForkContext<TestWorkflowState>.Create([result]);

        var retrieved = context[0];

        await Assert.That(retrieved).IsEqualTo(result);
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that indexer throws for invalid index.
    /// </summary>
    [Test]
    public async Task Indexer_WithInvalidIndex_ThrowsArgumentOutOfRangeException()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var context = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state),
        ]);

        await Assert.That(() => context[5]).Throws<ArgumentOutOfRangeException>();
    }

    // =============================================================================
    // D. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Assert - record type

    /// <summary>
    /// Verifies that ForkContext is an immutable record.
    /// </summary>
    [Test]
    public async Task ForkContext_IsImmutableRecord()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-1" };
        var original = ForkContext<TestWorkflowState>.Create(
        [
            ForkPathResult<TestWorkflowState>.Success(0, state),
        ]);

        await Assert.That(typeof(ForkContext<TestWorkflowState>).IsSealed).IsTrue();
    }
}
