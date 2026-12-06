// =============================================================================
// <copyright file="StepResultTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Steps;

namespace Strategos.Tests.Steps;

/// <summary>
/// Unit tests for <see cref="StepResult{TState}"/>.
/// </summary>
[Property("Category", "Unit")]
public class StepResultTests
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
    /// Verifies that FromState creates a result with the provided state.
    /// </summary>
    [Test]
    public async Task FromState_WithState_CreatesResult()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };

        var result = StepResult<TestWorkflowState>.FromState(state);

        await Assert.That(result.UpdatedState).IsEqualTo(state);
        await Assert.That(result.Confidence).IsNull();
        await Assert.That(result.Metadata).IsNull();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that FromState throws for null state.
    /// </summary>
    [Test]
    public async Task FromState_WithNullState_ThrowsArgumentNullException()
    {
        await Assert.That(() => StepResult<TestWorkflowState>.FromState(null!))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithConfidence creates a result with confidence score.
    /// </summary>
    [Test]
    public async Task WithConfidence_SetsConfidenceScore()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        const double confidence = 0.95;

        var result = StepResult<TestWorkflowState>.WithConfidence(state, confidence);

        await Assert.That(result.UpdatedState).IsEqualTo(state);
        await Assert.That(result.Confidence).IsEqualTo(confidence);
    }

    // Arrange
    //
    // Act & Assert - Confidence > 1
    //
    // Act & Assert - Confidence < 0

    /// <summary>
    /// Verifies that WithConfidence validates confidence is within range.
    /// </summary>
    [Test]
    public async Task WithConfidence_WithInvalidConfidence_ThrowsArgumentOutOfRangeException()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };

        await Assert.That(() => StepResult<TestWorkflowState>.WithConfidence(state, 1.5))
            .Throws<ArgumentOutOfRangeException>();

        await Assert.That(() => StepResult<TestWorkflowState>.WithConfidence(state, -0.1))
            .Throws<ArgumentOutOfRangeException>();
    }

    // =============================================================================
    // B. Metadata Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that result can be created with metadata.
    /// </summary>
    [Test]
    public async Task Constructor_WithMetadata_SetsMetadata()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var metadata = new Dictionary<string, object>
        {
            ["ExecutionTimeMs"] = 150L,
            ["ModelUsed"] = "gpt-4",
        };

        var result = new StepResult<TestWorkflowState>(state, null, metadata);

        await Assert.That(result.Metadata).IsNotNull();
        await Assert.That(result.Metadata!.Count).IsEqualTo(2);
        await Assert.That(result.Metadata["ExecutionTimeMs"]).IsEqualTo(150L);
        await Assert.That(result.Metadata["ModelUsed"]).IsEqualTo("gpt-4");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithMetadata method creates new result with metadata.
    /// </summary>
    [Test]
    public async Task WithMetadata_CreatesResultWithMetadata()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var original = StepResult<TestWorkflowState>.FromState(state);
        var metadata = new Dictionary<string, object> { ["Key"] = "Value" };

        var result = original.WithMetadata(metadata);

        await Assert.That(result.Metadata).IsNotNull();
        await Assert.That(result.Metadata!["Key"]).IsEqualTo("Value");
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
    /// Verifies that StepResult is an immutable record.
    /// </summary>
    [Test]
    public async Task StepResult_IsImmutableRecord()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var original = StepResult<TestWorkflowState>.FromState(state);

        var modified = original with { Confidence = 0.8 };

        await Assert.That(original.Confidence).IsNull();
        await Assert.That(modified.Confidence).IsEqualTo(0.8);
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that UpdatedState is preserved through with syntax.
    /// </summary>
    [Test]
    public async Task WithSyntax_PreservesState()
    {
        var state = new TestWorkflowState { WorkflowId = Guid.NewGuid(), OrderId = "ORD-123" };
        var original = StepResult<TestWorkflowState>.FromState(state);

        var modified = original with { Confidence = 0.9 };

        await Assert.That(modified.UpdatedState).IsEqualTo(state);
    }
}
