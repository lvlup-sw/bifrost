// =============================================================================
// <copyright file="StepContextTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Steps;

namespace Strategos.Tests.Steps;

/// <summary>
/// Unit tests for <see cref="StepContext"/>.
/// </summary>
[Property("Category", "Unit")]
public class StepContextTests
{
    // =============================================================================
    // A. Required Property Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StepContext requires CorrelationId.
    /// </summary>
    [Test]
    public async Task StepContext_RequiresCorrelationId()
    {
        var correlationId = "corr-12345";
        var context = CreateValidContext() with { CorrelationId = correlationId };

        await Assert.That(context.CorrelationId).IsEqualTo(correlationId);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StepContext requires WorkflowId.
    /// </summary>
    [Test]
    public async Task StepContext_RequiresWorkflowId()
    {
        var workflowId = Guid.NewGuid();
        var context = CreateValidContext() with { WorkflowId = workflowId };

        await Assert.That(context.WorkflowId).IsEqualTo(workflowId);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StepContext requires StepName.
    /// </summary>
    [Test]
    public async Task StepContext_RequiresStepName()
    {
        var stepName = "ValidateOrder";
        var context = CreateValidContext() with { StepName = stepName };

        await Assert.That(context.StepName).IsEqualTo(stepName);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StepContext requires Timestamp.
    /// </summary>
    [Test]
    public async Task StepContext_RequiresTimestamp()
    {
        var timestamp = DateTimeOffset.UtcNow;
        var context = CreateValidContext() with { Timestamp = timestamp };

        await Assert.That(context.Timestamp).IsEqualTo(timestamp);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StepContext requires CurrentPhase.
    /// </summary>
    [Test]
    public async Task StepContext_RequiresCurrentPhase()
    {
        var phase = "Executing";
        var context = CreateValidContext() with { CurrentPhase = phase };

        await Assert.That(context.CurrentPhase).IsEqualTo(phase);
    }

    // =============================================================================
    // B. Default Value Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that RetryCount defaults to zero.
    /// </summary>
    [Test]
    public async Task RetryCount_DefaultsToZero()
    {
        var context = CreateValidContext();

        await Assert.That(context.RetryCount).IsEqualTo(0);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that RetryCount can be set explicitly.
    /// </summary>
    [Test]
    public async Task RetryCount_CanBeSetExplicitly()
    {
        var context = CreateValidContext() with { RetryCount = 3 };

        await Assert.That(context.RetryCount).IsEqualTo(3);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that compensation metadata defaults to ordinary forward execution.
    /// </summary>
    [Test]
    public async Task CompensationMetadata_DefaultsToForwardExecution()
    {
        var context = CreateValidContext();

        await Assert.That(context.IsCompensation).IsFalse();
        await Assert.That(context.RollbackId).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that a set rollback identifier derives compensation execution.
    /// </summary>
    [Test]
    public async Task IsCompensation_WithRollbackId_IsTrue()
    {
        var rollbackId = Guid.NewGuid();

        var context = CreateValidContext() with { RollbackId = rollbackId };

        await Assert.That(context.RollbackId).IsEqualTo(rollbackId);
        await Assert.That(context.IsCompensation).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that clearing the rollback identifier derives forward execution, so the
    /// two halves of the compensation identity pair cannot disagree.
    /// </summary>
    [Test]
    public async Task IsCompensation_WithoutRollbackId_IsFalse()
    {
        var compensating = CreateValidContext() with { RollbackId = Guid.NewGuid() };

        var forward = compensating with { RollbackId = null };

        await Assert.That(forward.RollbackId).IsNull();
        await Assert.That(forward.IsCompensation).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the durable execution identity round-trips through with syntax.
    /// </summary>
    [Test]
    public async Task ExecutionId_RoundTripsThroughWith()
    {
        var original = CreateValidContext();
        var executionId = Guid.NewGuid();

        var modified = original with { ExecutionId = executionId };

        await Assert.That(modified.ExecutionId).IsEqualTo(executionId);
        await Assert.That(original.ExecutionId).IsNotEqualTo(executionId);
        await Assert.That((modified with { RetryCount = 9 }).ExecutionId).IsEqualTo(executionId);
    }

    // =============================================================================
    // C. Factory Method Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create factory method creates a valid context.
    /// </summary>
    [Test]
    public async Task Create_WithValidParameters_CreatesContext()
    {
        var workflowId = Guid.NewGuid();
        var stepName = "ProcessOrder";
        var phase = "Processing";

        var context = StepContext.Create(workflowId, stepName, phase);

        await Assert.That(context.WorkflowId).IsEqualTo(workflowId);
        await Assert.That(context.StepName).IsEqualTo(stepName);
        await Assert.That(context.CurrentPhase).IsEqualTo(phase);
        await Assert.That(context.CorrelationId).IsNotEmpty();
        await Assert.That(context.Timestamp).IsGreaterThanOrEqualTo(DateTimeOffset.UtcNow.AddSeconds(-1));
        await Assert.That(context.Timestamp).IsLessThanOrEqualTo(DateTimeOffset.UtcNow.AddSeconds(1));
        await Assert.That(context.IsCompensation).IsFalse();
        await Assert.That(context.RollbackId).IsNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create mints a non-empty execution identity on the legacy
    /// non-derived path, where no dispatched command supplies one.
    /// </summary>
    [Test]
    public async Task Create_MintsNonEmptyExecutionId()
    {
        var first = StepContext.Create(Guid.NewGuid(), "Step1", "Phase1");
        var second = StepContext.Create(Guid.NewGuid(), "Step1", "Phase1");

        await Assert.That(first.ExecutionId).IsNotEqualTo(Guid.Empty);
        await Assert.That(second.ExecutionId).IsNotEqualTo(Guid.Empty);
        await Assert.That(first.ExecutionId).IsNotEqualTo(second.ExecutionId);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create generates unique CorrelationIds.
    /// </summary>
    [Test]
    public async Task Create_GeneratesUniqueCorrelationId()
    {
        var workflowId = Guid.NewGuid();

        var context1 = StepContext.Create(workflowId, "Step1", "Phase1");
        var context2 = StepContext.Create(workflowId, "Step1", "Phase1");

        await Assert.That(context1.CorrelationId).IsNotEqualTo(context2.CorrelationId);
    }

    // =============================================================================
    // D. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that StepContext is an immutable record.
    /// </summary>
    [Test]
    public async Task StepContext_IsImmutableRecord()
    {
        var original = CreateValidContext();

        var modified = original with { RetryCount = 5 };

        await Assert.That(original.RetryCount).IsEqualTo(0);
        await Assert.That(modified.RetryCount).IsEqualTo(5);
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that all required properties are preserved through with syntax.
    /// </summary>
    [Test]
    public async Task WithSyntax_PreservesAllProperties()
    {
        var original = CreateValidContext();

        var modified = original with { RetryCount = 1 };

        await Assert.That(modified.CorrelationId).IsEqualTo(original.CorrelationId);
        await Assert.That(modified.WorkflowId).IsEqualTo(original.WorkflowId);
        await Assert.That(modified.StepName).IsEqualTo(original.StepName);
        await Assert.That(modified.Timestamp).IsEqualTo(original.Timestamp);
        await Assert.That(modified.CurrentPhase).IsEqualTo(original.CurrentPhase);
        await Assert.That(modified.ExecutionId).IsEqualTo(original.ExecutionId);
        await Assert.That(modified.IsCompensation).IsEqualTo(original.IsCompensation);
        await Assert.That(modified.RollbackId).IsEqualTo(original.RollbackId);
    }

    // =============================================================================
    // Helper Methods
    // =============================================================================

    /// <summary>
    /// Creates a valid StepContext for testing.
    /// </summary>
    private static StepContext CreateValidContext() => new StepContext
    {
        CorrelationId = Guid.NewGuid().ToString("N"),
        ExecutionId = Guid.NewGuid(),
        WorkflowId = Guid.NewGuid(),
        StepName = "TestStep",
        Timestamp = DateTimeOffset.UtcNow,
        CurrentPhase = "Testing",
    };
}
