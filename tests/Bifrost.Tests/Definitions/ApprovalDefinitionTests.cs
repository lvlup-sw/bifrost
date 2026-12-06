// =============================================================================
// <copyright file="ApprovalDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="ApprovalDefinition"/>.
/// </summary>
[Property("Category", "Unit")]
public class ApprovalDefinitionTests
{
    // =============================================================================
    // A. Factory Method Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create with valid params returns a definition.
    /// </summary>
    [Test]
    public async Task Create_WithValidParams_ReturnsDefinition()
    {
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-123");

        await Assert.That(approval.ApproverType).IsEqualTo(typeof(TestApprover));
        await Assert.That(approval.Configuration).IsNotNull();
        await Assert.That(approval.PrecedingStepId).IsEqualTo("step-123");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create generates a unique ApprovalPointId.
    /// </summary>
    [Test]
    public async Task Create_GeneratesUniqueApprovalPointId()
    {
        var approval1 = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");
        var approval2 = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-2");

        await Assert.That(approval1.ApprovalPointId).IsNotNull();
        await Assert.That(approval1.ApprovalPointId).IsNotEqualTo(approval2.ApprovalPointId);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null approver type.
    /// </summary>
    [Test]
    public async Task Create_WithNullApproverType_ThrowsArgumentNullException()
    {
        await Assert.That(() => ApprovalDefinition.Create(
            null!,
            ApprovalConfiguration.Default,
            "step-1"))
            .Throws<ArgumentNullException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null configuration.
    /// </summary>
    [Test]
    public async Task Create_WithNullConfiguration_ThrowsArgumentNullException()
    {
        await Assert.That(() => ApprovalDefinition.Create(
            typeof(TestApprover),
            null!,
            "step-1"))
            .Throws<ArgumentNullException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null preceding step ID.
    /// </summary>
    [Test]
    public async Task Create_WithNullPrecedingStepId_ThrowsArgumentNullException()
    {
        await Assert.That(() => ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. Default Value Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EscalationHandler defaults to null.
    /// </summary>
    [Test]
    public async Task Create_EscalationHandler_DefaultsToNull()
    {
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");

        await Assert.That(approval.EscalationHandler).IsNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RejectionHandler defaults to null.
    /// </summary>
    [Test]
    public async Task Create_RejectionHandler_DefaultsToNull()
    {
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");

        await Assert.That(approval.RejectionHandler).IsNull();
    }

    // =============================================================================
    // C. WithEscalation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithEscalation sets the escalation handler.
    /// </summary>
    [Test]
    public async Task WithEscalation_SetsEscalationHandler()
    {
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");
        var escalation = ApprovalEscalationDefinition.Create([], [], isTerminal: true);

        var updated = approval.WithEscalation(escalation);

        await Assert.That(updated.EscalationHandler).IsNotNull();
        await Assert.That(updated.EscalationHandler!.IsTerminal).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithEscalation preserves original instance.
    /// </summary>
    [Test]
    public async Task WithEscalation_PreservesOriginal()
    {
        var original = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");
        var escalation = ApprovalEscalationDefinition.Create([], [], isTerminal: true);

        var updated = original.WithEscalation(escalation);

        await Assert.That(original.EscalationHandler).IsNull();
        await Assert.That(updated.EscalationHandler).IsNotNull();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithEscalation throws for null escalation.
    /// </summary>
    [Test]
    public async Task WithEscalation_WithNullEscalation_ThrowsArgumentNullException()
    {
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");

        await Assert.That(() => approval.WithEscalation(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // D. WithRejection Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithRejection sets the rejection handler.
    /// </summary>
    [Test]
    public async Task WithRejection_SetsRejectionHandler()
    {
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");
        var rejection = ApprovalRejectionDefinition.Create([], isTerminal: true);

        var updated = approval.WithRejection(rejection);

        await Assert.That(updated.RejectionHandler).IsNotNull();
        await Assert.That(updated.RejectionHandler!.IsTerminal).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithRejection preserves original instance.
    /// </summary>
    [Test]
    public async Task WithRejection_PreservesOriginal()
    {
        var original = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");
        var rejection = ApprovalRejectionDefinition.Create([], isTerminal: true);

        var updated = original.WithRejection(rejection);

        await Assert.That(original.RejectionHandler).IsNull();
        await Assert.That(updated.RejectionHandler).IsNotNull();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithRejection throws for null rejection.
    /// </summary>
    [Test]
    public async Task WithRejection_WithNullRejection_ThrowsArgumentNullException()
    {
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");

        await Assert.That(() => approval.WithRejection(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // E. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that ApprovalDefinition is an immutable record.
    /// </summary>
    [Test]
    public async Task ApprovalDefinition_IsImmutableRecord()
    {
        var original = ApprovalDefinition.Create(
            typeof(TestApprover),
            ApprovalConfiguration.Default,
            "step-1");

        var modified = original with { PrecedingStepId = "step-2" };

        await Assert.That(original.PrecedingStepId).IsEqualTo("step-1");
        await Assert.That(modified.PrecedingStepId).IsEqualTo("step-2");
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that Configuration is preserved in immutable copy.
    /// </summary>
    [Test]
    public async Task Configuration_PreservedInCopy()
    {
        var config = new ApprovalConfiguration { Timeout = TimeSpan.FromHours(4) };
        var approval = ApprovalDefinition.Create(
            typeof(TestApprover),
            config,
            "step-1");

        await Assert.That(approval.Configuration.Timeout).IsEqualTo(TimeSpan.FromHours(4));
    }
}

/// <summary>
/// Test approver marker class for approval definition testing.
/// </summary>
internal sealed class TestApprover
{
}

/// <summary>
/// Test supervisor approver marker class for nested approval testing.
/// </summary>
internal sealed class SupervisorApprover
{
}
