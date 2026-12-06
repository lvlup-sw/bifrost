// =============================================================================
// <copyright file="ApprovalEscalationBuilderTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Builders;

/// <summary>
/// Unit tests for <see cref="ApprovalEscalationBuilder{TState}"/> fluent builder.
/// </summary>
/// <remarks>
/// Tests verify:
/// <list type="bullet">
///   <item><description>Then adds steps to escalation path</description></item>
///   <item><description>EscalateTo configures nested approval</description></item>
///   <item><description>Complete marks escalation as terminal</description></item>
///   <item><description>Build creates ApprovalEscalationDefinition</description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public class ApprovalEscalationBuilderTests
{
    // =============================================================================
    // Test Marker Types
    // =============================================================================

    /// <summary>
    /// Marker type for supervisor approver role.
    /// </summary>
    private sealed class SupervisorApprover;

    /// <summary>
    /// Marker type for manager approver role.
    /// </summary>
    private sealed class ManagerApprover;

    // =============================================================================
    // A. Then Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Then returns the builder for fluent chaining.
    /// </summary>
    [Test]
    public async Task Then_WithStepType_ReturnsBuilder()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        var result = builder.Then<NotifyAdminStep>();

        await Assert.That(result).IsNotNull();
        await Assert.That(result).IsTypeOf<IApprovalEscalationBuilder<TestWorkflowState>>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Then adds a step to the internal collection.
    /// </summary>
    [Test]
    public async Task Then_WithStepType_AddsStepToCollection()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        builder.Then<NotifyAdminStep>();

        await Assert.That(builder.Steps).HasCount().EqualTo(1);
        await Assert.That(builder.Steps[0].StepType).IsEqualTo(typeof(NotifyAdminStep));
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that multiple Then calls can be chained.
    /// </summary>
    [Test]
    public async Task Then_MultipleCalls_CanBeChained()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        var result = builder
            .Then<LogFailureStep>()
            .Then<NotifyAdminStep>();

        await Assert.That(result).IsNotNull();
        await Assert.That(builder.Steps).HasCount().EqualTo(2);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that steps are added in order.
    /// </summary>
    [Test]
    public async Task Then_MultipleCalls_PreservesOrder()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        builder
            .Then<LogFailureStep>()
            .Then<NotifyAdminStep>();

        await Assert.That(builder.Steps[0].StepType).IsEqualTo(typeof(LogFailureStep));
        await Assert.That(builder.Steps[1].StepType).IsEqualTo(typeof(NotifyAdminStep));
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the configured overload carries ordinary configuration and the
    /// occurrence-scoped ontology action onto the escalation step definition.
    /// </summary>
    [Test]
    public async Task Then_WithConfiguration_PreservesConfigurationAndAction()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();
        var action = new WorkflowActionReference("orders", "Order", "escalate");

        var result = builder.Then<NotifyAdminStep>(step => step
            .WithTimeout(TimeSpan.FromMinutes(2))
            .Performs(action));

        await Assert.That(result).IsTypeOf<IApprovalEscalationBuilder<TestWorkflowState>>();
        await Assert.That(builder.Steps).HasCount().EqualTo(1);
        await Assert.That(builder.Steps[0].Configuration!.Timeout)
            .IsEqualTo(TimeSpan.FromMinutes(2));
        await Assert.That(builder.Steps[0].Action).IsEqualTo(action);
    }

    /// <summary>
    /// Verifies that the configured overload rejects a null callback.
    /// </summary>
    [Test]
    public async Task Then_WithNullConfiguration_ThrowsArgumentNullException()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        await Assert.That(() => builder.Then<NotifyAdminStep>(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. EscalateTo Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EscalateTo returns the builder for fluent chaining.
    /// </summary>
    [Test]
    public async Task EscalateTo_ReturnsBuilder()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        var result = builder.EscalateTo<SupervisorApprover>(approval => { });

        await Assert.That(result).IsNotNull();
        await Assert.That(result).IsTypeOf<IApprovalEscalationBuilder<TestWorkflowState>>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EscalateTo adds nested approval to collection.
    /// </summary>
    [Test]
    public async Task EscalateTo_AddsNestedApproval()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        builder.EscalateTo<SupervisorApprover>(approval =>
            approval.WithContext("Escalated for supervisor review"));

        await Assert.That(builder.NestedApprovals).HasCount().EqualTo(1);
        await Assert.That(builder.NestedApprovals[0].ApproverType).IsEqualTo(typeof(SupervisorApprover));
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that EscalateTo can chain multiple nested approvals.
    /// </summary>
    [Test]
    public async Task EscalateTo_MultipleCalls_AddsMultipleNestedApprovals()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        builder
            .EscalateTo<SupervisorApprover>(approval =>
                approval.WithContext("For supervisor"))
            .EscalateTo<ManagerApprover>(approval =>
                approval.WithContext("For manager"));

        await Assert.That(builder.NestedApprovals).HasCount().EqualTo(2);
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that EscalateTo with null configure action throws ArgumentNullException.
    /// </summary>
    [Test]
    public async Task EscalateTo_WithNull_ThrowsArgumentNullException()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        await Assert.That(() => builder.EscalateTo<SupervisorApprover>(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // C. Complete Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Complete marks the builder as terminal.
    /// </summary>
    [Test]
    public async Task Complete_MarksAsTerminal()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();
        builder.Then<LogFailureStep>();

        builder.Complete();

        await Assert.That(builder.IsTerminal).IsTrue();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsTerminal is false by default.
    /// </summary>
    [Test]
    public async Task IsTerminal_ByDefault_IsFalse()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        await Assert.That(builder.IsTerminal).IsFalse();
    }

    // =============================================================================
    // D. Build Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Build creates ApprovalEscalationDefinition.
    /// </summary>
    [Test]
    public async Task Build_CreatesEscalationDefinition()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        var definition = builder.Build();

        await Assert.That(definition).IsNotNull();
        await Assert.That(definition.EscalationId).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Build includes steps in definition.
    /// </summary>
    [Test]
    public async Task Build_IncludesSteps()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();
        builder.Then<LogFailureStep>();

        var definition = builder.Build();

        await Assert.That(definition.Steps).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Build includes nested approvals in definition.
    /// </summary>
    [Test]
    public async Task Build_IncludesNestedApprovals()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();
        builder.EscalateTo<SupervisorApprover>(approval =>
            approval.WithContext("For supervisor"));

        var definition = builder.Build();

        await Assert.That(definition.NestedApprovals).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Build includes IsTerminal flag in definition.
    /// </summary>
    [Test]
    public async Task Build_IncludesIsTerminalFlag()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();
        builder.Complete();

        var definition = builder.Build();

        await Assert.That(definition.IsTerminal).IsTrue();
    }

    // =============================================================================
    // E. Steps Collection Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Steps collection is empty by default.
    /// </summary>
    [Test]
    public async Task Steps_ByDefault_IsEmpty()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        await Assert.That(builder.Steps).IsEmpty();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that NestedApprovals collection is empty by default.
    /// </summary>
    [Test]
    public async Task NestedApprovals_ByDefault_IsEmpty()
    {
        var builder = new ApprovalEscalationBuilder<TestWorkflowState>();

        await Assert.That(builder.NestedApprovals).IsEmpty();
    }
}
