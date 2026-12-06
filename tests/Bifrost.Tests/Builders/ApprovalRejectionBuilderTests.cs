// =============================================================================
// <copyright file="ApprovalRejectionBuilderTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Builders;

/// <summary>
/// Unit tests for <see cref="ApprovalRejectionBuilder{TState}"/> fluent builder.
/// </summary>
/// <remarks>
/// Tests verify:
/// <list type="bullet">
///   <item><description>Then adds steps to rejection path</description></item>
///   <item><description>Complete marks rejection handler as terminal</description></item>
///   <item><description>Build creates ApprovalRejectionDefinition</description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public class ApprovalRejectionBuilderTests
{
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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

        var result = builder.Then<NotifyAdminStep>();

        await Assert.That(result).IsNotNull();
        await Assert.That(result).IsTypeOf<IApprovalRejectionBuilder<TestWorkflowState>>();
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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

        var result = builder
            .Then<LogFailureStep>()
            .Then<NotifyAdminStep>()
            .Then<RefundStep>();

        await Assert.That(result).IsNotNull();
        await Assert.That(builder.Steps).HasCount().EqualTo(3);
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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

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
    /// occurrence-scoped ontology action onto the rejection step definition.
    /// </summary>
    [Test]
    public async Task Then_WithConfiguration_PreservesConfigurationAndAction()
    {
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();
        var action = new WorkflowActionReference("orders", "Order", "reject");

        var result = builder.Then<NotifyAdminStep>(step => step
            .WithRetry(3)
            .Performs(action));

        await Assert.That(result).IsTypeOf<IApprovalRejectionBuilder<TestWorkflowState>>();
        await Assert.That(builder.Steps).HasCount().EqualTo(1);
        await Assert.That(builder.Steps[0].Configuration!.Retry!.MaxAttempts).IsEqualTo(3);
        await Assert.That(builder.Steps[0].Action).IsEqualTo(action);
    }

    /// <summary>
    /// Verifies that the configured overload rejects a null callback.
    /// </summary>
    [Test]
    public async Task Then_WithNullConfiguration_ThrowsArgumentNullException()
    {
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

        await Assert.That(() => builder.Then<NotifyAdminStep>(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. Complete Tests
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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();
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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

        await Assert.That(builder.IsTerminal).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Complete can be called after Then chain.
    /// </summary>
    [Test]
    public async Task Complete_AfterThenChain_MarksAsTerminal()
    {
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

        builder
            .Then<LogFailureStep>()
            .Then<NotifyAdminStep>();
        builder.Complete();

        await Assert.That(builder.IsTerminal).IsTrue();
        await Assert.That(builder.Steps).HasCount().EqualTo(2);
    }

    // =============================================================================
    // C. Build Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Build creates ApprovalRejectionDefinition.
    /// </summary>
    [Test]
    public async Task Build_CreatesRejectionDefinition()
    {
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

        var definition = builder.Build();

        await Assert.That(definition).IsNotNull();
        await Assert.That(definition.RejectionHandlerId).IsNotNull();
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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();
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
    /// Verifies that Build includes IsTerminal flag in definition.
    /// </summary>
    [Test]
    public async Task Build_IncludesIsTerminalFlag()
    {
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();
        builder.Complete();

        var definition = builder.Build();

        await Assert.That(definition.IsTerminal).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Build with non-terminal handler has IsTerminal false.
    /// </summary>
    [Test]
    public async Task Build_WithNonTerminal_HasIsTerminalFalse()
    {
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();
        builder.Then<LogFailureStep>();

        var definition = builder.Build();

        await Assert.That(definition.IsTerminal).IsFalse();
    }

    // =============================================================================
    // D. Steps Collection Tests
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
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();

        await Assert.That(builder.Steps).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Steps collection is read-only.
    /// </summary>
    [Test]
    public async Task Steps_ReturnsReadOnlyCollection()
    {
        var builder = new ApprovalRejectionBuilder<TestWorkflowState>();
        builder.Then<LogFailureStep>();

        var steps = builder.Steps;

        await Assert.That(steps).IsTypeOf<IReadOnlyList<StepDefinition>>();
    }
}
