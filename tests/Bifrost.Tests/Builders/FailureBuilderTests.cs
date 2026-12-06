// =============================================================================
// <copyright file="FailureBuilderTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Builders;

/// <summary>
/// Unit tests for <see cref="FailureBuilder{TState}"/> fluent builder.
/// </summary>
/// <remarks>
/// Tests verify:
/// <list type="bullet">
///   <item><description>Then adds steps to failure path</description></item>
///   <item><description>Complete marks the path as terminal</description></item>
///   <item><description>Steps collection is properly maintained</description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public class FailureBuilderTests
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
        var builder = new FailureBuilder<TestWorkflowState>();

        var result = builder.Then<LogFailureStep>();

        await Assert.That(result).IsNotNull();
        await Assert.That(result).IsTypeOf<IFailureBuilder<TestWorkflowState>>();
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
        var builder = new FailureBuilder<TestWorkflowState>();

        builder.Then<LogFailureStep>();

        await Assert.That(builder.Steps).HasCount().EqualTo(1);
        await Assert.That(builder.Steps[0].StepType).IsEqualTo(typeof(LogFailureStep));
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
        var builder = new FailureBuilder<TestWorkflowState>();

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
        var builder = new FailureBuilder<TestWorkflowState>();

        builder
            .Then<LogFailureStep>()
            .Then<NotifyAdminStep>();

        await Assert.That(builder.Steps[0].StepType).IsEqualTo(typeof(LogFailureStep));
        await Assert.That(builder.Steps[1].StepType).IsEqualTo(typeof(NotifyAdminStep));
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
        var builder = new FailureBuilder<TestWorkflowState>();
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
        var builder = new FailureBuilder<TestWorkflowState>();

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
        var builder = new FailureBuilder<TestWorkflowState>();

        builder
            .Then<LogFailureStep>()
            .Then<NotifyAdminStep>();
        builder.Complete();

        await Assert.That(builder.IsTerminal).IsTrue();
        await Assert.That(builder.Steps).HasCount().EqualTo(2);
    }

    // =============================================================================
    // C. Steps Collection Tests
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
        var builder = new FailureBuilder<TestWorkflowState>();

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
        var builder = new FailureBuilder<TestWorkflowState>();
        builder.Then<LogFailureStep>();

        var steps = builder.Steps;

        await Assert.That(steps).IsTypeOf<IReadOnlyList<StepDefinition>>();
    }
}
