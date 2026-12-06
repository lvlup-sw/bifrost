// =============================================================================
// <copyright file="WorkflowBuilderInstanceNameTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Builders;

/// <summary>
/// TDD Cycle 5: Tests for instance name support in workflow builder DSL.
/// Instance names enable reusing the same step type in fork/branch paths
/// with distinct identities for phase tracking and duplicate detection.
/// </summary>
[Property("Category", "Unit")]
public class WorkflowBuilderInstanceNameTests
{
    // =============================================================================
    // A. Then Instance Name Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Then with instance name stores the name in the step definition.
    /// </summary>
    [Test]
    public async Task Then_WithInstanceName_StoresNameInDefinition()
    {
        var definition = Workflow<TestWorkflowState>.Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>("CustomProcessing")
            .Finally<CompleteStep>();

        var processStep = definition.Steps.First(s => s.StepType == typeof(ProcessStep));
        await Assert.That(processStep.InstanceName).IsEqualTo("CustomProcessing");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Then without instance name leaves InstanceName as null.
    /// </summary>
    [Test]
    public async Task Then_WithoutInstanceName_InstanceNameIsNull()
    {
        var definition = Workflow<TestWorkflowState>.Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>()
            .Finally<CompleteStep>();

        var processStep = definition.Steps.First(s => s.StepType == typeof(ProcessStep));
        await Assert.That(processStep.InstanceName).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Then with instance name returns builder for fluent chaining.
    /// </summary>
    [Test]
    public async Task Then_WithInstanceName_ReturnsBuilder()
    {
        var builder = Workflow<TestWorkflowState>.Create("test-workflow")
            .StartWith<ValidateStep>();

        var result = builder.Then<ProcessStep>("Named");

        await Assert.That(result).IsNotNull();
        await Assert.That(result).IsTypeOf<IWorkflowBuilder<TestWorkflowState>>();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that multiple Then calls can use different instance names.
    /// </summary>
    [Test]
    public async Task Then_MultipleInstanceNames_StoresDistinctNames()
    {
        var definition = Workflow<TestWorkflowState>.Create("test-workflow")
            .StartWith<ValidateStep>()
            .Then<ProcessStep>("FirstProcess")
            .Then<NotifyStep>("NotifyAdmin")
            .Finally<CompleteStep>();

        var processStep = definition.Steps.First(s => s.StepType == typeof(ProcessStep));
        var notifyStep = definition.Steps.First(s => s.StepType == typeof(NotifyStep));

        await Assert.That(processStep.InstanceName).IsEqualTo("FirstProcess");
        await Assert.That(notifyStep.InstanceName).IsEqualTo("NotifyAdmin");
    }

    // =============================================================================
    // B. StartWith Instance Name Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that StartWith with instance name stores the name in the step definition.
    /// </summary>
    [Test]
    public async Task StartWith_WithInstanceName_StoresNameInDefinition()
    {
        var definition = Workflow<TestWorkflowState>.Create("test-workflow")
            .StartWith<ValidateStep>("InitialValidation")
            .Finally<CompleteStep>();

        var validateStep = definition.Steps.First(s => s.StepType == typeof(ValidateStep));
        await Assert.That(validateStep.InstanceName).IsEqualTo("InitialValidation");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that StartWith without instance name leaves InstanceName as null.
    /// </summary>
    [Test]
    public async Task StartWith_WithoutInstanceName_InstanceNameIsNull()
    {
        var definition = Workflow<TestWorkflowState>.Create("test-workflow")
            .StartWith<ValidateStep>()
            .Finally<CompleteStep>();

        var validateStep = definition.Steps.First(s => s.StepType == typeof(ValidateStep));
        await Assert.That(validateStep.InstanceName).IsNull();
    }

    // =============================================================================
    // C. StepDefinition.Create Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert
    //
    // Still derives from type

    /// <summary>
    /// Verifies that StepDefinition.Create with instance name sets the property.
    /// </summary>
    [Test]
    public async Task StepDefinitionCreate_WithInstanceName_SetsProperty()
    {
        var stepDef = StepDefinition.Create(typeof(ValidateStep), instanceName: "CustomInstance");

        await Assert.That(stepDef.InstanceName).IsEqualTo("CustomInstance");
        await Assert.That(stepDef.StepName).IsEqualTo("Validate");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that StepDefinition.Create without instance name leaves it null.
    /// </summary>
    [Test]
    public async Task StepDefinitionCreate_WithoutInstanceName_PropertyIsNull()
    {
        var stepDef = StepDefinition.Create(typeof(ValidateStep));

        await Assert.That(stepDef.InstanceName).IsNull();
    }
}
