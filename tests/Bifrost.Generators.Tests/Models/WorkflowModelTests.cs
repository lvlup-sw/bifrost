// -----------------------------------------------------------------------
// <copyright file="WorkflowModelTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Models;

/// <summary>
/// Unit tests for the <see cref="WorkflowModel"/> record.
/// </summary>
[Property("Category", "Unit")]
public class WorkflowModelTests
{
    // =============================================================================
    // A. Version Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Version defaults to 1 when not specified.
    /// </summary>
    [Test]
    public async Task Version_WhenNotSpecified_DefaultsToOne()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1", "Step2"]);

        await Assert.That(model.Version).IsEqualTo(1);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Version can be set explicitly.
    /// </summary>
    [Test]
    public async Task Version_WhenSpecified_RetainsValue()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Version: 3);

        await Assert.That(model.Version).IsEqualTo(3);
    }

    // =============================================================================
    // B. SagaClassName Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that SagaClassName for version 1 does not include version suffix.
    /// </summary>
    [Test]
    public async Task SagaClassName_WhenVersionIsOne_ReturnsNameWithoutSuffix()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Version: 1);

        await Assert.That(model.SagaClassName).IsEqualTo("ProcessOrderSaga");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that SagaClassName for version 2 includes version suffix.
    /// </summary>
    [Test]
    public async Task SagaClassName_WhenVersionIsTwo_ReturnsNameWithV2Suffix()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Version: 2);

        await Assert.That(model.SagaClassName).IsEqualTo("ProcessOrderSagaV2");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that SagaClassName for higher versions includes correct suffix.
    /// </summary>
    [Test]
    public async Task SagaClassName_WhenVersionIsHigher_ReturnsNameWithCorrectSuffix()
    {
        var model = new WorkflowModel(
            WorkflowName: "iterative-refinement",
            PascalName: "IterativeRefinement",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Version: 5);

        await Assert.That(model.SagaClassName).IsEqualTo("IterativeRefinementSagaV5");
    }

    // =============================================================================
    // C. PhaseEnumName Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that PhaseEnumName is derived correctly from PascalName.
    /// </summary>
    [Test]
    public async Task PhaseEnumName_ReturnsCorrectDerivedName()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.PhaseEnumName).IsEqualTo("ProcessOrderPhase");
    }

    // =============================================================================
    // D. Record Properties Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that all properties are correctly set.
    /// </summary>
    [Test]
    public async Task Constructor_SetsAllPropertiesCorrectly()
    {
        var stepNames = new List<string> { "ValidateOrder", "ProcessPayment" };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: stepNames,
            StateTypeName: "OrderState",
            Version: 2);

        await Assert.That(model.WorkflowName).IsEqualTo("process-order");
        await Assert.That(model.PascalName).IsEqualTo("ProcessOrder");
        await Assert.That(model.Namespace).IsEqualTo("TestNamespace");
        await Assert.That(model.StepNames).IsEquivalentTo(stepNames);
        await Assert.That(model.StateTypeName).IsEqualTo("OrderState");
        await Assert.That(model.Version).IsEqualTo(2);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that StateTypeName defaults to null.
    /// </summary>
    [Test]
    public async Task StateTypeName_WhenNotSpecified_DefaultsToNull()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.StateTypeName).IsNull();
    }

    // =============================================================================
    // E. ReducerTypeName Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that ReducerTypeName is computed from StateTypeName.
    /// </summary>
    [Test]
    public async Task ReducerTypeName_WhenStateTypeNameIsSet_ReturnsReducerName()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            StateTypeName: "OrderState");

        await Assert.That(model.ReducerTypeName).IsEqualTo("OrderStateReducer");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that ReducerTypeName returns null when StateTypeName is null.
    /// </summary>
    [Test]
    public async Task ReducerTypeName_WhenStateTypeNameIsNull_ReturnsNull()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.ReducerTypeName).IsNull();
    }

    // =============================================================================
    // F. Steps Collection Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Steps collection defaults to null when not specified.
    /// </summary>
    [Test]
    public async Task Steps_WhenNotSpecified_DefaultsToNull()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.Steps).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Steps collection retains provided StepModels.
    /// </summary>
    [Test]
    public async Task Steps_WhenSpecified_ContainsStepModels()
    {
        var steps = new List<StepModel>
        {
            new("ValidateOrder", "TestNamespace.ValidateOrder"),
            new("ProcessPayment", "TestNamespace.ProcessPayment"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            Steps: steps);

        await Assert.That(model.Steps).IsNotNull();
        await Assert.That(model.Steps!.Count).IsEqualTo(2);
        await Assert.That(model.Steps[0].StepName).IsEqualTo("ValidateOrder");
        await Assert.That(model.Steps[0].StepTypeName).IsEqualTo("TestNamespace.ValidateOrder");
        await Assert.That(model.Steps[1].StepName).IsEqualTo("ProcessPayment");
        await Assert.That(model.Steps[1].StepTypeName).IsEqualTo("TestNamespace.ProcessPayment");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Steps collection preserves step type names correctly.
    /// </summary>
    [Test]
    public async Task Steps_PreservesFullyQualifiedTypeNames()
    {
        var steps = new List<StepModel>
        {
            new("SendConfirmation", "MyApp.Workflows.Steps.SendConfirmation"),
        };

        var model = new WorkflowModel(
            WorkflowName: "notify",
            PascalName: "Notify",
            Namespace: "TestNamespace",
            StepNames: ["SendConfirmation"],
            Steps: steps);

        await Assert.That(model.Steps![0].StepTypeName)
            .IsEqualTo("MyApp.Workflows.Steps.SendConfirmation");
    }

    // =============================================================================
    // G. Loops Collection Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Loops collection defaults to null when not specified.
    /// </summary>
    [Test]
    public async Task Loops_WhenNotSpecified_DefaultsToNull()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.Loops).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Loops collection retains provided LoopModels.
    /// </summary>
    [Test]
    public async Task Loops_WhenSpecified_ContainsLoopModels()
    {
        var loops = new List<LoopModel>
        {
            new(
                LoopName: "Refinement",
                ConditionId: "ProcessClaim-Refinement",
                MaxIterations: 5,
                BodySteps:
                [
                    StepModel.Create("Refinement_CritiqueStep", "TestNamespace.Refinement_CritiqueStep"),
                    StepModel.Create("Refinement_RefineStep", "TestNamespace.Refinement_RefineStep"),
                ],
                ContinuationStepName: "PublishResult",
                ParentLoopName: null),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-claim",
            PascalName: "ProcessClaim",
            Namespace: "TestNamespace",
            StepNames: ["Refinement_CritiqueStep", "Refinement_RefineStep", "PublishResult"],
            Loops: loops);

        await Assert.That(model.Loops).IsNotNull();
        await Assert.That(model.Loops!.Count).IsEqualTo(1);
        await Assert.That(model.Loops[0].LoopName).IsEqualTo("Refinement");
        await Assert.That(model.Loops[0].MaxIterations).IsEqualTo(5);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasLoops returns true when Loops collection is non-empty.
    /// </summary>
    [Test]
    public async Task HasLoops_WhenLoopsExist_ReturnsTrue()
    {
        var loops = new List<LoopModel>
        {
            new("Refinement", "ProcessClaim-Refinement", 5, [StepModel.Create("Refinement_Step", "TestNamespace.Refinement_Step")], "Done", null),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-claim",
            PascalName: "ProcessClaim",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Loops: loops);

        await Assert.That(model.HasLoops).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasLoops returns false when Loops is null.
    /// </summary>
    [Test]
    public async Task HasLoops_WhenLoopsNull_ReturnsFalse()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.HasLoops).IsFalse();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasLoops returns false when Loops is empty.
    /// </summary>
    [Test]
    public async Task HasLoops_WhenLoopsEmpty_ReturnsFalse()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Loops: []);

        await Assert.That(model.HasLoops).IsFalse();
    }

    // =============================================================================
    // H. Branches Collection Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that Branches collection defaults to null when not specified.
    /// </summary>
    [Test]
    public async Task Branches_WhenNotSpecified_DefaultsToNull()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.Branches).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Branches collection retains provided BranchModels.
    /// </summary>
    [Test]
    public async Task Branches_WhenSpecified_ContainsBranchModels()
    {
        var cases = new List<BranchCaseModel>
        {
            new("OrderStatus.Approved", "Approved", ["ProcessPayment"], false),
            new("OrderStatus.Rejected", "Rejected", ["NotifyRejection"], true),
        };

        var branches = new List<BranchModel>
        {
            new(
                BranchId: "ProcessOrder-Status",
                PreviousStepName: "ValidateOrder",
                DiscriminatorPropertyPath: "Status",
                DiscriminatorTypeName: "OrderStatus",
                IsEnumDiscriminator: true,
                IsMethodDiscriminator: false,
                Cases: cases,
                RejoinStepName: "Complete"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "Approved_ProcessPayment", "Rejected_NotifyRejection", "Complete"],
            Branches: branches);

        await Assert.That(model.Branches).IsNotNull();
        await Assert.That(model.Branches!.Count).IsEqualTo(1);
        await Assert.That(model.Branches[0].BranchId).IsEqualTo("ProcessOrder-Status");
        await Assert.That(model.Branches[0].Cases).HasCount().EqualTo(2);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasBranches returns true when Branches collection is non-empty.
    /// </summary>
    [Test]
    public async Task HasBranches_WhenBranchesExist_ReturnsTrue()
    {
        var branches = new List<BranchModel>
        {
            new("ProcessOrder-Status", "ValidateOrder", "Status", "OrderStatus", true, false, [], "Complete"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Branches: branches);

        await Assert.That(model.HasBranches).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasBranches returns false when Branches is null.
    /// </summary>
    [Test]
    public async Task HasBranches_WhenBranchesNull_ReturnsFalse()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"]);

        await Assert.That(model.HasBranches).IsFalse();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasBranches returns false when Branches is empty.
    /// </summary>
    [Test]
    public async Task HasBranches_WhenBranchesEmpty_ReturnsFalse()
    {
        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Branches: []);

        await Assert.That(model.HasBranches).IsFalse();
    }

    // =============================================================================
    // I. Combined Loops and Branches Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WorkflowModel can have both loops and branches.
    /// </summary>
    [Test]
    public async Task Constructor_WithLoopsAndBranches_RetainsBoth()
    {
        var loops = new List<LoopModel>
        {
            new("Refinement", "Workflow-Refinement", 3, [StepModel.Create("Refinement_Step", "TestNamespace.Refinement_Step")], "Done", null),
        };

        var branches = new List<BranchModel>
        {
            new("Workflow-Status", "ValidateOrder", "Status", "OrderStatus", true, false, [], "Complete"),
        };

        var model = new WorkflowModel(
            WorkflowName: "complex-workflow",
            PascalName: "ComplexWorkflow",
            Namespace: "TestNamespace",
            StepNames: ["Step1"],
            Loops: loops,
            Branches: branches);

        await Assert.That(model.HasLoops).IsTrue();
        await Assert.That(model.HasBranches).IsTrue();
        await Assert.That(model.Loops!.Count).IsEqualTo(1);
        await Assert.That(model.Branches!.Count).IsEqualTo(1);
    }

    // =============================================================================
    // J. HasAnyValidation Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasAnyValidation returns true when at least one step has validation.
    /// </summary>
    [Test]
    public async Task HasAnyValidation_WithValidatedStep_ReturnsTrue()
    {
        var steps = new List<StepModel>
        {
            new("ValidateOrder", "TestNamespace.ValidateOrder"),
            new("ProcessPayment", "TestNamespace.ProcessPayment", ValidationPredicate: "state.Total > 0", ValidationErrorMessage: "Total must be positive"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            Steps: steps);

        await Assert.That(model.HasAnyValidation).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that HasAnyValidation returns false when no steps have validation.
    /// </summary>
    [Test]
    public async Task HasAnyValidation_WithoutValidation_ReturnsFalse()
    {
        var steps = new List<StepModel>
        {
            new("ValidateOrder", "TestNamespace.ValidateOrder"),
            new("ProcessPayment", "TestNamespace.ProcessPayment"),
        };

        var model = new WorkflowModel(
            WorkflowName: "process-order",
            PascalName: "ProcessOrder",
            Namespace: "TestNamespace",
            StepNames: ["ValidateOrder", "ProcessPayment"],
            Steps: steps);

        await Assert.That(model.HasAnyValidation).IsFalse();
    }
}
