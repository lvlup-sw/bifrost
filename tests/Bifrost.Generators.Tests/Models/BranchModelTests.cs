// -----------------------------------------------------------------------
// <copyright file="BranchModelTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Models;

/// <summary>
/// Unit tests for <see cref="BranchModel"/> and <see cref="BranchCaseModel"/> records.
/// </summary>
[Property("Category", "Unit")]
public class BranchModelTests
{
    // =============================================================================
    // A. BranchCaseModel Constructor Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchCaseModel can be created with valid parameters.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_Constructor_WithValidParameters_CreatesModel()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Approved",
            BranchPathPrefix: "Approved",
            StepNames: ["ProcessPayment", "ShipOrder"],
            IsTerminal: false);

        await Assert.That(model.CaseValueLiteral).IsEqualTo("OrderStatus.Approved");
        await Assert.That(model.BranchPathPrefix).IsEqualTo("Approved");
        await Assert.That(model.StepNames).HasCount().EqualTo(2);
        await Assert.That(model.IsTerminal).IsFalse();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that terminal BranchCaseModel has IsTerminal set to true.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_Constructor_TerminalCase_SetsIsTerminal()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Rejected",
            BranchPathPrefix: "Rejected",
            StepNames: ["NotifyRejection"],
            IsTerminal: true);

        await Assert.That(model.IsTerminal).IsTrue();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchCaseModel supports string discriminator values.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_Constructor_StringDiscriminator_CapturesLiteral()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "\"premium\"",
            BranchPathPrefix: "Premium",
            StepNames: ["ApplyPremiumDiscount"],
            IsTerminal: false);

        await Assert.That(model.CaseValueLiteral).IsEqualTo("\"premium\"");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchCaseModel supports integer discriminator values.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_Constructor_IntDiscriminator_CapturesLiteral()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "1",
            BranchPathPrefix: "Priority1",
            StepNames: ["ProcessUrgent"],
            IsTerminal: false);

        await Assert.That(model.CaseValueLiteral).IsEqualTo("1");
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchCaseModel supports boolean discriminator values.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_Constructor_BoolDiscriminator_CapturesLiteral()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "true",
            BranchPathPrefix: "Enabled",
            StepNames: ["ProcessEnabled"],
            IsTerminal: false);

        await Assert.That(model.CaseValueLiteral).IsEqualTo("true");
    }

    // =============================================================================
    // B. BranchCaseModel Computed Properties Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that FirstStepName returns the first step in the branch path.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_FirstStepName_ReturnsFirstStep()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Approved",
            BranchPathPrefix: "Approved",
            StepNames: ["ProcessPayment", "ShipOrder", "Complete"],
            IsTerminal: false);

        await Assert.That(model.FirstStepName).IsEqualTo("ProcessPayment");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that LastStepName returns the last step in the branch path.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_LastStepName_ReturnsLastStep()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Approved",
            BranchPathPrefix: "Approved",
            StepNames: ["ProcessPayment", "ShipOrder", "Complete"],
            IsTerminal: false);

        await Assert.That(model.LastStepName).IsEqualTo("Complete");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that FirstStepName equals LastStepName for single-step branches.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_SingleStep_FirstAndLastAreEqual()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Rejected",
            BranchPathPrefix: "Rejected",
            StepNames: ["NotifyRejection"],
            IsTerminal: true);

        await Assert.That(model.FirstStepName).IsEqualTo("NotifyRejection");
        await Assert.That(model.LastStepName).IsEqualTo("NotifyRejection");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that FirstStepName throws when StepNames is empty.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_EmptyStepNames_FirstStepName_ThrowsInvalidOperationException()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Approved",
            BranchPathPrefix: "Approved",
            StepNames: [],
            IsTerminal: false);

        await Assert.That(() => _ = model.FirstStepName)
            .Throws<InvalidOperationException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that LastStepName throws when StepNames is empty.
    /// </summary>
    [Test]
    public async Task BranchCaseModel_EmptyStepNames_LastStepName_ThrowsInvalidOperationException()
    {
        var model = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Approved",
            BranchPathPrefix: "Approved",
            StepNames: [],
            IsTerminal: false);

        await Assert.That(() => _ = model.LastStepName)
            .Throws<InvalidOperationException>();
    }

    // =============================================================================
    // C. BranchModel Constructor Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchModel can be created with valid enum discriminator.
    /// </summary>
    [Test]
    public async Task BranchModel_Constructor_WithEnumDiscriminator_CreatesModel()
    {
        var cases = new List<BranchCaseModel>
        {
            new("OrderStatus.Approved", "Approved", ["ProcessPayment"], false),
            new("OrderStatus.Rejected", "Rejected", ["NotifyRejection"], true),
        };

        var model = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: "Complete");

        await Assert.That(model.BranchId).IsEqualTo("ProcessOrder-OrderStatus");
        await Assert.That(model.PreviousStepName).IsEqualTo("ValidateOrder");
        await Assert.That(model.DiscriminatorPropertyPath).IsEqualTo("Status");
        await Assert.That(model.DiscriminatorTypeName).IsEqualTo("OrderStatus");
        await Assert.That(model.IsEnumDiscriminator).IsTrue();
        await Assert.That(model.Cases).HasCount().EqualTo(2);
        await Assert.That(model.RejoinStepName).IsEqualTo("Complete");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchModel supports string discriminator type.
    /// </summary>
    [Test]
    public async Task BranchModel_Constructor_WithStringDiscriminator_CreatesModel()
    {
        var cases = new List<BranchCaseModel>
        {
            new("\"premium\"", "Premium", ["ApplyPremiumDiscount"], false),
            new("\"standard\"", "Standard", ["ApplyStandardRate"], false),
        };

        var model = new BranchModel(
            BranchId: "ProcessOrder-CustomerType",
            PreviousStepName: "IdentifyCustomer",
            DiscriminatorPropertyPath: "CustomerType",
            DiscriminatorTypeName: "string",
            IsEnumDiscriminator: false,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: "Checkout");

        await Assert.That(model.DiscriminatorTypeName).IsEqualTo("string");
        await Assert.That(model.IsEnumDiscriminator).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchModel supports nested property path discriminator.
    /// </summary>
    [Test]
    public async Task BranchModel_Constructor_WithNestedPropertyPath_CreatesModel()
    {
        var cases = new List<BranchCaseModel>
        {
            new("ShippingMethod.Express", "Express", ["ProcessExpress"], false),
            new("ShippingMethod.Standard", "Standard", ["ProcessStandard"], false),
        };

        var model = new BranchModel(
            BranchId: "ProcessOrder-ShippingMethod",
            PreviousStepName: "SelectShipping",
            DiscriminatorPropertyPath: "Order.ShippingMethod",
            DiscriminatorTypeName: "ShippingMethod",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: "Ship");

        await Assert.That(model.DiscriminatorPropertyPath).IsEqualTo("Order.ShippingMethod");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that BranchModel with null RejoinStepName indicates no convergence.
    /// </summary>
    [Test]
    public async Task BranchModel_Constructor_WithNullRejoinStep_IsTerminalBranch()
    {
        var cases = new List<BranchCaseModel>
        {
            new("true", "Enabled", ["ProcessEnabled"], true),
            new("false", "Disabled", ["Skip"], true),
        };

        var model = new BranchModel(
            BranchId: "ProcessOrder-IsEnabled",
            PreviousStepName: "CheckEnabled",
            DiscriminatorPropertyPath: "IsEnabled",
            DiscriminatorTypeName: "bool",
            IsEnumDiscriminator: false,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: null);

        await Assert.That(model.RejoinStepName).IsNull();
    }

    // =============================================================================
    // D. BranchModel Computed Properties Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that BranchHandlerMethodName is derived correctly from property path.
    /// </summary>
    [Test]
    public async Task BranchModel_BranchHandlerMethodName_ReturnsCorrectName()
    {
        var model = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: [],
            RejoinStepName: "Complete");

        await Assert.That(model.BranchHandlerMethodName).IsEqualTo("RouteByStatus");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that BranchHandlerMethodName for nested path removes dots.
    /// </summary>
    [Test]
    public async Task BranchModel_BranchHandlerMethodName_NestedPath_RemovesDots()
    {
        var model = new BranchModel(
            BranchId: "ProcessOrder-OrderShippingMethod",
            PreviousStepName: "SelectShipping",
            DiscriminatorPropertyPath: "Order.ShippingMethod",
            DiscriminatorTypeName: "ShippingMethod",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: [],
            RejoinStepName: "Ship");

        await Assert.That(model.BranchHandlerMethodName).IsEqualTo("RouteByOrderShippingMethod");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that HasRejoinPoint returns true when RejoinStepName is set.
    /// </summary>
    [Test]
    public async Task BranchModel_HasRejoinPoint_WhenRejoinStepSet_ReturnsTrue()
    {
        var model = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: [],
            RejoinStepName: "Complete");

        await Assert.That(model.HasRejoinPoint).IsTrue();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that HasRejoinPoint returns false when RejoinStepName is null.
    /// </summary>
    [Test]
    public async Task BranchModel_HasRejoinPoint_WhenRejoinStepNull_ReturnsFalse()
    {
        var model = new BranchModel(
            BranchId: "ProcessOrder-IsEnabled",
            PreviousStepName: "CheckEnabled",
            DiscriminatorPropertyPath: "IsEnabled",
            DiscriminatorTypeName: "bool",
            IsEnumDiscriminator: false,
            IsMethodDiscriminator: false,
            Cases: [],
            RejoinStepName: null);

        await Assert.That(model.HasRejoinPoint).IsFalse();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that AllCasesTerminal returns true when all cases are terminal.
    /// </summary>
    [Test]
    public async Task BranchModel_AllCasesTerminal_WhenAllTerminal_ReturnsTrue()
    {
        var cases = new List<BranchCaseModel>
        {
            new("OrderStatus.Approved", "Approved", ["ProcessPayment"], true),
            new("OrderStatus.Rejected", "Rejected", ["NotifyRejection"], true),
        };

        var model = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: null);

        await Assert.That(model.AllCasesTerminal).IsTrue();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that AllCasesTerminal returns false when any case is non-terminal.
    /// </summary>
    [Test]
    public async Task BranchModel_AllCasesTerminal_WhenSomeNonTerminal_ReturnsFalse()
    {
        var cases = new List<BranchCaseModel>
        {
            new("OrderStatus.Approved", "Approved", ["ProcessPayment"], false),
            new("OrderStatus.Rejected", "Rejected", ["NotifyRejection"], true),
        };

        var model = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: "Complete");

        await Assert.That(model.AllCasesTerminal).IsFalse();
    }

    // =============================================================================
    // E. Record Equality Tests
    // =============================================================================

    // Arrange - use same list instance for value equality
    //
    // Assert

    /// <summary>
    /// Verifies that BranchCaseModel has value equality for primitive properties.
    /// </summary>
    /// <remarks>
    /// Records compare collection properties by reference, not content.
    /// This test verifies equality when sharing the same collection instance.
    /// </remarks>
    [Test]
    public async Task BranchCaseModel_IsValueEqual()
    {
        IReadOnlyList<string> sharedSteps = ["ProcessPayment"];

        var model1 = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Approved",
            BranchPathPrefix: "Approved",
            StepNames: sharedSteps,
            IsTerminal: false);

        var model2 = new BranchCaseModel(
            CaseValueLiteral: "OrderStatus.Approved",
            BranchPathPrefix: "Approved",
            StepNames: sharedSteps,
            IsTerminal: false);

        await Assert.That(model1).IsEqualTo(model2);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that BranchModel is a record with value equality.
    /// </summary>
    [Test]
    public async Task BranchModel_IsValueEqual()
    {
        var cases = new List<BranchCaseModel>
        {
            new("OrderStatus.Approved", "Approved", ["ProcessPayment"], false),
        };

        var model1 = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: "Complete");

        var model2 = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: cases,
            RejoinStepName: "Complete");

        await Assert.That(model1).IsEqualTo(model2);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that BranchModels with different values are not equal.
    /// </summary>
    [Test]
    public async Task BranchModel_DifferentValues_AreNotEqual()
    {
        var model1 = new BranchModel(
            BranchId: "ProcessOrder-OrderStatus",
            PreviousStepName: "ValidateOrder",
            DiscriminatorPropertyPath: "Status",
            DiscriminatorTypeName: "OrderStatus",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: [],
            RejoinStepName: "Complete");

        var model2 = new BranchModel(
            BranchId: "ProcessOrder-ShippingMethod",
            PreviousStepName: "SelectShipping",
            DiscriminatorPropertyPath: "Method",
            DiscriminatorTypeName: "ShippingMethod",
            IsEnumDiscriminator: true,
            IsMethodDiscriminator: false,
            Cases: [],
            RejoinStepName: "Ship");

        await Assert.That(model1).IsNotEqualTo(model2);
    }
}
