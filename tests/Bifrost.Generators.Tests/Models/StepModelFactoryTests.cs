// -----------------------------------------------------------------------
// <copyright file="StepModelFactoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Models;

/// <summary>
/// Unit tests for <see cref="StepModel.Create"/> factory method validation.
/// </summary>
public sealed class StepModelFactoryTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithValidParameters_ReturnsModel()
    {
        var stepName = "ValidateOrder";
        var stepTypeName = "MyCompany.Steps.ValidateOrderStep";

        var model = StepModel.Create(
            stepName: stepName,
            stepTypeName: stepTypeName);

        await Assert.That(model.StepName).IsEqualTo(stepName);
        await Assert.That(model.StepTypeName).IsEqualTo(stepTypeName);
        await Assert.That(model.LoopName).IsNull();
        await Assert.That(model.ValidationPredicate).IsNull();
        await Assert.That(model.ValidationErrorMessage).IsNull();
        await Assert.That(model.HasValidation).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithLoopName_ReturnsModelWithPhaseName()
    {
        var stepName = "ProcessItem";
        var stepTypeName = "MyCompany.Steps.ProcessItemStep";
        var loopName = "ItemLoop";

        var model = StepModel.Create(
            stepName: stepName,
            stepTypeName: stepTypeName,
            loopName: loopName);

        await Assert.That(model.LoopName).IsEqualTo(loopName);
        await Assert.That(model.PhaseName).IsEqualTo("ItemLoop_ProcessItem");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithValidation_ReturnsModelWithValidation()
    {
        var stepName = "ValidateOrder";
        var stepTypeName = "MyCompany.Steps.ValidateOrderStep";
        var validationPredicate = "state.TotalAmount > 0";
        var validationErrorMessage = "Order amount must be positive";

        var model = StepModel.Create(
            stepName: stepName,
            stepTypeName: stepTypeName,
            validationPredicate: validationPredicate,
            validationErrorMessage: validationErrorMessage);

        await Assert.That(model.ValidationPredicate).IsEqualTo(validationPredicate);
        await Assert.That(model.ValidationErrorMessage).IsEqualTo(validationErrorMessage);
        await Assert.That(model.HasValidation).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithNullStepName_ThrowsArgumentNullException()
    {
        string? stepName = null;
        var stepTypeName = "MyCompany.Steps.ValidateOrderStep";

        var exception = Assert.Throws<ArgumentNullException>(() =>
        {
            StepModel.Create(
                stepName: stepName!,
                stepTypeName: stepTypeName);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Hyphen is not valid in C# identifier
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithInvalidStepName_ThrowsArgumentException()
    {
        var stepName = "Invalid-Step";
        var stepTypeName = "MyCompany.Steps.ValidateOrderStep";

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StepModel.Create(
                stepName: stepName,
                stepTypeName: stepTypeName);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithEmptyStepTypeName_ThrowsArgumentException()
    {
        var stepName = "ValidateOrder";
        var stepTypeName = "";

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StepModel.Create(
                stepName: stepName,
                stepTypeName: stepTypeName);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Hyphen is not valid
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithInvalidLoopName_ThrowsArgumentException()
    {
        var stepName = "ValidateOrder";
        var stepTypeName = "MyCompany.Steps.ValidateOrderStep";
        var loopName = "Invalid-Loop";

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StepModel.Create(
                stepName: stepName,
                stepTypeName: stepTypeName,
                loopName: loopName);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithPredicateButNoMessage_ThrowsArgumentException()
    {
        var stepName = "ValidateOrder";
        var stepTypeName = "MyCompany.Steps.ValidateOrderStep";
        var validationPredicate = "state.TotalAmount > 0";
        string? validationErrorMessage = null;

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StepModel.Create(
                stepName: stepName,
                stepTypeName: stepTypeName,
                validationPredicate: validationPredicate,
                validationErrorMessage: validationErrorMessage);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Create_WithMessageButNoPredicate_ThrowsArgumentException()
    {
        var stepName = "ValidateOrder";
        var stepTypeName = "MyCompany.Steps.ValidateOrderStep";
        string? validationPredicate = null;
        var validationErrorMessage = "Order amount must be positive";

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StepModel.Create(
                stepName: stepName,
                stepTypeName: stepTypeName,
                validationPredicate: validationPredicate,
                validationErrorMessage: validationErrorMessage);
        });

        await Assert.That(exception).IsNotNull();
    }
}
