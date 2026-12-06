// -----------------------------------------------------------------------
// <copyright file="StepModelContextTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Models;

/// <summary>
/// Unit tests for the <see cref="StepModel"/> Context property extension.
/// </summary>
[Property("Category", "Unit")]
public class StepModelContextTests
{
    // =============================================================================
    // A. StepModel Context Property Tests (Task A4)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StepModel with context stores the ContextModel.
    /// </summary>
    [Test]
    public async Task StepModel_WithContext_StoresContextModel()
    {
        var contextSources = new ContextSourceModel[]
        {
            new LiteralContextSourceModel("You are a helpful assistant."),
        };
        var context = new ContextModel(contextSources);

        var model = StepModel.Create(
            stepName: "ProcessQuery",
            stepTypeName: "TestNamespace.ProcessQuery",
            context: context);

        await Assert.That(model.Context).IsNotNull();
        await Assert.That(model.Context!.Sources).HasCount(1);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that StepModel without context has null Context property.
    /// </summary>
    [Test]
    public async Task StepModel_WithoutContext_ContextIsNull()
    {
        var model = StepModel.Create(
            stepName: "ProcessQuery",
            stepTypeName: "TestNamespace.ProcessQuery");

        await Assert.That(model.Context).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ContextModel with sources stores the sources list.
    /// </summary>
    [Test]
    public async Task ContextModel_WithSources_StoresSourcesList()
    {
        var sources = new ContextSourceModel[]
        {
            new LiteralContextSourceModel("System prompt"),
            new StateContextSourceModel("CustomerName", "string", "state.CustomerName"),
        };

        var context = new ContextModel(sources);

        await Assert.That(context.Sources).HasCount(2);
        await Assert.That(context.Sources[0]).IsTypeOf<LiteralContextSourceModel>();
        await Assert.That(context.Sources[1]).IsTypeOf<StateContextSourceModel>();
    }
}
