// -----------------------------------------------------------------------
// <copyright file="ContextSourceModelTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Models;

/// <summary>
/// Unit tests for the <see cref="ContextSourceModel"/> hierarchy.
/// </summary>
[Property("Category", "Unit")]
public class ContextSourceModelTests
{
    // =============================================================================
    // A. ContextSourceModel Base Type Tests (Task A1)
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that ContextSourceModel is an abstract record and cannot be instantiated directly.
    /// </summary>
    [Test]
    public async Task ContextSourceModel_IsAbstractRecord_CannotInstantiate()
    {
        var type = typeof(ContextSourceModel);

        await Assert.That(type.IsAbstract).IsTrue();
    }

    // =============================================================================
    // B. StateContextSourceModel Tests (Task A2)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StateContextSourceModel stores the property path.
    /// </summary>
    [Test]
    public async Task StateContextSourceModel_WithPropertyPath_StoresPath()
    {
        const string propertyPath = "state.CustomerName";

        var model = new StateContextSourceModel(propertyPath, "string", "state.CustomerName");

        await Assert.That(model.PropertyPath).IsEqualTo(propertyPath);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StateContextSourceModel stores the access expression.
    /// </summary>
    [Test]
    public async Task StateContextSourceModel_WithAccessExpression_StoresExpression()
    {
        const string accessExpression = "state.Order.Summary";

        var model = new StateContextSourceModel("Order.Summary", "string", accessExpression);

        await Assert.That(model.AccessExpression).IsEqualTo(accessExpression);
    }

    // =============================================================================
    // C. RetrievalContextSourceModel Tests (Task A3)
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalContextSourceModel stores the collection type name.
    /// </summary>
    [Test]
    public async Task RetrievalContextSourceModel_WithCollectionType_StoresType()
    {
        const string collectionTypeName = "ProductCatalog";

        var model = new RetrievalContextSourceModel(
            collectionTypeName,
            QueryExpression: null,
            LiteralQuery: "product info",
            TopK: 5,
            MinRelevance: 0.7m,
            Filters: []);

        await Assert.That(model.CollectionTypeName).IsEqualTo(collectionTypeName);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalContextSourceModel stores the TopK value.
    /// </summary>
    [Test]
    public async Task RetrievalContextSourceModel_WithTopK_StoresValue()
    {
        var model = new RetrievalContextSourceModel(
            "ProductCatalog",
            QueryExpression: null,
            LiteralQuery: "query",
            TopK: 10,
            MinRelevance: 0.8m,
            Filters: []);

        await Assert.That(model.TopK).IsEqualTo(10);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalFilterModel with StaticValue returns IsStatic true.
    /// </summary>
    [Test]
    public async Task RetrievalFilterModel_WithStaticValue_IsStaticReturnsTrue()
    {
        var filter = new RetrievalFilterModel("category", StaticValue: "electronics", ValueExpression: null);

        await Assert.That(filter.IsStatic).IsTrue();
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalFilterModel with ValueExpression returns IsStatic false.
    /// </summary>
    [Test]
    public async Task RetrievalFilterModel_WithValueExpression_IsStaticReturnsFalse()
    {
        var filter = new RetrievalFilterModel("category", StaticValue: null, ValueExpression: "state.Category");

        await Assert.That(filter.IsStatic).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that LiteralContextSourceModel stores the literal value.
    /// </summary>
    [Test]
    public async Task LiteralContextSourceModel_WithValue_StoresValue()
    {
        const string literalValue = "You are a helpful assistant.";

        var model = new LiteralContextSourceModel(literalValue);

        await Assert.That(model.Value).IsEqualTo(literalValue);
    }
}
