// -----------------------------------------------------------------------
// <copyright file="StateModelFactoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Models;

/// <summary>
/// Unit tests for <see cref="StateModel.Create"/> and <see cref="StatePropertyModel.Create"/> factory methods.
/// </summary>
public sealed class StateModelFactoryTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StatePropertyModel_Create_WithValidParameters_ReturnsModel()
    {
        var name = "Items";
        var typeName = "IReadOnlyList<string>";
        var kind = StatePropertyKind.Append;

        var model = StatePropertyModel.Create(
            name: name,
            typeName: typeName,
            kind: kind);

        await Assert.That(model.Name).IsEqualTo(name);
        await Assert.That(model.TypeName).IsEqualTo(typeName);
        await Assert.That(model.Kind).IsEqualTo(kind);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StatePropertyModel_Create_WithNullName_ThrowsArgumentNullException()
    {
        string? name = null;
        var typeName = "string";

        var exception = Assert.Throws<ArgumentNullException>(() =>
        {
            StatePropertyModel.Create(
                name: name!,
                typeName: typeName,
                kind: StatePropertyKind.Standard);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Hyphen not valid
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StatePropertyModel_Create_WithInvalidName_ThrowsArgumentException()
    {
        var name = "Invalid-Name";
        var typeName = "string";

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StatePropertyModel.Create(
                name: name,
                typeName: typeName,
                kind: StatePropertyKind.Standard);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StatePropertyModel_Create_WithEmptyTypeName_ThrowsArgumentException()
    {
        var name = "Items";
        var typeName = "";

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StatePropertyModel.Create(
                name: name,
                typeName: typeName,
                kind: StatePropertyKind.Standard);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StateModel_Create_WithValidParameters_ReturnsModel()
    {
        var typeName = "OrderState";
        var @namespace = "MyCompany.Workflows";
        var properties = new List<StatePropertyModel>
        {
            StatePropertyModel.Create("Items", "IReadOnlyList<string>", StatePropertyKind.Append),
            StatePropertyModel.Create("TotalAmount", "decimal", StatePropertyKind.Standard)
        };

        var model = StateModel.Create(
            typeName: typeName,
            @namespace: @namespace,
            properties: properties);

        await Assert.That(model.TypeName).IsEqualTo(typeName);
        await Assert.That(model.Namespace).IsEqualTo(@namespace);
        await Assert.That(model.Properties.Count).IsEqualTo(2);
        await Assert.That(model.ReducerClassName).IsEqualTo("OrderStateReducer");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StateModel_Create_WithNullTypeName_ThrowsArgumentNullException()
    {
        string? typeName = null;
        var @namespace = "MyCompany.Workflows";
        var properties = new List<StatePropertyModel>();

        var exception = Assert.Throws<ArgumentNullException>(() =>
        {
            StateModel.Create(
                typeName: typeName!,
                @namespace: @namespace,
                properties: properties);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Starts with number
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StateModel_Create_WithInvalidTypeName_ThrowsArgumentException()
    {
        var typeName = "123Invalid";
        var @namespace = "MyCompany.Workflows";
        var properties = new List<StatePropertyModel>();

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StateModel.Create(
                typeName: typeName,
                @namespace: @namespace,
                properties: properties);
        });

        await Assert.That(exception).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task StateModel_Create_WithEmptyNamespace_ThrowsArgumentException()
    {
        var typeName = "OrderState";
        var @namespace = "";
        var properties = new List<StatePropertyModel>();

        var exception = Assert.Throws<ArgumentException>(() =>
        {
            StateModel.Create(
                typeName: typeName,
                @namespace: @namespace,
                properties: properties);
        });

        await Assert.That(exception).IsNotNull();
    }
}
