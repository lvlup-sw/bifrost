// =============================================================================
// <copyright file="IRagCollectionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Rag.Tests.Abstractions;

/// <summary>
/// Unit tests for the <see cref="IRagCollection"/> marker interface.
/// </summary>
[Property("Category", "Unit")]
public class IRagCollectionTests
{
    // Arrange
    //
    // Act
    //
    // Assert - marker interface should have no members
    [Test]
    public async Task IRagCollection_IsMarkerInterface_HasNoMembers()
    {
        var interfaceType = typeof(IRagCollection);

        var methods = interfaceType.GetMethods();
        var properties = interfaceType.GetProperties();
        var events = interfaceType.GetEvents();

        await Assert.That(interfaceType.IsInterface).IsTrue();
        await Assert.That(methods.Length).IsEqualTo(0);
        await Assert.That(properties.Length).IsEqualTo(0);
        await Assert.That(events.Length).IsEqualTo(0);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task IRagCollection_CanBeImplemented_ByClass()
    {
        var instance = new TestRagCollection();

        await Assert.That(instance).IsAssignableTo<IRagCollection>();
    }

    /// <summary>
    /// Test implementation of IRagCollection for testing purposes.
    /// </summary>
    private sealed class TestRagCollection : IRagCollection
    {
    }
}
