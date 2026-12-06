// =============================================================================
// <copyright file="DeprecationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;

using Strategos.Agents.Configuration;
using Strategos.Rag.Adapters;

namespace Strategos.Rag.Tests;

/// <summary>
/// Reflection tests verifying that deprecated RAG types carry the <see cref="ObsoleteAttribute"/>.
/// </summary>
[Property("Category", "Unit")]
public class DeprecationTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IRagCollection_HasObsoleteAttribute()
    {
        var type = typeof(IRagCollection);

        var attribute = type.GetCustomAttribute<ObsoleteAttribute>();

        await Assert.That(attribute).IsNotNull();
        await Assert.That(attribute!.IsError).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IVectorSearchAdapterGeneric_HasObsoleteAttribute()
    {
        var type = typeof(IVectorSearchAdapter<>);

        var attribute = type.GetCustomAttribute<ObsoleteAttribute>();

        await Assert.That(attribute).IsNotNull();
        await Assert.That(attribute!.IsError).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task InMemoryVectorSearchAdapter_HasObsoleteAttribute()
    {
        var type = typeof(InMemoryVectorSearchAdapter);

        var attribute = type.GetCustomAttribute<ObsoleteAttribute>();

        await Assert.That(attribute).IsNotNull();
        await Assert.That(attribute!.IsError).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task RagServiceExtensions_HasObsoleteAttribute()
    {
        var type = typeof(RagServiceExtensions);

        var attribute = type.GetCustomAttribute<ObsoleteAttribute>();

        await Assert.That(attribute).IsNotNull();
        await Assert.That(attribute!.IsError).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task RagConfiguration_HasObsoleteAttribute()
    {
        var type = typeof(RagConfiguration);

        var attribute = type.GetCustomAttribute<ObsoleteAttribute>();

        await Assert.That(attribute).IsNotNull();
        await Assert.That(attribute!.IsError).IsFalse();
    }
}
