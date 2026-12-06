// =============================================================================
// <copyright file="IVectorSearchAdapterGenericTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;

namespace Strategos.Rag.Tests.Abstractions;

/// <summary>
/// Unit tests for the <see cref="IVectorSearchAdapter{TCollection}"/> generic interface.
/// </summary>
[Property("Category", "Unit")]
public class IVectorSearchAdapterGenericTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IVectorSearchAdapter_Generic_HasSearchAsyncMethod()
    {
        var interfaceType = typeof(IVectorSearchAdapter<>);

        var searchAsyncMethod = interfaceType.GetMethod("SearchAsync");

        await Assert.That(searchAsyncMethod).IsNotNull();
        await Assert.That(searchAsyncMethod!.ReturnType.GetGenericTypeDefinition())
            .IsEqualTo(typeof(Task<>));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IVectorSearchAdapter_SearchAsync_AcceptsFilters()
    {
        var interfaceType = typeof(IVectorSearchAdapter<>);
        var searchAsyncMethod = interfaceType.GetMethod("SearchAsync");

        var parameters = searchAsyncMethod!.GetParameters();
        var filtersParam = parameters.FirstOrDefault(p => p.Name == "filters");

        await Assert.That(filtersParam).IsNotNull();
        await Assert.That(filtersParam!.ParameterType.GetGenericTypeDefinition())
            .IsEqualTo(typeof(IReadOnlyDictionary<,>));
    }

    // Arrange
    //
    // Act
    //
    // Assert - all optional parameters should have defaults
    [Test]
    public async Task IVectorSearchAdapter_SearchAsync_HasDefaultParameters()
    {
        var interfaceType = typeof(IVectorSearchAdapter<>);
        var searchAsyncMethod = interfaceType.GetMethod("SearchAsync");

        var parameters = searchAsyncMethod!.GetParameters();
        var topKParam = parameters.FirstOrDefault(p => p.Name == "topK");
        var minRelevanceParam = parameters.FirstOrDefault(p => p.Name == "minRelevance");
        var filtersParam = parameters.FirstOrDefault(p => p.Name == "filters");
        var cancellationTokenParam = parameters.FirstOrDefault(p => p.Name == "cancellationToken");

        await Assert.That(topKParam!.HasDefaultValue).IsTrue();
        await Assert.That(topKParam.DefaultValue).IsEqualTo(5);
        await Assert.That(minRelevanceParam!.HasDefaultValue).IsTrue();
        await Assert.That(minRelevanceParam.DefaultValue).IsEqualTo(0.7);
        await Assert.That(filtersParam!.HasDefaultValue).IsTrue();
        await Assert.That(filtersParam.DefaultValue).IsNull();
        await Assert.That(cancellationTokenParam!.HasDefaultValue).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IVectorSearchAdapter_Generic_HasTypeConstraint()
    {
        var interfaceType = typeof(IVectorSearchAdapter<>);

        var typeParams = interfaceType.GetGenericArguments();
        var constraints = typeParams[0].GetGenericParameterConstraints();

        await Assert.That(constraints).Contains(typeof(IRagCollection));
    }

    /// <summary>
    /// Test implementation of IRagCollection for testing purposes.
    /// </summary>
    private sealed class TestRagCollection : IRagCollection
    {
    }
}
