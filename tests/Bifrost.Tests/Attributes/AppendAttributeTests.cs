// -----------------------------------------------------------------------
// <copyright file="AppendAttributeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Attributes;

namespace Strategos.Tests.Attributes;

/// <summary>
/// Unit tests for <see cref="AppendAttribute"/>.
/// </summary>
[Property("Category", "Unit")]
public class AppendAttributeTests
{
    // =============================================================================
    // A. Construction Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that the attribute can be created with default constructor.
    /// </summary>
    [Test]
    public async Task AppendAttribute_CanBeCreatedWithDefaultConstructor()
    {
        var attribute = new AppendAttribute();

        await Assert.That(attribute).IsNotNull();
    }

    // =============================================================================
    // B. AttributeUsage Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that the attribute can only be applied to properties.
    /// </summary>
    [Test]
    public async Task AppendAttribute_CanApplyToProperty()
    {
        var attributeType = typeof(AppendAttribute);
        var usageAttribute = attributeType
            .GetCustomAttributes(typeof(AttributeUsageAttribute), false)
            .Cast<AttributeUsageAttribute>()
            .FirstOrDefault();

        await Assert.That(usageAttribute).IsNotNull();
        await Assert.That((usageAttribute!.ValidOn & AttributeTargets.Property) != 0).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that the attribute cannot be applied to classes.
    /// </summary>
    [Test]
    public async Task AppendAttribute_CannotApplyToClass()
    {
        var attributeType = typeof(AppendAttribute);
        var usageAttribute = attributeType
            .GetCustomAttributes(typeof(AttributeUsageAttribute), false)
            .Cast<AttributeUsageAttribute>()
            .FirstOrDefault();

        await Assert.That(usageAttribute).IsNotNull();
        await Assert.That((usageAttribute!.ValidOn & AttributeTargets.Class) == 0).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that the attribute is not inheritable.
    /// </summary>
    [Test]
    public async Task AppendAttribute_IsNotInherited()
    {
        var attributeType = typeof(AppendAttribute);
        var usageAttribute = attributeType
            .GetCustomAttributes(typeof(AttributeUsageAttribute), false)
            .Cast<AttributeUsageAttribute>()
            .FirstOrDefault();

        await Assert.That(usageAttribute).IsNotNull();
        await Assert.That(usageAttribute!.Inherited).IsFalse();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that only one attribute can be applied per property.
    /// </summary>
    [Test]
    public async Task AppendAttribute_DoesNotAllowMultiple()
    {
        var attributeType = typeof(AppendAttribute);
        var usageAttribute = attributeType
            .GetCustomAttributes(typeof(AttributeUsageAttribute), false)
            .Cast<AttributeUsageAttribute>()
            .FirstOrDefault();

        await Assert.That(usageAttribute).IsNotNull();
        await Assert.That(usageAttribute!.AllowMultiple).IsFalse();
    }
}
