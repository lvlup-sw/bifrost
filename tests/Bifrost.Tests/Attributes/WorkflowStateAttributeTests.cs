// -----------------------------------------------------------------------
// <copyright file="WorkflowStateAttributeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Attributes;

namespace Strategos.Tests.Attributes;

/// <summary>
/// Unit tests for <see cref="WorkflowStateAttribute"/>.
/// </summary>
[Property("Category", "Unit")]
public class WorkflowStateAttributeTests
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
    public async Task WorkflowStateAttribute_CanBeCreatedWithDefaultConstructor()
    {
        var attribute = new WorkflowStateAttribute();

        await Assert.That(attribute).IsNotNull();
    }

    // =============================================================================
    // B. AttributeUsage Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that the attribute can be applied to a class.
    /// </summary>
    [Test]
    public async Task WorkflowStateAttribute_CanApplyToClass()
    {
        var attributeType = typeof(WorkflowStateAttribute);
        var usageAttribute = attributeType
            .GetCustomAttributes(typeof(AttributeUsageAttribute), false)
            .Cast<AttributeUsageAttribute>()
            .FirstOrDefault();

        await Assert.That(usageAttribute).IsNotNull();
        await Assert.That((usageAttribute!.ValidOn & AttributeTargets.Class) != 0).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that the attribute can be applied to a struct.
    /// </summary>
    [Test]
    public async Task WorkflowStateAttribute_CanApplyToStruct()
    {
        var attributeType = typeof(WorkflowStateAttribute);
        var usageAttribute = attributeType
            .GetCustomAttributes(typeof(AttributeUsageAttribute), false)
            .Cast<AttributeUsageAttribute>()
            .FirstOrDefault();

        await Assert.That(usageAttribute).IsNotNull();
        await Assert.That((usageAttribute!.ValidOn & AttributeTargets.Struct) != 0).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that the attribute is not inheritable.
    /// </summary>
    [Test]
    public async Task WorkflowStateAttribute_IsNotInherited()
    {
        var attributeType = typeof(WorkflowStateAttribute);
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
    /// Verifies that only one attribute can be applied per type.
    /// </summary>
    [Test]
    public async Task WorkflowStateAttribute_DoesNotAllowMultiple()
    {
        var attributeType = typeof(WorkflowStateAttribute);
        var usageAttribute = attributeType
            .GetCustomAttributes(typeof(AttributeUsageAttribute), false)
            .Cast<AttributeUsageAttribute>()
            .FirstOrDefault();

        await Assert.That(usageAttribute).IsNotNull();
        await Assert.That(usageAttribute!.AllowMultiple).IsFalse();
    }
}
