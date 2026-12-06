// -----------------------------------------------------------------------
// <copyright file="StateModelTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Models;

namespace Strategos.Generators.Tests.Models;

/// <summary>
/// Unit tests for <see cref="StateModel"/> and related types.
/// </summary>
[Property("Category", "Unit")]
public class StateModelTests
{
    // =============================================================================
    // A. StatePropertyKind Tests
    // =============================================================================

    // Assert

    /// <summary>
    /// Verifies that StatePropertyKind has Standard value.
    /// </summary>
    [Test]
    public async Task StatePropertyKind_HasStandardValue()
    {
        await Assert.That(Enum.IsDefined(typeof(StatePropertyKind), StatePropertyKind.Standard)).IsTrue();
    }

    // Assert

    /// <summary>
    /// Verifies that StatePropertyKind has Append value.
    /// </summary>
    [Test]
    public async Task StatePropertyKind_HasAppendValue()
    {
        await Assert.That(Enum.IsDefined(typeof(StatePropertyKind), StatePropertyKind.Append)).IsTrue();
    }

    // Assert

    /// <summary>
    /// Verifies that StatePropertyKind has Merge value.
    /// </summary>
    [Test]
    public async Task StatePropertyKind_HasMergeValue()
    {
        await Assert.That(Enum.IsDefined(typeof(StatePropertyKind), StatePropertyKind.Merge)).IsTrue();
    }

    // =============================================================================
    // B. StatePropertyModel Tests
    // =============================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that StatePropertyModel can be created with valid parameters.
    /// </summary>
    [Test]
    public async Task StatePropertyModel_Constructor_WithValidParameters_CreatesModel()
    {
        var model = new StatePropertyModel("Items", "IReadOnlyList<string>", StatePropertyKind.Append);

        await Assert.That(model.Name).IsEqualTo("Items");
        await Assert.That(model.TypeName).IsEqualTo("IReadOnlyList<string>");
        await Assert.That(model.Kind).IsEqualTo(StatePropertyKind.Append);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StatePropertyModel is a record with value equality.
    /// </summary>
    [Test]
    public async Task StatePropertyModel_IsValueEqual()
    {
        var model1 = new StatePropertyModel("Items", "IReadOnlyList<string>", StatePropertyKind.Append);
        var model2 = new StatePropertyModel("Items", "IReadOnlyList<string>", StatePropertyKind.Append);

        await Assert.That(model1).IsEqualTo(model2);
    }

    // =============================================================================
    // C. StateModel Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StateModel can be created with valid parameters.
    /// </summary>
    [Test]
    public async Task StateModel_Constructor_WithValidParameters_CreatesModel()
    {
        var properties = new List<StatePropertyModel>
        {
            new("Status", "string", StatePropertyKind.Standard),
        };

        var model = new StateModel("OrderState", "TestNamespace", properties);

        await Assert.That(model.TypeName).IsEqualTo("OrderState");
        await Assert.That(model.Namespace).IsEqualTo("TestNamespace");
        await Assert.That(model.Properties).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that ReducerClassName returns TypeName with Reducer suffix.
    /// </summary>
    [Test]
    public async Task StateModel_ReducerClassName_ReturnsTypeNameWithReducerSuffix()
    {
        var model = new StateModel("OrderState", "TestNamespace", []);

        await Assert.That(model.ReducerClassName).IsEqualTo("OrderStateReducer");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Properties returns the provided property list.
    /// </summary>
    [Test]
    public async Task StateModel_Properties_ReturnsProvidedPropertyList()
    {
        var properties = new List<StatePropertyModel>
        {
            new("Status", "string", StatePropertyKind.Standard),
            new("Items", "IReadOnlyList<string>", StatePropertyKind.Append),
            new("Metadata", "IReadOnlyDictionary<string, string>", StatePropertyKind.Merge),
        };

        var model = new StateModel("OrderState", "TestNamespace", properties);

        await Assert.That(model.Properties).HasCount().EqualTo(3);
        await Assert.That(model.Properties[0].Name).IsEqualTo("Status");
        await Assert.That(model.Properties[1].Kind).IsEqualTo(StatePropertyKind.Append);
        await Assert.That(model.Properties[2].Kind).IsEqualTo(StatePropertyKind.Merge);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that StateModel with empty properties list is valid.
    /// </summary>
    [Test]
    public async Task StateModel_WithEmptyProperties_IsValid()
    {
        var model = new StateModel("EmptyState", "TestNamespace", []);

        await Assert.That(model.Properties).IsEmpty();
        await Assert.That(model.ReducerClassName).IsEqualTo("EmptyStateReducer");
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StateModel is a record with value equality.
    /// </summary>
    [Test]
    public async Task StateModel_IsValueEqual()
    {
        var props = new List<StatePropertyModel>();
        var model1 = new StateModel("OrderState", "TestNamespace", props);
        var model2 = new StateModel("OrderState", "TestNamespace", props);

        await Assert.That(model1).IsEqualTo(model2);
    }
}
