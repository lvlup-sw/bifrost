// -----------------------------------------------------------------------
// <copyright file="NamingHelperTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Generators.Helpers;

namespace Strategos.Generators.Tests.Helpers;

/// <summary>
/// Unit tests for the <see cref="NamingHelper"/> class.
/// </summary>
[Property("Category", "Unit")]
public class NamingHelperTests
{
    // =============================================================================
    // A. GetStartCommandName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetStartCommandName returns correct format.
    /// </summary>
    [Test]
    public async Task GetStartCommandName_ReturnsCorrectFormat()
    {
        var result = NamingHelper.GetStartCommandName("ProcessOrder");

        await Assert.That(result).IsEqualTo("StartProcessOrderCommand");
    }

    // =============================================================================
    // B. GetStartStepCommandName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetStartStepCommandName returns correct format.
    /// </summary>
    [Test]
    public async Task GetStartStepCommandName_ReturnsCorrectFormat()
    {
        var result = NamingHelper.GetStartStepCommandName("ValidateOrder");

        await Assert.That(result).IsEqualTo("StartValidateOrderCommand");
    }

    // =============================================================================
    // C. GetExecuteCommandName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetExecuteCommandName returns correct format.
    /// </summary>
    [Test]
    public async Task GetExecuteCommandName_ReturnsCorrectFormat()
    {
        var result = NamingHelper.GetExecuteCommandName("ValidateOrder");

        await Assert.That(result).IsEqualTo("ExecuteValidateOrderCommand");
    }

    // =============================================================================
    // D. GetWorkerCommandName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetWorkerCommandName returns correct format.
    /// </summary>
    [Test]
    public async Task GetWorkerCommandName_ReturnsCorrectFormat()
    {
        var result = NamingHelper.GetWorkerCommandName("ValidateOrder");

        await Assert.That(result).IsEqualTo("ExecuteValidateOrderWorkerCommand");
    }

    // =============================================================================
    // E. GetCompletedEventName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetCompletedEventName returns correct format.
    /// </summary>
    [Test]
    public async Task GetCompletedEventName_ReturnsCorrectFormat()
    {
        var result = NamingHelper.GetCompletedEventName("ValidateOrder");

        await Assert.That(result).IsEqualTo("ValidateOrderCompleted");
    }

    // =============================================================================
    // F. GetSagaClassName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSagaClassName with version 1 returns unversioned name.
    /// </summary>
    [Test]
    public async Task GetSagaClassName_Version1_ReturnsUnversionedName()
    {
        var result = NamingHelper.GetSagaClassName("ProcessOrder", 1);

        await Assert.That(result).IsEqualTo("ProcessOrderSaga");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSagaClassName with version > 1 returns versioned name.
    /// </summary>
    [Test]
    public async Task GetSagaClassName_Version2_ReturnsVersionedName()
    {
        var result = NamingHelper.GetSagaClassName("ProcessOrder", 2);

        await Assert.That(result).IsEqualTo("ProcessOrderSagaV2");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSagaClassName with high version returns versioned name.
    /// </summary>
    [Test]
    public async Task GetSagaClassName_HighVersion_ReturnsVersionedName()
    {
        var result = NamingHelper.GetSagaClassName("ProcessOrder", 10);

        await Assert.That(result).IsEqualTo("ProcessOrderSagaV10");
    }

    // =============================================================================
    // G. GetReducerTypeName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetReducerTypeName returns correct format.
    /// </summary>
    [Test]
    public async Task GetReducerTypeName_ReturnsCorrectFormat()
    {
        var result = NamingHelper.GetReducerTypeName("OrderState");

        await Assert.That(result).IsEqualTo("OrderStateReducer");
    }

    // =============================================================================
    // G2. GetSimpleTypeName Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSimpleTypeName strips the namespace from a fully qualified
    /// (non-generic) type name.
    /// </summary>
    [Test]
    public async Task GetSimpleTypeName_FullyQualified_ReturnsSimpleName()
    {
        var result = NamingHelper.GetSimpleTypeName("MyApp.Steps.RollbackStep");

        await Assert.That(result).IsEqualTo("RollbackStep");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSimpleTypeName returns an unqualified name unchanged.
    /// </summary>
    [Test]
    public async Task GetSimpleTypeName_Unqualified_ReturnsInput()
    {
        var result = NamingHelper.GetSimpleTypeName("RollbackStep");

        await Assert.That(result).IsEqualTo("RollbackStep");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSimpleTypeName returns a VALID identifier for a fully
    /// qualified GENERIC type whose type argument is itself qualified. The old
    /// implementation split on the LAST '.', which fell inside the type argument
    /// (<c>Ns.Foo&lt;Ns.Bar&gt;</c>) and yielded <c>Bar&gt;</c> — an invalid
    /// identifier with a trailing '&gt;'.
    /// </summary>
    [Test]
    public async Task GetSimpleTypeName_QualifiedGenericWithQualifiedArg_ReturnsValidOuterName()
    {
        var result = NamingHelper.GetSimpleTypeName("Ns.Foo<Ns.Bar>");

        await Assert.That(result).IsEqualTo("Foo");
        await Assert.That(result).DoesNotContain(">");
        await Assert.That(result).DoesNotContain("<");
        await Assert.That(result).DoesNotContain(".");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSimpleTypeName strips the generic-argument suffix from a
    /// fully qualified generic with an unqualified type argument.
    /// </summary>
    [Test]
    public async Task GetSimpleTypeName_QualifiedGenericWithSimpleArg_ReturnsOuterName()
    {
        var result = NamingHelper.GetSimpleTypeName("MyApp.Steps.Wrapper<Payload>");

        await Assert.That(result).IsEqualTo("Wrapper");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that GetSimpleTypeName strips the generic-argument suffix from an
    /// unqualified generic type name.
    /// </summary>
    [Test]
    public async Task GetSimpleTypeName_UnqualifiedGeneric_ReturnsOuterName()
    {
        var result = NamingHelper.GetSimpleTypeName("Wrapper<Payload>");

        await Assert.That(result).IsEqualTo("Wrapper");
    }

    // =============================================================================
    // H. Guard Clause Tests
    // =============================================================================

    /// <summary>
    /// Verifies that GetStartCommandName throws when input is null.
    /// </summary>
    [Test]
    public async Task GetStartCommandName_NullInput_ThrowsArgumentNullException()
    {
        await Assert.That(() => NamingHelper.GetStartCommandName(null!))
            .Throws<ArgumentNullException>();
    }

    /// <summary>
    /// Verifies that GetStartStepCommandName throws when input is null.
    /// </summary>
    [Test]
    public async Task GetStartStepCommandName_NullInput_ThrowsArgumentNullException()
    {
        await Assert.That(() => NamingHelper.GetStartStepCommandName(null!))
            .Throws<ArgumentNullException>();
    }

    /// <summary>
    /// Verifies that GetExecuteCommandName throws when input is null.
    /// </summary>
    [Test]
    public async Task GetExecuteCommandName_NullInput_ThrowsArgumentNullException()
    {
        await Assert.That(() => NamingHelper.GetExecuteCommandName(null!))
            .Throws<ArgumentNullException>();
    }

    /// <summary>
    /// Verifies that GetWorkerCommandName throws when input is null.
    /// </summary>
    [Test]
    public async Task GetWorkerCommandName_NullInput_ThrowsArgumentNullException()
    {
        await Assert.That(() => NamingHelper.GetWorkerCommandName(null!))
            .Throws<ArgumentNullException>();
    }

    /// <summary>
    /// Verifies that GetCompletedEventName throws when input is null.
    /// </summary>
    [Test]
    public async Task GetCompletedEventName_NullInput_ThrowsArgumentNullException()
    {
        await Assert.That(() => NamingHelper.GetCompletedEventName(null!))
            .Throws<ArgumentNullException>();
    }

    /// <summary>
    /// Verifies that GetSagaClassName throws when pascalName is null.
    /// </summary>
    [Test]
    public async Task GetSagaClassName_NullPascalName_ThrowsArgumentNullException()
    {
        await Assert.That(() => NamingHelper.GetSagaClassName(null!, 1))
            .Throws<ArgumentNullException>();
    }

    /// <summary>
    /// Verifies that GetReducerTypeName throws when input is null.
    /// </summary>
    [Test]
    public async Task GetReducerTypeName_NullInput_ThrowsArgumentNullException()
    {
        await Assert.That(() => NamingHelper.GetReducerTypeName(null!))
            .Throws<ArgumentNullException>();
    }
}
