// =============================================================================
// <copyright file="StepExecutionLedgerOptionsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Infrastructure.ExecutionLedgers;

namespace Bifrost.Infrastructure.Tests.ExecutionLedgers;

/// <summary>
/// Tests for the <see cref="StepExecutionLedgerOptions"/> class.
/// </summary>
/// <remarks>
/// Tests verify the configuration options for the step execution ledger,
/// including default values and property validation.
/// </remarks>
[Property("Category", "Unit")]
public sealed class StepExecutionLedgerOptionsTests
{
    // =========================================================================
    // A. Default Value Tests
    // =========================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that UseBitFasterCache defaults to true.
    /// </summary>
    [Test]
    public async Task UseBitFasterCache_DefaultValue_IsTrue()
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(options.UseBitFasterCache).IsTrue();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that CacheCapacity defaults to 10000.
    /// </summary>
    [Test]
    public async Task CacheCapacity_DefaultValue_Is10000()
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(options.CacheCapacity).IsEqualTo(10000);
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that ExpireAfterWrite defaults to 1 hour.
    /// </summary>
    [Test]
    public async Task ExpireAfterWrite_DefaultValue_IsOneHour()
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(options.ExpireAfterWrite).IsEqualTo(TimeSpan.FromHours(1));
    }

    // =========================================================================
    // B. Property Setter Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that UseBitFasterCache can be opted out to false.
    /// </summary>
    [Test]
    public async Task UseBitFasterCache_SetToFalse_ReturnsFalse()
    {
        var options = new StepExecutionLedgerOptions();

        options.UseBitFasterCache = false;

        await Assert.That(options.UseBitFasterCache).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ExpireAfterWrite can be set to null or positive durations.
    /// </summary>
    [Test]
    public async Task ExpireAfterWrite_SetToNullOrPositive_ReturnsValue()
    {
        var options = new StepExecutionLedgerOptions
        {
            ExpireAfterWrite = TimeSpan.FromMinutes(15),
        };

        await Assert.That(options.ExpireAfterWrite).IsEqualTo(TimeSpan.FromMinutes(15));

        options.ExpireAfterWrite = null;

        await Assert.That(options.ExpireAfterWrite).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CacheCapacity can be set to a positive value.
    /// </summary>
    [Test]
    [Arguments(1)]
    [Arguments(100)]
    [Arguments(50000)]
    [Arguments(int.MaxValue)]
    public async Task CacheCapacity_SetToPositiveValue_ReturnsValue(int capacity)
    {
        var options = new StepExecutionLedgerOptions();

        options.CacheCapacity = capacity;

        await Assert.That(options.CacheCapacity).IsEqualTo(capacity);
    }

    // =========================================================================
    // C. Validation Tests
    // =========================================================================

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that CacheCapacity throws ArgumentOutOfRangeException for zero.
    /// </summary>
    [Test]
    public async Task CacheCapacity_SetToZero_ThrowsArgumentOutOfRangeException()
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(() => options.CacheCapacity = 0)
            .Throws<ArgumentOutOfRangeException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that CacheCapacity throws ArgumentOutOfRangeException for negative values.
    /// </summary>
    [Test]
    [Arguments(-1)]
    [Arguments(-100)]
    [Arguments(int.MinValue)]
    public async Task CacheCapacity_SetToNegativeValue_ThrowsArgumentOutOfRangeException(int capacity)
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(() => options.CacheCapacity = capacity)
            .Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>
    /// Verifies that ExpireAfterWrite throws ArgumentOutOfRangeException for zero or negative durations.
    /// </summary>
    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    public async Task ExpireAfterWrite_SetToZeroOrNegative_ThrowsArgumentOutOfRangeException(int seconds)
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(() => options.ExpireAfterWrite = TimeSpan.FromSeconds(seconds))
            .Throws<ArgumentOutOfRangeException>();
    }

    // =========================================================================
    // D. Object Initializer Tests
    // =========================================================================

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that options can be created using object initializer syntax.
    /// </summary>
    [Test]
    public async Task ObjectInitializer_WithAllProperties_SetsAllValues()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = false,
            CacheCapacity = 5000,
            ExpireAfterWrite = TimeSpan.FromMinutes(30),
        };

        await Assert.That(options.UseBitFasterCache).IsFalse();
        await Assert.That(options.CacheCapacity).IsEqualTo(5000);
        await Assert.That(options.ExpireAfterWrite).IsEqualTo(TimeSpan.FromMinutes(30));
    }
}
