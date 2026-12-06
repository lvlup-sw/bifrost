// =============================================================================
// <copyright file="RetryConfigurationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="RetryConfiguration"/>.
/// </summary>
[Property("Category", "Unit")]
public class RetryConfigurationTests
{
    // =============================================================================
    // A. Factory Method Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create returns a configuration with the specified max attempts.
    /// </summary>
    [Test]
    public async Task Create_WithMaxAttempts_ReturnsConfiguration()
    {
        const int maxAttempts = 3;

        var config = RetryConfiguration.Create(maxAttempts);

        await Assert.That(config.MaxAttempts).IsEqualTo(3);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for zero max attempts.
    /// </summary>
    [Test]
    public async Task Create_WithZeroAttempts_ThrowsArgumentOutOfRangeException()
    {
        await Assert.That(() => RetryConfiguration.Create(0))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for negative max attempts.
    /// </summary>
    [Test]
    public async Task Create_WithNegativeAttempts_ThrowsArgumentOutOfRangeException()
    {
        await Assert.That(() => RetryConfiguration.Create(-1))
            .Throws<ArgumentOutOfRangeException>();
    }

    // =============================================================================
    // B. Default Value Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that InitialDelay defaults to 1 second.
    /// </summary>
    [Test]
    public async Task Create_InitialDelay_DefaultsToOneSecond()
    {
        var config = RetryConfiguration.Create(3);

        await Assert.That(config.InitialDelay).IsEqualTo(TimeSpan.FromSeconds(1));
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that BackoffMultiplier defaults to 2.0.
    /// </summary>
    [Test]
    public async Task Create_BackoffMultiplier_DefaultsToTwo()
    {
        var config = RetryConfiguration.Create(3);

        await Assert.That(config.BackoffMultiplier).IsEqualTo(2.0);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that MaxDelay defaults to 1 minute.
    /// </summary>
    [Test]
    public async Task Create_MaxDelay_DefaultsToOneMinute()
    {
        var config = RetryConfiguration.Create(3);

        await Assert.That(config.MaxDelay).IsEqualTo(TimeSpan.FromMinutes(1));
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that UseJitter defaults to true.
    /// </summary>
    [Test]
    public async Task Create_UseJitter_DefaultsToTrue()
    {
        var config = RetryConfiguration.Create(3);

        await Assert.That(config.UseJitter).IsTrue();
    }

    // =============================================================================
    // C. WithExponentialBackoff Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithExponentialBackoff sets the backoff properties.
    /// </summary>
    [Test]
    public async Task WithExponentialBackoff_SetsBackoffProperties()
    {
        const int maxAttempts = 5;
        var initialDelay = TimeSpan.FromMilliseconds(100);
        const double multiplier = 3.0;

        var config = RetryConfiguration.WithExponentialBackoff(maxAttempts, initialDelay, multiplier);

        await Assert.That(config.MaxAttempts).IsEqualTo(5);
        await Assert.That(config.InitialDelay).IsEqualTo(TimeSpan.FromMilliseconds(100));
        await Assert.That(config.BackoffMultiplier).IsEqualTo(3.0);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that WithExponentialBackoff throws for invalid multiplier.
    /// </summary>
    [Test]
    public async Task WithExponentialBackoff_WithMultiplierLessThanOne_ThrowsArgumentOutOfRangeException()
    {
        await Assert.That(() => RetryConfiguration.WithExponentialBackoff(3, TimeSpan.FromSeconds(1), 0.5))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that WithExponentialBackoff throws for multiplier equal to one.
    /// </summary>
    [Test]
    public async Task WithExponentialBackoff_WithMultiplierEqualToOne_ThrowsArgumentOutOfRangeException()
    {
        await Assert.That(() => RetryConfiguration.WithExponentialBackoff(3, TimeSpan.FromSeconds(1), 1.0))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithExponentialBackoff uses default multiplier of 2.0.
    /// </summary>
    [Test]
    public async Task WithExponentialBackoff_WithoutMultiplier_UsesDefaultOfTwo()
    {
        var config = RetryConfiguration.WithExponentialBackoff(3, TimeSpan.FromSeconds(1));

        await Assert.That(config.BackoffMultiplier).IsEqualTo(2.0);
    }

    // =============================================================================
    // D. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that RetryConfiguration is an immutable record.
    /// </summary>
    [Test]
    public async Task RetryConfiguration_IsImmutableRecord()
    {
        var original = RetryConfiguration.Create(3);

        var modified = original with { MaxAttempts = 5 };

        await Assert.That(original.MaxAttempts).IsEqualTo(3);
        await Assert.That(modified.MaxAttempts).IsEqualTo(5);
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // Arrange
    //
    // Assert - Different instances with same values should be equal (record semantics)

    /// <summary>
    /// Verifies that equal configurations are considered equal.
    /// </summary>
    [Test]
    public async Task Equality_SameValues_AreEqual()
    {
        var config1 = RetryConfiguration.Create(3);
        var config2 = RetryConfiguration.Create(3);

        await Assert.That(config1.MaxAttempts).IsEqualTo(config2.MaxAttempts);
        await Assert.That(config1.InitialDelay).IsEqualTo(config2.InitialDelay);
        await Assert.That(config1.BackoffMultiplier).IsEqualTo(config2.BackoffMultiplier);
    }
}
