// =============================================================================
// <copyright file="ForkPathStatusTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="ForkPathStatus"/> enum.
/// </summary>
/// <remarks>
/// Tests verify:
/// <list type="bullet">
///   <item><description>Enum contains expected values</description></item>
///   <item><description>Values are correctly defined</description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public class ForkPathStatusTests
{
    // =============================================================================
    // A. Enum Value Tests
    // =============================================================================

    // Assert

    /// <summary>
    /// Verifies that ForkPathStatus.Pending is defined.
    /// </summary>
    [Test]
    public async Task ForkPathStatus_Pending_IsDefined()
    {
        await Assert.That(Enum.IsDefined(typeof(ForkPathStatus), ForkPathStatus.Pending)).IsTrue();
    }

    // Assert

    /// <summary>
    /// Verifies that ForkPathStatus.InProgress is defined.
    /// </summary>
    [Test]
    public async Task ForkPathStatus_InProgress_IsDefined()
    {
        await Assert.That(Enum.IsDefined(typeof(ForkPathStatus), ForkPathStatus.InProgress)).IsTrue();
    }

    // Assert

    /// <summary>
    /// Verifies that ForkPathStatus.Success is defined.
    /// </summary>
    [Test]
    public async Task ForkPathStatus_Success_IsDefined()
    {
        await Assert.That(Enum.IsDefined(typeof(ForkPathStatus), ForkPathStatus.Success)).IsTrue();
    }

    // Assert

    /// <summary>
    /// Verifies that ForkPathStatus.Failed is defined.
    /// </summary>
    [Test]
    public async Task ForkPathStatus_Failed_IsDefined()
    {
        await Assert.That(Enum.IsDefined(typeof(ForkPathStatus), ForkPathStatus.Failed)).IsTrue();
    }

    // Assert

    /// <summary>
    /// Verifies that ForkPathStatus.FailedWithRecovery is defined.
    /// </summary>
    [Test]
    public async Task ForkPathStatus_FailedWithRecovery_IsDefined()
    {
        await Assert.That(Enum.IsDefined(typeof(ForkPathStatus), ForkPathStatus.FailedWithRecovery)).IsTrue();
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that ForkPathStatus has exactly 5 values.
    /// </summary>
    [Test]
    public async Task ForkPathStatus_HasExpectedValueCount()
    {
        var values = Enum.GetValues<ForkPathStatus>();

        await Assert.That(values).HasCount().EqualTo(5);
    }
}
