// =============================================================================
// <copyright file="SpecialistSignalTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Agents.Tests.Models;

/// <summary>
/// Unit tests for <see cref="SpecialistSignal"/> covering factory methods and signal data.
/// </summary>
[Property("Category", "Unit")]
public class SpecialistSignalTests
{
    // =============================================================================
    // A. Success Factory Method Tests (4 tests)
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Success creates a signal with correct type and specialist.
    /// </summary>
    [Test]
    public async Task Success_CreatesSignalWithCorrectTypeAndSpecialist()
    {
        var signal = SpecialistSignal.Success(
            SpecialistType.Coder,
            result: "Code generated",
            confidence: 0.95);

        await Assert.That(signal.Type).IsEqualTo(SignalType.Success);
        await Assert.That(signal.Specialist).IsEqualTo(SpecialistType.Coder);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Success populates SuccessData correctly.
    /// </summary>
    [Test]
    public async Task Success_PopulatesSuccessData()
    {
        var artifacts = new List<string> { "/path/to/file.cs" };

        var signal = SpecialistSignal.Success(
            SpecialistType.Analyst,
            result: "Analysis complete",
            confidence: 0.85,
            artifacts: artifacts,
            nextSuggestion: "Run tests");

        await Assert.That(signal.SuccessData).IsNotNull();
        await Assert.That(signal.SuccessData!.Result).IsEqualTo("Analysis complete");
        await Assert.That(signal.SuccessData!.Confidence).IsEqualTo(0.85);
        await Assert.That(signal.SuccessData!.Artifacts).Contains("/path/to/file.cs");
        await Assert.That(signal.SuccessData!.NextSuggestion).IsEqualTo("Run tests");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Success with no artifacts uses empty list.
    /// </summary>
    [Test]
    public async Task Success_WithoutArtifacts_UsesEmptyList()
    {
        var signal = SpecialistSignal.Success(
            SpecialistType.WebSurfer,
            result: "Search complete",
            confidence: 0.9);

        await Assert.That(signal.SuccessData!.Artifacts).IsEmpty();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Success sets timestamp automatically.
    /// </summary>
    [Test]
    public async Task Success_SetsTimestampAutomatically()
    {
        var before = DateTimeOffset.UtcNow;

        var signal = SpecialistSignal.Success(
            SpecialistType.FileSurfer,
            result: "File read",
            confidence: 1.0);

        var after = DateTimeOffset.UtcNow;
        await Assert.That(signal.Timestamp).IsGreaterThanOrEqualTo(before);
        await Assert.That(signal.Timestamp).IsLessThanOrEqualTo(after);
    }

    // =============================================================================
    // B. Failure Factory Method Tests (4 tests)
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Failure creates a signal with correct type.
    /// </summary>
    [Test]
    public async Task Failure_CreatesSignalWithCorrectType()
    {
        var signal = SpecialistSignal.Failure(
            SpecialistType.Coder,
            reason: "Compilation error");

        await Assert.That(signal.Type).IsEqualTo(SignalType.Failure);
        await Assert.That(signal.Specialist).IsEqualTo(SpecialistType.Coder);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Failure populates FailureData correctly.
    /// </summary>
    [Test]
    public async Task Failure_PopulatesFailureData()
    {
        var hints = new List<string> { "Check syntax", "Review imports" };

        var signal = SpecialistSignal.Failure(
            SpecialistType.Analyst,
            reason: "Data format error",
            partialResult: "Parsed 50%",
            recoveryHints: hints,
            shouldRetry: true);

        await Assert.That(signal.FailureData).IsNotNull();
        await Assert.That(signal.FailureData!.Reason).IsEqualTo("Data format error");
        await Assert.That(signal.FailureData!.PartialResult).IsEqualTo("Parsed 50%");
        await Assert.That(signal.FailureData!.RecoveryHints).Contains("Check syntax");
        await Assert.That(signal.FailureData!.ShouldRetry).IsTrue();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Failure defaults ShouldRetry to false.
    /// </summary>
    [Test]
    public async Task Failure_DefaultsShouldRetryToFalse()
    {
        var signal = SpecialistSignal.Failure(
            SpecialistType.WebSurfer,
            reason: "Page not found");

        await Assert.That(signal.FailureData!.ShouldRetry).IsFalse();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Failure with no recovery hints uses empty list.
    /// </summary>
    [Test]
    public async Task Failure_WithoutRecoveryHints_UsesEmptyList()
    {
        var signal = SpecialistSignal.Failure(
            SpecialistType.FileSurfer,
            reason: "File not found");

        await Assert.That(signal.FailureData!.RecoveryHints).IsEmpty();
    }

    // =============================================================================
    // C. HelpNeeded Factory Method Tests (4 tests)
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that HelpNeeded creates a signal with correct type.
    /// </summary>
    [Test]
    public async Task HelpNeeded_CreatesSignalWithCorrectType()
    {
        var signal = SpecialistSignal.HelpNeeded(
            SpecialistType.Coder,
            BlockerType.InsufficientData,
            context: "Need database schema");

        await Assert.That(signal.Type).IsEqualTo(SignalType.HelpNeeded);
        await Assert.That(signal.Specialist).IsEqualTo(SpecialistType.Coder);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that HelpNeeded populates HelpNeededData correctly.
    /// </summary>
    [Test]
    public async Task HelpNeeded_PopulatesHelpNeededData()
    {
        var suggestions = new List<string> { "Query FileSurfer", "Ask user" };

        var signal = SpecialistSignal.HelpNeeded(
            SpecialistType.Analyst,
            BlockerType.AmbiguousGoal,
            context: "Unclear data format requirement",
            suggestions: suggestions,
            canProceedPartial: true);

        await Assert.That(signal.HelpNeededData).IsNotNull();
        await Assert.That(signal.HelpNeededData!.Blocker).IsEqualTo(BlockerType.AmbiguousGoal);
        await Assert.That(signal.HelpNeededData!.Context).IsEqualTo("Unclear data format requirement");
        await Assert.That(signal.HelpNeededData!.Suggestions).Contains("Query FileSurfer");
        await Assert.That(signal.HelpNeededData!.CanProceedPartial).IsTrue();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that HelpNeeded defaults CanProceedPartial to false.
    /// </summary>
    [Test]
    public async Task HelpNeeded_DefaultsCanProceedPartialToFalse()
    {
        var signal = SpecialistSignal.HelpNeeded(
            SpecialistType.WebSurfer,
            BlockerType.ExternalDependency,
            context: "API unavailable");

        await Assert.That(signal.HelpNeededData!.CanProceedPartial).IsFalse();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that HelpNeeded with no suggestions uses empty list.
    /// </summary>
    [Test]
    public async Task HelpNeeded_WithoutSuggestions_UsesEmptyList()
    {
        var signal = SpecialistSignal.HelpNeeded(
            SpecialistType.FileSurfer,
            BlockerType.ResourceExhausted,
            context: "Token limit reached");

        await Assert.That(signal.HelpNeededData!.Suggestions).IsEmpty();
    }

    // =============================================================================
    // D. Signal Data Isolation Tests (3 tests)
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Success signal has null FailureData and HelpNeededData.
    /// </summary>
    [Test]
    public async Task Success_HasNullOtherData()
    {
        var signal = SpecialistSignal.Success(
            SpecialistType.Coder,
            result: "Done",
            confidence: 1.0);

        await Assert.That(signal.SuccessData).IsNotNull();
        await Assert.That(signal.FailureData).IsNull();
        await Assert.That(signal.HelpNeededData).IsNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Failure signal has null SuccessData and HelpNeededData.
    /// </summary>
    [Test]
    public async Task Failure_HasNullOtherData()
    {
        var signal = SpecialistSignal.Failure(
            SpecialistType.Analyst,
            reason: "Error");

        await Assert.That(signal.SuccessData).IsNull();
        await Assert.That(signal.FailureData).IsNotNull();
        await Assert.That(signal.HelpNeededData).IsNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that HelpNeeded signal has null SuccessData and FailureData.
    /// </summary>
    [Test]
    public async Task HelpNeeded_HasNullOtherData()
    {
        var signal = SpecialistSignal.HelpNeeded(
            SpecialistType.WebSurfer,
            BlockerType.CapabilityMismatch,
            context: "Cannot perform task");

        await Assert.That(signal.SuccessData).IsNull();
        await Assert.That(signal.FailureData).IsNull();
        await Assert.That(signal.HelpNeededData).IsNotNull();
    }
}

