// =============================================================================
// <copyright file="AgentBeliefTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Selection;

namespace Bifrost.Tests.Selection;

/// <summary>
/// Unit tests for <see cref="AgentBelief"/> covering Beta distribution
/// belief state for Thompson Sampling agent selection.
/// </summary>
[Property("Category", "Unit")]
[Bifrost.Conventions.LockWaitTimingControl]
public class AgentBeliefTests
{
    // =============================================================================
    // A. CreatePrior Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CreatePrior sets default Alpha value.
    /// </summary>
    [Test]
    public async Task CreatePrior_SetsDefaultAlpha()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");

        await Assert.That(belief.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha);
        await Assert.That(belief.Alpha).IsEqualTo(2.0);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CreatePrior sets default Beta value.
    /// </summary>
    [Test]
    public async Task CreatePrior_SetsDefaultBeta()
    {
        var belief = AgentBelief.CreatePrior("claude-3", "DataAnalysis");

        await Assert.That(belief.Beta).IsEqualTo(AgentBelief.DefaultPriorBeta);
        await Assert.That(belief.Beta).IsEqualTo(2.0);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CreatePrior sets agent ID correctly.
    /// </summary>
    [Test]
    public async Task CreatePrior_SetsAgentId()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o-mini", "General");

        await Assert.That(belief.AgentId).IsEqualTo("gpt-4o-mini");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CreatePrior sets task category correctly.
    /// </summary>
    [Test]
    public async Task CreatePrior_SetsTaskCategory()
    {
        var belief = AgentBelief.CreatePrior("llama-3", "WebSearch");

        await Assert.That(belief.TaskCategory).IsEqualTo("WebSearch");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CreatePrior initializes observation count to zero.
    /// </summary>
    [Test]
    public async Task CreatePrior_SetsObservationCountToZero()
    {
        var belief = AgentBelief.CreatePrior("mistral", "Reasoning");

        await Assert.That(belief.ObservationCount).IsEqualTo(0);
    }

    // =============================================================================
    // B. WithSuccess Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithSuccess increments Alpha by 1.
    /// </summary>
    [Test]
    public async Task WithSuccess_IncrementsAlphaByOne()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");
        var originalAlpha = belief.Alpha;

        var updated = belief.WithSuccess();

        await Assert.That(updated.Alpha).IsEqualTo(originalAlpha + 1.0);
        await Assert.That(updated.Alpha).IsEqualTo(3.0);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithSuccess does not change Beta.
    /// </summary>
    [Test]
    public async Task WithSuccess_DoesNotChangeBeta()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");
        var originalBeta = belief.Beta;

        var updated = belief.WithSuccess();

        await Assert.That(updated.Beta).IsEqualTo(originalBeta);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithSuccess increments observation count.
    /// </summary>
    [Test]
    public async Task WithSuccess_IncrementsObservationCount()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");

        var updated = belief.WithSuccess();

        await Assert.That(updated.ObservationCount).IsEqualTo(1);
    }

    // Arrange
    //
    // Small delay to ensure timestamp difference
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithSuccess updates timestamp.
    /// </summary>
    [Test]
    public async Task WithSuccess_UpdatesTimestamp()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");
        var originalTimestamp = belief.UpdatedAt;

        await Task.Delay(10);

        var updated = belief.WithSuccess();

        await Assert.That(updated.UpdatedAt).IsGreaterThanOrEqualTo(originalTimestamp);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Original unchanged

    /// <summary>
    /// Verifies that WithSuccess returns new immutable instance.
    /// </summary>
    [Test]
    public async Task WithSuccess_ReturnsNewInstance()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");

        var updated = belief.WithSuccess();

        await Assert.That(updated).IsNotEqualTo(belief);
        await Assert.That(belief.Alpha).IsEqualTo(2.0);
    }

    // =============================================================================
    // C. WithFailure Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithFailure increments Beta by 1.
    /// </summary>
    [Test]
    public async Task WithFailure_IncrementsBetaByOne()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");
        var originalBeta = belief.Beta;

        var updated = belief.WithFailure();

        await Assert.That(updated.Beta).IsEqualTo(originalBeta + 1.0);
        await Assert.That(updated.Beta).IsEqualTo(3.0);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithFailure does not change Alpha.
    /// </summary>
    [Test]
    public async Task WithFailure_DoesNotChangeAlpha()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");
        var originalAlpha = belief.Alpha;

        var updated = belief.WithFailure();

        await Assert.That(updated.Alpha).IsEqualTo(originalAlpha);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithFailure increments observation count.
    /// </summary>
    [Test]
    public async Task WithFailure_IncrementsObservationCount()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");

        var updated = belief.WithFailure();

        await Assert.That(updated.ObservationCount).IsEqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Original unchanged

    /// <summary>
    /// Verifies that WithFailure returns new immutable instance.
    /// </summary>
    [Test]
    public async Task WithFailure_ReturnsNewInstance()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");

        var updated = belief.WithFailure();

        await Assert.That(updated).IsNotEqualTo(belief);
        await Assert.That(belief.Beta).IsEqualTo(2.0);
    }

    // =============================================================================
    // D. Mean Property Tests
    // =============================================================================

    // Arrange - Default prior: Alpha=2, Beta=2
    //
    // Act
    //
    // Assert - Expected: 2 / (2 + 2) = 0.5

    /// <summary>
    /// Verifies that Mean returns Alpha / (Alpha + Beta).
    /// </summary>
    [Test]
    public async Task Mean_ReturnsCorrectValue()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");

        var mean = belief.Mean;

        await Assert.That(mean).IsEqualTo(0.5);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Alpha=3, Beta=2: 3/(3+2) = 0.6 > 0.5

    /// <summary>
    /// Verifies that Mean increases after success.
    /// </summary>
    [Test]
    public async Task Mean_IncreasesAfterSuccess()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");
        var originalMean = belief.Mean;

        var updated = belief.WithSuccess();

        await Assert.That(updated.Mean).IsGreaterThan(originalMean);
        await Assert.That(updated.Mean).IsEqualTo(0.6);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Alpha=2, Beta=3: 2/(2+3) = 0.4 < 0.5

    /// <summary>
    /// Verifies that Mean decreases after failure.
    /// </summary>
    [Test]
    public async Task Mean_DecreasesAfterFailure()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");
        var originalMean = belief.Mean;

        var updated = belief.WithFailure();

        await Assert.That(updated.Mean).IsLessThan(originalMean);
        await Assert.That(updated.Mean).IsEqualTo(0.4);
    }

    // =============================================================================
    // E. Variance Property Tests
    // =============================================================================

    // Arrange - Default prior: Alpha=2, Beta=2
    //
    // Act
    //
    // Assert - Expected: (2*2) / ((4)² * 5) = 4 / 80 = 0.05

    /// <summary>
    /// Verifies that Variance returns correct formula: αβ / ((α+β)²(α+β+1)).
    /// </summary>
    [Test]
    public async Task Variance_ReturnsCorrectValue()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");

        var variance = belief.Variance;

        await Assert.That(variance).IsEqualTo(0.05);
    }

    // Arrange
    //
    // Act - Add several observations
    //
    // Assert - More observations = lower variance

    /// <summary>
    /// Verifies that Variance decreases with more observations.
    /// </summary>
    [Test]
    public async Task Variance_DecreasesWithMoreObservations()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");
        var originalVariance = belief.Variance;

        var updated = belief.WithSuccess().WithSuccess().WithFailure();

        await Assert.That(updated.Variance).IsLessThan(originalVariance);
    }

    // =============================================================================
    // F. Id Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Id is composite of AgentId and TaskCategory.
    /// </summary>
    [Test]
    public async Task Id_IsCompositeKey()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "CodeGeneration");

        var id = belief.Id;

        await Assert.That(id).IsEqualTo("gpt-4o_CodeGeneration");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Id contains underscore separator.
    /// </summary>
    [Test]
    public async Task Id_ContainsUnderscoreSeparator()
    {
        var belief = AgentBelief.CreatePrior("claude-3-opus", "DataAnalysis");

        var id = belief.Id;

        await Assert.That(id).Contains("_");
        await Assert.That(id).IsEqualTo("claude-3-opus_DataAnalysis");
    }

    // =============================================================================
    // G. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Original should be unchanged

    /// <summary>
    /// Verifies that original belief is unchanged after WithSuccess.
    /// </summary>
    [Test]
    public async Task Immutability_OriginalUnchangedAfterSuccess()
    {
        var original = AgentBelief.CreatePrior("gpt-4o", "General");
        var originalAlpha = original.Alpha;
        var originalBeta = original.Beta;
        var originalCount = original.ObservationCount;

        _ = original.WithSuccess();

        await Assert.That(original.Alpha).IsEqualTo(originalAlpha);
        await Assert.That(original.Beta).IsEqualTo(originalBeta);
        await Assert.That(original.ObservationCount).IsEqualTo(originalCount);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Original should be unchanged

    /// <summary>
    /// Verifies that original belief is unchanged after WithFailure.
    /// </summary>
    [Test]
    public async Task Immutability_OriginalUnchangedAfterFailure()
    {
        var original = AgentBelief.CreatePrior("gpt-4o", "General");
        var originalAlpha = original.Alpha;
        var originalBeta = original.Beta;
        var originalCount = original.ObservationCount;

        _ = original.WithFailure();

        await Assert.That(original.Alpha).IsEqualTo(originalAlpha);
        await Assert.That(original.Beta).IsEqualTo(originalBeta);
        await Assert.That(original.ObservationCount).IsEqualTo(originalCount);
    }

    // =============================================================================
    // H. Chained Updates Tests
    // =============================================================================

    // Arrange
    //
    // Act - 3 successes
    //
    // Assert - Alpha: 2 + 3 = 5, Beta: 2

    /// <summary>
    /// Verifies multiple chained successes update correctly.
    /// </summary>
    [Test]
    public async Task ChainedSuccesses_UpdatesCorrectly()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");

        var updated = belief.WithSuccess().WithSuccess().WithSuccess();

        await Assert.That(updated.Alpha).IsEqualTo(5.0);
        await Assert.That(updated.Beta).IsEqualTo(2.0);
        await Assert.That(updated.ObservationCount).IsEqualTo(3);
    }

    // Arrange
    //
    // Act - 2 failures
    //
    // Assert - Alpha: 2, Beta: 2 + 2 = 4

    /// <summary>
    /// Verifies multiple chained failures update correctly.
    /// </summary>
    [Test]
    public async Task ChainedFailures_UpdatesCorrectly()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");

        var updated = belief.WithFailure().WithFailure();

        await Assert.That(updated.Alpha).IsEqualTo(2.0);
        await Assert.That(updated.Beta).IsEqualTo(4.0);
        await Assert.That(updated.ObservationCount).IsEqualTo(2);
    }

    // Arrange
    //
    // Act - 2 successes, 1 failure
    //
    // Assert - Alpha: 2 + 2 = 4, Beta: 2 + 1 = 3

    /// <summary>
    /// Verifies mixed success and failure chain.
    /// </summary>
    [Test]
    public async Task MixedChain_UpdatesCorrectly()
    {
        var belief = AgentBelief.CreatePrior("gpt-4o", "General");

        var updated = belief.WithSuccess().WithFailure().WithSuccess();

        await Assert.That(updated.Alpha).IsEqualTo(4.0);
        await Assert.That(updated.Beta).IsEqualTo(3.0);
        await Assert.That(updated.ObservationCount).IsEqualTo(3);
    }
}
