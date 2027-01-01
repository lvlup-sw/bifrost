// =============================================================================
// <copyright file="WorkflowBudgetTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Orchestration.Budget;

namespace Bifrost.Infrastructure.Tests.Budget;

/// <summary>
/// Unit tests for <see cref="WorkflowBudget"/> verifying budget management
/// and scarcity calculation caching.
/// </summary>
[Property("Category", "Unit")]
public sealed class WorkflowBudgetTests
{
    // =============================================================================
    // A. OverallScarcity Caching Tests
    // =============================================================================

    // Arrange
    //
    // Act - Access OverallScarcity multiple times
    //
    // Assert - All accesses should return the same value
    //
    // Assert - Scarcity should only be computed once (mock accessed once per resource)

    /// <summary>
    /// Verifies that OverallScarcity is computed once and cached for subsequent accesses.
    /// </summary>
    /// <remarks>
    /// This test verifies the optimization where the OverallScarcity property
    /// is computed lazily and cached rather than iterating over all resources
    /// on every access.
    /// </remarks>
    [Test]
    public async Task OverallScarcity_AccessedMultipleTimes_ComputesOnce()
    {
        var accessCount = 0;
        var mockBudget = Substitute.For<IResourceBudget>();
        mockBudget.Scarcity.Returns(_ =>
        {
            accessCount++;
            return ScarcityLevel.Normal;
        });

        var budget = new WorkflowBudget
        {
            BudgetId = "test-budget",
            WorkflowId = "test-workflow",
            Resources = new Dictionary<ResourceType, IResourceBudget>
            {
                [ResourceType.Steps] = mockBudget
            }
        };

        var scarcity1 = budget.OverallScarcity;
        var scarcity2 = budget.OverallScarcity;
        var scarcity3 = budget.OverallScarcity;

        await Assert.That(scarcity1).IsEqualTo(ScarcityLevel.Normal);
        await Assert.That(scarcity2).IsEqualTo(ScarcityLevel.Normal);
        await Assert.That(scarcity3).IsEqualTo(ScarcityLevel.Normal);

        await Assert.That(accessCount).IsEqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Should return Critical (highest ordinal)

    /// <summary>
    /// Verifies that OverallScarcity returns the maximum scarcity level from all resources.
    /// </summary>
    [Test]
    public async Task OverallScarcity_WithMultipleResources_ReturnsMaxScarcity()
    {
        var abundantBudget = Substitute.For<IResourceBudget>();
        abundantBudget.Scarcity.Returns(ScarcityLevel.Abundant);

        var criticalBudget = Substitute.For<IResourceBudget>();
        criticalBudget.Scarcity.Returns(ScarcityLevel.Critical);

        var normalBudget = Substitute.For<IResourceBudget>();
        normalBudget.Scarcity.Returns(ScarcityLevel.Normal);

        var budget = new WorkflowBudget
        {
            BudgetId = "test-budget",
            WorkflowId = "test-workflow",
            Resources = new Dictionary<ResourceType, IResourceBudget>
            {
                [ResourceType.Steps] = abundantBudget,
                [ResourceType.Tokens] = criticalBudget,
                [ResourceType.Executions] = normalBudget
            }
        };

        var scarcity = budget.OverallScarcity;

        await Assert.That(scarcity).IsEqualTo(ScarcityLevel.Critical);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that OverallScarcity returns Abundant when no resources are defined.
    /// </summary>
    [Test]
    public async Task OverallScarcity_WithNoResources_ReturnsAbundant()
    {
        var budget = new WorkflowBudget
        {
            BudgetId = "test-budget",
            WorkflowId = "test-workflow",
            Resources = new Dictionary<ResourceType, IResourceBudget>()
        };

        var scarcity = budget.OverallScarcity;

        await Assert.That(scarcity).IsEqualTo(ScarcityLevel.Abundant);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Scarce level should have multiplier of 3.0

    /// <summary>
    /// Verifies that ScarcityMultiplier is correctly calculated based on cached OverallScarcity.
    /// </summary>
    [Test]
    public async Task ScarcityMultiplier_WithCachedOverallScarcity_ReturnsCorrectValue()
    {
        var scarceBudget = Substitute.For<IResourceBudget>();
        scarceBudget.Scarcity.Returns(ScarcityLevel.Scarce);

        var budget = new WorkflowBudget
        {
            BudgetId = "test-budget",
            WorkflowId = "test-workflow",
            Resources = new Dictionary<ResourceType, IResourceBudget>
            {
                [ResourceType.Steps] = scarceBudget
            }
        };

        var multiplier = budget.ScarcityMultiplier;

        await Assert.That(multiplier).IsEqualTo(3.0);
    }

    // =============================================================================
    // B. Cache Invalidation Tests (Record Copy Behavior)
    // =============================================================================

    // Arrange - Create budget with Abundant resource
    //
    // Access scarcity to force caching on original
    //
    // Act - Add a Critical resource via WithResource
    //
    // Assert - New budget should compute Critical (not stale Abundant)
    //
    // Original should still be Abundant (immutability preserved)

    /// <summary>
    /// Verifies that OverallScarcity is recomputed after WithResource creates a copy.
    /// </summary>
    /// <remarks>
    /// This test validates that the Lazy cache is properly reset when a record copy
    /// is created via WithResource. Without proper cache invalidation, the copied
    /// record would return stale scarcity values from the original instance.
    /// </remarks>
    [Test]
    public async Task OverallScarcity_AfterWithResource_RecomputesFromNewResources()
    {
        var abundantBudget = Substitute.For<IResourceBudget>();
        abundantBudget.Scarcity.Returns(ScarcityLevel.Abundant);

        var originalBudget = new WorkflowBudget
        {
            BudgetId = "test-budget",
            WorkflowId = "test-workflow",
            Resources = new Dictionary<ResourceType, IResourceBudget>
            {
                [ResourceType.Steps] = abundantBudget
            }
        };

        var originalScarcity = originalBudget.OverallScarcity;
        await Assert.That(originalScarcity).IsEqualTo(ScarcityLevel.Abundant);

        var criticalBudget = Substitute.For<IResourceBudget>();
        criticalBudget.Scarcity.Returns(ScarcityLevel.Critical);

        var updatedBudget = (WorkflowBudget)originalBudget.WithResource(ResourceType.Tokens, criticalBudget);

        var updatedScarcity = updatedBudget.OverallScarcity;
        await Assert.That(updatedScarcity).IsEqualTo(ScarcityLevel.Critical);

        await Assert.That(originalBudget.OverallScarcity).IsEqualTo(ScarcityLevel.Abundant);
    }

    // Arrange - Create budget with Normal scarcity resource
    //
    // When consumed, scarcity becomes Critical
    //
    // Access scarcity to force caching on original
    //
    // Act - Consume resources (causing scarcity change)
    //
    // Assert - New budget should compute Critical (not stale Normal)
    //
    // Original should still be Normal (immutability preserved)

    /// <summary>
    /// Verifies that OverallScarcity is recomputed after WithConsumption creates a copy.
    /// </summary>
    /// <remarks>
    /// When consumption changes a resource's scarcity level, the copied budget
    /// must reflect the new scarcity, not the cached value from before consumption.
    /// </remarks>
    [Test]
    public async Task OverallScarcity_AfterWithConsumption_RecomputesFromUpdatedResources()
    {
        var normalBudget = Substitute.For<IResourceBudget>();
        normalBudget.Scarcity.Returns(ScarcityLevel.Normal);
        normalBudget.HasSufficient(Arg.Any<double>()).Returns(true);

        var consumedBudget = Substitute.For<IResourceBudget>();
        consumedBudget.Scarcity.Returns(ScarcityLevel.Critical);
        normalBudget.WithConsumption(Arg.Any<double>()).Returns(consumedBudget);

        var originalBudget = new WorkflowBudget
        {
            BudgetId = "test-budget",
            WorkflowId = "test-workflow",
            Resources = new Dictionary<ResourceType, IResourceBudget>
            {
                [ResourceType.Steps] = normalBudget
            }
        };

        var originalScarcity = originalBudget.OverallScarcity;
        await Assert.That(originalScarcity).IsEqualTo(ScarcityLevel.Normal);

        var updatedBudget = (WorkflowBudget)originalBudget.WithConsumption(ResourceType.Steps, 100);

        var updatedScarcity = updatedBudget.OverallScarcity;
        await Assert.That(updatedScarcity).IsEqualTo(ScarcityLevel.Critical);

        await Assert.That(originalBudget.OverallScarcity).IsEqualTo(ScarcityLevel.Normal);
    }

    /// <summary>
    /// Verifies that WorkflowBudget.Create is deterministic and uses a stable BudgetId without ambient randomness.
    /// </summary>
    [Test]
    public async Task Create_IsDeterministicAndDerivesStableBudgetId()
    {
        var first = WorkflowBudget.Create("wf-42", steps: 10, tokens: 1000);
        var second = WorkflowBudget.Create("wf-42", steps: 10, tokens: 1000);
        var explicitId = WorkflowBudget.Create("wf-42", steps: 10, tokens: 1000, budgetId: "custom-budget-1");

        await Assert.That(first.BudgetId).IsEqualTo("budget-wf-42");
        await Assert.That(second.BudgetId).IsEqualTo(first.BudgetId);
        await Assert.That(explicitId.BudgetId).IsEqualTo("custom-budget-1");
        await Assert.That(first.Resources.Count).IsEqualTo(5);

        var consumed = (WorkflowBudget)first.WithConsumption(ResourceType.Steps, 3);
        await Assert.That(first.Resources[ResourceType.Steps].Consumed).IsEqualTo(0);
        await Assert.That(consumed.Resources[ResourceType.Steps].Consumed).IsEqualTo(3);
    }
}
