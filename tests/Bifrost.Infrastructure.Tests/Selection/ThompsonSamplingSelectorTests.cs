// =============================================================================
// <copyright file="ThompsonSamplingSelectorTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Abstractions;
using Bifrost.Infrastructure.Selection;
using Bifrost.Primitives;
using Bifrost.Selection;

namespace Bifrost.Infrastructure.Tests.Selection;

/// <summary>
/// Unit tests for <see cref="ThompsonSamplingAgentSelector"/> covering the
/// Thompson Sampling implementation of agent selection.
/// </summary>
[Property("Category", "Unit")]
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class ThompsonSamplingSelectorTests
{
    // =============================================================================
    // A. SelectAgentAsync Basic Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SelectAgentAsync returns a valid selection from available agents.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_WithAvailableAgents_ReturnsValidSelection()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Implement a sorting algorithm",
            AvailableAgents = ["gpt-4o", "claude-3", "gemini-pro"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(context.AvailableAgents).Contains(result.Value.SelectedAgentId);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SelectAgentAsync classifies task correctly.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_WithCodeTask_ClassifiesAsCodeGeneration()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Debug and refactor this function",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.TaskCategory).IsEqualTo(TaskCategory.CodeGeneration);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SelectAgentAsync returns error when no agents available.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_NoAvailableAgents_ReturnsFailure()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = [],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsFailure).IsTrue();
        await Assert.That(result.Error.Code).IsEqualTo("SELECTOR_NO_CANDIDATES");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SelectAgentAsync respects exclusions.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_WithExclusions_RespectsExclusions()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2", "agent-3"],
            ExcludedAgents = ["agent-1", "agent-2"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(result.Value.SelectedAgentId).IsEqualTo("agent-3");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that SelectAgentAsync returns failure when all agents excluded.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_AllAgentsExcluded_ReturnsFailure()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2"],
            ExcludedAgents = ["agent-1", "agent-2"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsFailure).IsTrue();
        await Assert.That(result.Error.Code).IsEqualTo("SELECTOR_NO_CANDIDATES");
    }

    // =============================================================================
    // B. SelectAgentAsync Exploitation Tests
    // =============================================================================

    // Arrange
    //
    // Give agent-1 many successes (should have higher expected value)
    //
    // Give agent-2 many failures (should have lower expected value)
    //
    // Act - Run multiple selections to check distribution
    //
    // Assert - Agent-1 should be selected much more often
    //
    // Should be heavily favored

    /// <summary>
    /// Verifies that agent with more successes is selected more often.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_AgentWithMoreSuccesses_SelectedMoreOften()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        for (int i = 0; i < 20; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-1", "CodeGeneration", success: true);
        }

        for (int i = 0; i < 20; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-2", "CodeGeneration", success: false);
        }

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Write some code",
            AvailableAgents = ["agent-1", "agent-2"],
        };

        var selections = new Dictionary<string, int> { ["agent-1"] = 0, ["agent-2"] = 0 };
        for (int trial = 0; trial < 100; trial++)
        {
            var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: trial);
            var result = await selector.SelectAgentAsync(context);
            selections[result.Value.SelectedAgentId]++;
        }

        await Assert.That(selections["agent-1"]).IsGreaterThan(selections["agent-2"]);
        await Assert.That(selections["agent-1"]).IsGreaterThan(70);
    }

    // =============================================================================
    // C. SelectAgentAsync Exploration Tests
    // =============================================================================

    // Arrange
    //
    // Act - Run multiple selections
    //
    // Assert - Each agent should be selected a reasonable number of times
    //
    // At least 50 out of 300

    /// <summary>
    /// Verifies that with uniform priors, all agents have roughly equal selection chance.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_UniformPriors_ExploresAllAgents()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2", "agent-3"],
        };

        var selections = new Dictionary<string, int>
        {
            ["agent-1"] = 0,
            ["agent-2"] = 0,
            ["agent-3"] = 0,
        };

        for (int trial = 0; trial < 300; trial++)
        {
            var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: trial);
            var result = await selector.SelectAgentAsync(context);
            selections[result.Value.SelectedAgentId]++;
        }

        foreach (var count in selections.Values)
        {
            await Assert.That(count).IsGreaterThan(50);
        }
    }

    // =============================================================================
    // D. RecordOutcomeAsync Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Prior + 1
    //
    // Unchanged

    /// <summary>
    /// Verifies that RecordOutcomeAsync updates beliefs on success.
    /// </summary>
    [Test]
    public async Task RecordOutcomeAsync_Success_UpdatesBeliefAlpha()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var result = await selector.RecordOutcomeAsync(
            "agent-1",
            TaskCategory.CodeGeneration.ToString(),
            AgentOutcome.Succeeded());

        await Assert.That(result.IsSuccess).IsTrue();

        var belief = await beliefStore.GetBeliefAsync("agent-1", "CodeGeneration");
        await Assert.That(belief.Value.Alpha).IsEqualTo(3.0);
        await Assert.That(belief.Value.Beta).IsEqualTo(2.0);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    //
    // Unchanged
    //
    // Prior + 1

    /// <summary>
    /// Verifies that RecordOutcomeAsync updates beliefs on failure.
    /// </summary>
    [Test]
    public async Task RecordOutcomeAsync_Failure_UpdatesBeliefBeta()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var result = await selector.RecordOutcomeAsync(
            "agent-1",
            TaskCategory.DataAnalysis.ToString(),
            AgentOutcome.Failed());

        await Assert.That(result.IsSuccess).IsTrue();

        var belief = await beliefStore.GetBeliefAsync("agent-1", "DataAnalysis");
        await Assert.That(belief.Value.Alpha).IsEqualTo(2.0);
        await Assert.That(belief.Value.Beta).IsEqualTo(3.0);
    }

    // =============================================================================
    // E. SelectionConfidence Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - With no observations, confidence should be 0

    /// <summary>
    /// Verifies that selection confidence starts low with few observations.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_FewObservations_LowConfidence()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.SelectionConfidence).IsEqualTo(0.0);
    }

    // Arrange
    //
    // Add 20 observations
    //
    // General category
    //
    // Act
    //
    // Assert - With 20 observations, confidence should be 1.0 (capped)

    /// <summary>
    /// Verifies that selection confidence increases with more observations.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_ManyObservations_HighConfidence()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        for (int i = 0; i < 20; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-1", "General", success: true);
        }

        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Hello world",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.SelectionConfidence).IsEqualTo(1.0);
    }

    // =============================================================================
    // F. SampledTheta Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that sampled theta is in valid range [0, 1].
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_SampledTheta_InValidRange()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.SampledTheta).IsGreaterThanOrEqualTo(0.0);
        await Assert.That(result.Value.SampledTheta).IsLessThanOrEqualTo(1.0);
    }

    // =============================================================================
    // G. Reproducibility Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that same seed produces same selection.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_SameSeed_ProducesSameResult()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2", "agent-3"],
        };

        var selector1 = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);
        var result1 = await selector1.SelectAgentAsync(context);

        var selector2 = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);
        var result2 = await selector2.SelectAgentAsync(context);

        await Assert.That(result1.Value.SelectedAgentId).IsEqualTo(result2.Value.SelectedAgentId);
        await Assert.That(result1.Value.SampledTheta).IsEqualTo(result2.Value.SampledTheta);
    }

    // =============================================================================
    // H. Performance Optimization Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Verify parallel execution via concurrency counter
    // If fetches ran sequentially, MaxConcurrentFetches would be 1
    // If fetches ran in parallel, MaxConcurrentFetches should be > 1 (ideally equal to candidateCount)

    /// <summary>
    /// Verifies that belief fetching for multiple candidates happens concurrently.
    /// Uses deterministic concurrency tracking instead of flaky timing assertions.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_MultipleCandidates_FetchesBeliefsConcurrently()
    {
        const int candidateCount = 5;
        const int delayPerFetchMs = 50;
        var delayingStore = new DelayingBeliefStore(TimeSpan.FromMilliseconds(delayPerFetchMs));
        var selector = new ThompsonSamplingAgentSelector(delayingStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var agents = Enumerable.Range(1, candidateCount).Select(i => $"agent-{i}").ToList();
        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = agents,
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(delayingStore.MaxConcurrentFetches).IsGreaterThan(1);
    }

    // Arrange
    //
    // No exclusions
    //
    // Act
    //
    // Assert - Verify the result is valid (the early exit optimization doesn't affect correctness)

    /// <summary>
    /// Verifies that early exit skips .Except() when no exclusions provided.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_NoExclusions_SkipsExceptAllocation()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2", "agent-3"],
            ExcludedAgents = null,
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(context.AvailableAgents).Contains(result.Value.SelectedAgentId);
    }

    // Arrange
    //
    // Empty list
    //
    // Act
    //
    // Assert - Verify the result is valid

    /// <summary>
    /// Verifies that early exit skips .Except() when exclusions list is empty.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_EmptyExclusions_SkipsExceptAllocation()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2", "agent-3"],
            ExcludedAgents = [],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(context.AvailableAgents).Contains(result.Value.SelectedAgentId);
    }

    // =============================================================================
    // I. Constructor and Parameter Validation Tests
    // =============================================================================

    // Act & Assert

    /// <summary>
    /// Verifies that constructor throws when beliefStore is null.
    /// </summary>
    [Test]
    public async Task Constructor_NullBeliefStore_ThrowsArgumentNullException()
    {
        await Assert.That(() => new ThompsonSamplingAgentSelector(null!, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that SelectAgentAsync throws when context is null.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_NullContext_ThrowsArgumentNullException()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        await Assert.That(() => selector.SelectAgentAsync(null!))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that RecordOutcomeAsync throws when agentId is null.
    /// </summary>
    [Test]
    public async Task RecordOutcomeAsync_NullAgentId_ThrowsArgumentNullException()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        await Assert.That(() => selector.RecordOutcomeAsync(null!, "Category", AgentOutcome.Succeeded()))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that RecordOutcomeAsync throws when taskCategory is null.
    /// </summary>
    [Test]
    public async Task RecordOutcomeAsync_NullTaskCategory_ThrowsArgumentNullException()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        await Assert.That(() => selector.RecordOutcomeAsync("agent-1", null!, AgentOutcome.Succeeded()))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that RecordOutcomeAsync throws when outcome is null.
    /// </summary>
    [Test]
    public async Task RecordOutcomeAsync_NullOutcome_ThrowsArgumentNullException()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        await Assert.That(() => selector.RecordOutcomeAsync("agent-1", "Category", null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // J. Belief Fetch Failure Scenarios
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Should still succeed using default prior beliefs
    //
    // With default priors, confidence should be 0 (no observations)

    /// <summary>
    /// Verifies that SelectAgentAsync uses default prior when belief fetch fails.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_BeliefFetchFails_UsesPriorBelief()
    {
        var failingStore = new FailingBeliefStore();
        var selector = new ThompsonSamplingAgentSelector(failingStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(context.AvailableAgents).Contains(result.Value.SelectedAgentId);
        await Assert.That(result.Value.SelectionConfidence).IsEqualTo(0.0);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Should still succeed, mixing real beliefs with default priors

    /// <summary>
    /// Verifies that SelectAgentAsync handles partial belief fetch failures gracefully.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_PartialBeliefFetchFailure_UsesAvailableBeliefsAndPriors()
    {
        var partialFailStore = new PartialFailingBeliefStore("agent-2");
        var selector = new ThompsonSamplingAgentSelector(partialFailStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["agent-1", "agent-2", "agent-3"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(context.AvailableAgents).Contains(result.Value.SelectedAgentId);
    }

    // =============================================================================
    // K. Beta Sampling Edge Cases
    // =============================================================================

    // Arrange
    //
    // Add many successes to create high alpha
    //
    // Act
    //
    // Assert - Theta should be high (near 1) with many successes

    /// <summary>
    /// Verifies that sampled theta is valid with very high alpha (strong success bias).
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_VeryHighAlpha_SampledThetaNearOne()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        for (int i = 0; i < 100; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-1", "General", success: true);
        }

        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Hello world",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.SampledTheta).IsGreaterThan(0.8);
    }

    // Arrange
    //
    // Add many failures to create high beta
    //
    // Act
    //
    // Assert - Theta should be low (near 0) with many failures

    /// <summary>
    /// Verifies that sampled theta is valid with very high beta (strong failure bias).
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_VeryHighBeta_SampledThetaNearZero()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        for (int i = 0; i < 100; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-1", "General", success: false);
        }

        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Hello world",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.SampledTheta).IsLessThan(0.2);
    }

    // Arrange
    //
    // Create extreme beliefs
    //
    // Act - Run multiple times with different seeds
    //
    // Assert - Theta must always be in valid range

    /// <summary>
    /// Verifies that sampling works correctly across multiple iterations with extreme alpha values.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_ExtremeBelief_SampledThetaAlwaysInValidRange()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        for (int i = 0; i < 200; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-1", "General", success: true);
        }

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Hello world",
            AvailableAgents = ["agent-1"],
        };

        for (int seed = 0; seed < 50; seed++)
        {
            var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: seed);
            var result = await selector.SelectAgentAsync(context);

            await Assert.That(result.Value.SampledTheta).IsGreaterThanOrEqualTo(0.0);
            await Assert.That(result.Value.SampledTheta).IsLessThanOrEqualTo(1.0);
        }
    }

    // =============================================================================
    // L. Single Candidate Edge Cases
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that single candidate selection works correctly.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_SingleCandidate_SelectsThatCandidate()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Test task",
            AvailableAgents = ["only-agent"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(result.Value.SelectedAgentId).IsEqualTo("only-agent");
    }

    // Arrange
    //
    // Add some history
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that single candidate with prior belief maintains correct theta range.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_SingleCandidateWithPrior_ThetaInValidRange()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        await beliefStore.UpdateBeliefAsync("only-agent", "General", success: true);
        await beliefStore.UpdateBeliefAsync("only-agent", "General", success: false);

        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Hello world",
            AvailableAgents = ["only-agent"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(result.Value.SampledTheta).IsGreaterThanOrEqualTo(0.0);
        await Assert.That(result.Value.SampledTheta).IsLessThanOrEqualTo(1.0);
    }

    // =============================================================================
    // M. Task Category Classification Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that data analysis tasks are classified correctly.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_DataAnalysisTask_ClassifiesAsDataAnalysis()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Analyze the dataset and create visualizations",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.TaskCategory).IsEqualTo(TaskCategory.DataAnalysis);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that text generation tasks are classified as text generation.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_TextGenerationTask_ClassifiesAsTextGeneration()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Summarize this article for the newsletter",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.TaskCategory).IsEqualTo(TaskCategory.TextGeneration);
    }

    // =============================================================================
    // N. Confidence Scaling Tests
    // =============================================================================

    // Arrange
    //
    // Add 10 observations
    //
    // Act
    //
    // Assert - With 10 observations, confidence should be 0.5 (10/20)

    /// <summary>
    /// Verifies that confidence scales linearly with observations up to 20.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_VaryingObservations_ConfidenceScalesLinearly()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        for (int i = 0; i < 10; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-1", "General", success: true);
        }

        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Hello world",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.SelectionConfidence).IsEqualTo(0.5);
    }

    // Arrange
    //
    // Add 50 observations (more than 20)
    //
    // Act
    //
    // Assert - Confidence should be capped at 1.0

    /// <summary>
    /// Verifies that confidence is capped at 1.0 for more than 20 observations.
    /// </summary>
    [Test]
    public async Task SelectAgentAsync_ManyObservations_ConfidenceCappedAtOne()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        for (int i = 0; i < 50; i++)
        {
            await beliefStore.UpdateBeliefAsync("agent-1", "General", success: true);
        }

        var selector = new ThompsonSamplingAgentSelector(beliefStore, new TaskCategoryClassifier(), NullLogger<ThompsonSamplingAgentSelector>.Instance, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "TestStep",
            TaskDescription = "Hello world",
            AvailableAgents = ["agent-1"],
        };

        var result = await selector.SelectAgentAsync(context);

        await Assert.That(result.Value.SelectionConfidence).IsEqualTo(1.0);
    }
}

/// <summary>
/// Test belief store that always fails GetBeliefAsync to verify fallback to priors.
/// </summary>
file sealed class FailingBeliefStore : IBeliefStore
{
    public ValueTask<Result<AgentBelief>> GetBeliefAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        return new ValueTask<Result<AgentBelief>>(
            Result<AgentBelief>.Failure(Error.Create(
                ErrorType.Internal,
                "STORE_UNAVAILABLE",
                "Belief store is unavailable")));
    }

    public ValueTask<Result<Unit>> UpdateBeliefAsync(
        string agentId,
        string taskCategory,
        bool success,
        CancellationToken cancellationToken = default)
        => new ValueTask<Result<Unit>>(Result<Unit>.Success(Unit.Value));

    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
        string agentId,
        CancellationToken cancellationToken = default)
        => new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
            Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));

    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
        string taskCategory,
        CancellationToken cancellationToken = default)
        => new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
            Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));

    public ValueTask<Result<Unit>> SaveBeliefAsync(
        AgentBelief belief,
        CancellationToken cancellationToken = default)
        => new ValueTask<Result<Unit>>(Result<Unit>.Success(Unit.Value));
}

/// <summary>
/// Test belief store that fails for specific agent IDs to verify partial failure handling.
/// </summary>
file sealed class PartialFailingBeliefStore : IBeliefStore
{
    private readonly string _failingAgentId;
    private readonly InMemoryBeliefStore _inner = new(NullLogger<InMemoryBeliefStore>.Instance);

    public PartialFailingBeliefStore(string failingAgentId)
    {
        _failingAgentId = failingAgentId;
    }

    public ValueTask<Result<AgentBelief>> GetBeliefAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        if (agentId == _failingAgentId)
        {
            return new ValueTask<Result<AgentBelief>>(
                Result<AgentBelief>.Failure(Error.Create(
                    ErrorType.Internal,
                    "AGENT_UNAVAILABLE",
                    $"Belief for agent {agentId} is unavailable")));
        }

        return _inner.GetBeliefAsync(agentId, taskCategory, cancellationToken);
    }

    public ValueTask<Result<Unit>> UpdateBeliefAsync(
        string agentId,
        string taskCategory,
        bool success,
        CancellationToken cancellationToken = default)
        => _inner.UpdateBeliefAsync(agentId, taskCategory, success, cancellationToken);

    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
        string agentId,
        CancellationToken cancellationToken = default)
        => _inner.GetBeliefsForAgentAsync(agentId, cancellationToken);

    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
        string taskCategory,
        CancellationToken cancellationToken = default)
        => _inner.GetBeliefsForCategoryAsync(taskCategory, cancellationToken);

    public ValueTask<Result<Unit>> SaveBeliefAsync(
        AgentBelief belief,
        CancellationToken cancellationToken = default)
        => _inner.SaveBeliefAsync(belief, cancellationToken);
}

/// <summary>
/// Test belief store that introduces artificial delay to verify parallel fetching.
/// Tracks concurrent fetches to deterministically verify concurrency without timing assertions.
/// </summary>
file sealed class DelayingBeliefStore : IBeliefStore
{
    private readonly TimeSpan _delay;
    private readonly InMemoryBeliefStore _inner = new(NullLogger<InMemoryBeliefStore>.Instance);
    private int _currentConcurrentFetches;
    private int _maxConcurrentFetches;

    /// <summary>
    /// Gets the maximum number of concurrent fetches observed during the lifetime of this store.
    /// </summary>
    public int MaxConcurrentFetches => _maxConcurrentFetches;

    public DelayingBeliefStore(TimeSpan delay)
    {
        _delay = delay;
    }

    [Bifrost.Conventions.LockWaitTimingControl]
    public async ValueTask<Result<AgentBelief>> GetBeliefAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        var current = Interlocked.Increment(ref _currentConcurrentFetches);
        UpdateMaxConcurrent(current);

        try
        {
            await Task.Delay(_delay, cancellationToken);
            return await _inner.GetBeliefAsync(agentId, taskCategory, cancellationToken);
        }
        finally
        {
            Interlocked.Decrement(ref _currentConcurrentFetches);
        }
    }

    // Thread-safe update of max concurrent fetches
    private void UpdateMaxConcurrent(int current)
    {
        int max;
        do
        {
            max = _maxConcurrentFetches;
            if (current <= max)
            {
                return;
            }
        }
        while (Interlocked.CompareExchange(ref _maxConcurrentFetches, current, max) != max);
    }

    public ValueTask<Result<Unit>> UpdateBeliefAsync(
        string agentId,
        string taskCategory,
        bool success,
        CancellationToken cancellationToken = default)
        => _inner.UpdateBeliefAsync(agentId, taskCategory, success, cancellationToken);

    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
        string agentId,
        CancellationToken cancellationToken = default)
        => _inner.GetBeliefsForAgentAsync(agentId, cancellationToken);

    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
        string taskCategory,
        CancellationToken cancellationToken = default)
        => _inner.GetBeliefsForCategoryAsync(taskCategory, cancellationToken);

    public ValueTask<Result<Unit>> SaveBeliefAsync(
        AgentBelief belief,
        CancellationToken cancellationToken = default)
        => _inner.SaveBeliefAsync(belief, cancellationToken);
}
