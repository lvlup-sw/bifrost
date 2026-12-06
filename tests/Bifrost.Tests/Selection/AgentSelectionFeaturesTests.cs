// =============================================================================
// <copyright file="AgentSelectionFeaturesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Selection;

namespace Strategos.Tests.Selection;

/// <summary>
/// Unit tests for <see cref="AgentSelection.Features"/> property covering
/// contextual feature exposure in selection results.
/// </summary>
[Property("Category", "Unit")]
public class AgentSelectionFeaturesTests
{
    // =============================================================================
    // A. Features Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AgentSelection can store Features.
    /// </summary>
    [Test]
    public async Task Features_CanBeSet()
    {
        var features = new TaskFeatures
        {
            Category = TaskCategory.CodeGeneration,
            Complexity = 0.7,
            MatchedKeywords = ["implement", "function"],
        };

        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.CodeGeneration,
            Features = features,
        };

        await Assert.That(selection.Features).IsNotNull();
        await Assert.That(selection.Features!.Category).IsEqualTo(TaskCategory.CodeGeneration);
        await Assert.That(selection.Features.Complexity).IsEqualTo(0.7);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AgentSelection Features defaults to null.
    /// </summary>
    [Test]
    public async Task Features_DefaultsToNull()
    {
        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.General,
        };

        await Assert.That(selection.Features).IsNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Features can be explicitly set to null.
    /// </summary>
    [Test]
    public async Task Features_CanBeExplicitlyNull()
    {
        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.General,
            Features = null,
        };

        await Assert.That(selection.Features).IsNull();
    }

    // =============================================================================
    // B. Features Consistency Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Features.Category matches TaskCategory.
    /// </summary>
    [Test]
    public async Task Features_CategoryMatchesTaskCategory()
    {
        var features = TaskFeatures.CreateForCategory(TaskCategory.DataAnalysis);

        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.DataAnalysis,
            Features = features,
        };

        await Assert.That(selection.Features!.Category).IsEqualTo(selection.TaskCategory);
    }

    // =============================================================================
    // C. Features with Matched Keywords Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Features preserves matched keywords.
    /// </summary>
    [Test]
    public async Task Features_PreservesMatchedKeywords()
    {
        var features = new TaskFeatures
        {
            Category = TaskCategory.WebSearch,
            MatchedKeywords = ["search", "web", "lookup"],
        };

        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.WebSearch,
            Features = features,
        };

        await Assert.That(selection.Features!.MatchedKeywords).HasCount(3);
        await Assert.That(selection.Features.MatchedKeywords).Contains("search");
    }

    // =============================================================================
    // D. Features with Complexity Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Features preserves complexity score.
    /// </summary>
    [Test]
    public async Task Features_PreservesComplexity()
    {
        var features = new TaskFeatures
        {
            Category = TaskCategory.Reasoning,
            Complexity = 0.85,
        };

        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.Reasoning,
            Features = features,
        };

        await Assert.That(selection.Features!.Complexity).IsEqualTo(0.85);
        await Assert.That(selection.Features.IsComplex).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that simple task features are preserved.
    /// </summary>
    [Test]
    public async Task Features_PreservesSimpleTask()
    {
        var features = new TaskFeatures
        {
            Category = TaskCategory.TextGeneration,
            Complexity = 0.1,
        };

        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.TextGeneration,
            Features = features,
        };

        await Assert.That(selection.Features!.IsSimple).IsTrue();
        await Assert.That(selection.Features.IsComplex).IsFalse();
    }

    // =============================================================================
    // E. Record Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Original unchanged

    /// <summary>
    /// Verifies that Features is immutable with 'with' expression.
    /// </summary>
    [Test]
    public async Task Features_ImmutableWithExpression()
    {
        var originalFeatures = new TaskFeatures { Complexity = 0.3 };
        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = TaskCategory.General,
            Features = originalFeatures,
        };

        var newFeatures = new TaskFeatures { Complexity = 0.8 };

        var modified = selection with { Features = newFeatures };

        await Assert.That(selection.Features!.Complexity).IsEqualTo(0.3);
        await Assert.That(modified.Features!.Complexity).IsEqualTo(0.8);
    }

    // =============================================================================
    // F. All Categories with Features Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that all TaskCategory values work with Features.
    /// </summary>
    [Test]
    [Arguments(TaskCategory.General)]
    [Arguments(TaskCategory.CodeGeneration)]
    [Arguments(TaskCategory.DataAnalysis)]
    [Arguments(TaskCategory.WebSearch)]
    [Arguments(TaskCategory.FileOperation)]
    [Arguments(TaskCategory.Reasoning)]
    [Arguments(TaskCategory.TextGeneration)]
    public async Task Features_WorksWithAllCategories(TaskCategory category)
    {
        var features = TaskFeatures.CreateForCategory(category);

        var selection = new AgentSelection
        {
            SelectedAgentId = "agent-1",
            TaskCategory = category,
            Features = features,
        };

        await Assert.That(selection.Features!.Category).IsEqualTo(category);
        await Assert.That(selection.TaskCategory).IsEqualTo(category);
    }
}
