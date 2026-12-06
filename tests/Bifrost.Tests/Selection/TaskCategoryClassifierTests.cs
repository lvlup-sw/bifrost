// =============================================================================
// <copyright file="TaskCategoryClassifierTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Selection;

namespace Strategos.Tests.Selection;

/// <summary>
/// Unit tests for <see cref="TaskCategoryClassifier"/> covering task
/// description classification into <see cref="TaskCategory"/> values.
/// </summary>
[Property("Category", "Unit")]
public class TaskCategoryClassifierTests
{
    // =============================================================================
    // A. CodeGeneration Classification Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "code" keyword returns CodeGeneration.
    /// </summary>
    [Test]
    public async Task Classify_ContainsCode_ReturnsCodeGeneration()
    {
        var result = new TaskCategoryClassifier().Classify("Write some code for me");

        await Assert.That(result).IsEqualTo(TaskCategory.CodeGeneration);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "implement" keyword returns CodeGeneration.
    /// </summary>
    [Test]
    public async Task Classify_ContainsImplement_ReturnsCodeGeneration()
    {
        var result = new TaskCategoryClassifier().Classify("Implement a new feature");

        await Assert.That(result).IsEqualTo(TaskCategory.CodeGeneration);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "debug" keyword returns CodeGeneration.
    /// </summary>
    [Test]
    public async Task Classify_ContainsDebug_ReturnsCodeGeneration()
    {
        var result = new TaskCategoryClassifier().Classify("Debug this issue");

        await Assert.That(result).IsEqualTo(TaskCategory.CodeGeneration);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "refactor" keyword returns CodeGeneration.
    /// </summary>
    [Test]
    public async Task Classify_ContainsRefactor_ReturnsCodeGeneration()
    {
        var result = new TaskCategoryClassifier().Classify("Refactor the legacy module");

        await Assert.That(result).IsEqualTo(TaskCategory.CodeGeneration);
    }

    // =============================================================================
    // B. DataAnalysis Classification Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "analyze" keyword returns DataAnalysis.
    /// </summary>
    [Test]
    public async Task Classify_ContainsAnalyze_ReturnsDataAnalysis()
    {
        var result = new TaskCategoryClassifier().Classify("Analyze the sales data");

        await Assert.That(result).IsEqualTo(TaskCategory.DataAnalysis);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "statistics" keyword returns DataAnalysis.
    /// </summary>
    [Test]
    public async Task Classify_ContainsStatistics_ReturnsDataAnalysis()
    {
        var result = new TaskCategoryClassifier().Classify("Calculate statistics for the dataset");

        await Assert.That(result).IsEqualTo(TaskCategory.DataAnalysis);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "chart" keyword returns DataAnalysis.
    /// </summary>
    [Test]
    public async Task Classify_ContainsChart_ReturnsDataAnalysis()
    {
        var result = new TaskCategoryClassifier().Classify("Create a chart showing trends");

        await Assert.That(result).IsEqualTo(TaskCategory.DataAnalysis);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "visualize" keyword returns DataAnalysis.
    /// </summary>
    [Test]
    public async Task Classify_ContainsVisualize_ReturnsDataAnalysis()
    {
        var result = new TaskCategoryClassifier().Classify("Visualize the correlation between values");

        await Assert.That(result).IsEqualTo(TaskCategory.DataAnalysis);
    }

    // =============================================================================
    // C. WebSearch Classification Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "search" keyword returns WebSearch.
    /// </summary>
    [Test]
    public async Task Classify_ContainsSearch_ReturnsWebSearch()
    {
        var result = new TaskCategoryClassifier().Classify("Search for information about topic");

        await Assert.That(result).IsEqualTo(TaskCategory.WebSearch);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "browse" keyword returns WebSearch.
    /// </summary>
    [Test]
    public async Task Classify_ContainsBrowse_ReturnsWebSearch()
    {
        var result = new TaskCategoryClassifier().Classify("Browse the web for results");

        await Assert.That(result).IsEqualTo(TaskCategory.WebSearch);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "internet" keyword returns WebSearch.
    /// </summary>
    [Test]
    public async Task Classify_ContainsInternet_ReturnsWebSearch()
    {
        var result = new TaskCategoryClassifier().Classify("Look on the internet for answers");

        await Assert.That(result).IsEqualTo(TaskCategory.WebSearch);
    }

    // =============================================================================
    // D. FileOperation Classification Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "file" keyword returns FileOperation.
    /// </summary>
    [Test]
    public async Task Classify_ContainsFile_ReturnsFileOperation()
    {
        var result = new TaskCategoryClassifier().Classify("Read the file contents");

        await Assert.That(result).IsEqualTo(TaskCategory.FileOperation);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "directory" keyword returns FileOperation.
    /// </summary>
    [Test]
    public async Task Classify_ContainsDirectory_ReturnsFileOperation()
    {
        var result = new TaskCategoryClassifier().Classify("List the directory");

        await Assert.That(result).IsEqualTo(TaskCategory.FileOperation);
    }

    // Act - Use "csv" without "data" to avoid DataAnalysis match
    //
    // Assert

    /// <summary>
    /// Verifies that "csv" keyword returns FileOperation.
    /// </summary>
    [Test]
    public async Task Classify_ContainsCsv_ReturnsFileOperation()
    {
        var result = new TaskCategoryClassifier().Classify("Parse the csv contents");

        await Assert.That(result).IsEqualTo(TaskCategory.FileOperation);
    }

    // =============================================================================
    // E. Reasoning Classification Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "reason" keyword returns Reasoning.
    /// </summary>
    [Test]
    public async Task Classify_ContainsReason_ReturnsReasoning()
    {
        var result = new TaskCategoryClassifier().Classify("Reason through this problem");

        await Assert.That(result).IsEqualTo(TaskCategory.Reasoning);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "evaluate" keyword returns Reasoning.
    /// </summary>
    [Test]
    public async Task Classify_ContainsEvaluate_ReturnsReasoning()
    {
        var result = new TaskCategoryClassifier().Classify("Evaluate the options carefully");

        await Assert.That(result).IsEqualTo(TaskCategory.Reasoning);
    }

    // =============================================================================
    // F. TextGeneration Classification Tests
    // =============================================================================

    // Act - Use "summarize" without "document" to avoid FileOperation match
    //
    // Assert

    /// <summary>
    /// Verifies that "summarize" keyword returns TextGeneration.
    /// </summary>
    [Test]
    public async Task Classify_ContainsSummarize_ReturnsTextGeneration()
    {
        var result = new TaskCategoryClassifier().Classify("Summarize this article");

        await Assert.That(result).IsEqualTo(TaskCategory.TextGeneration);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that "translate" keyword returns TextGeneration.
    /// </summary>
    [Test]
    public async Task Classify_ContainsTranslate_ReturnsTextGeneration()
    {
        var result = new TaskCategoryClassifier().Classify("Translate to Spanish");

        await Assert.That(result).IsEqualTo(TaskCategory.TextGeneration);
    }

    // =============================================================================
    // G. General/Default Classification Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that null input returns General.
    /// </summary>
    [Test]
    public async Task Classify_NullInput_ReturnsGeneral()
    {
        var result = new TaskCategoryClassifier().Classify(null);

        await Assert.That(result).IsEqualTo(TaskCategory.General);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that empty string returns General.
    /// </summary>
    [Test]
    public async Task Classify_EmptyString_ReturnsGeneral()
    {
        var result = new TaskCategoryClassifier().Classify(string.Empty);

        await Assert.That(result).IsEqualTo(TaskCategory.General);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that whitespace-only string returns General.
    /// </summary>
    [Test]
    public async Task Classify_WhitespaceOnly_ReturnsGeneral()
    {
        var result = new TaskCategoryClassifier().Classify("   ");

        await Assert.That(result).IsEqualTo(TaskCategory.General);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that unmatched description returns General.
    /// </summary>
    [Test]
    public async Task Classify_NoMatchingKeywords_ReturnsGeneral()
    {
        var result = new TaskCategoryClassifier().Classify("Hello world");

        await Assert.That(result).IsEqualTo(TaskCategory.General);
    }

    // =============================================================================
    // H. Case Insensitivity Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that classification is case insensitive.
    /// </summary>
    [Test]
    public async Task Classify_UpperCaseKeyword_MatchesCorrectly()
    {
        var result = new TaskCategoryClassifier().Classify("ANALYZE the DATA");

        await Assert.That(result).IsEqualTo(TaskCategory.DataAnalysis);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that mixed case is handled.
    /// </summary>
    [Test]
    public async Task Classify_MixedCaseKeyword_MatchesCorrectly()
    {
        var result = new TaskCategoryClassifier().Classify("ImPlEmEnT a function");

        await Assert.That(result).IsEqualTo(TaskCategory.CodeGeneration);
    }

    // =============================================================================
    // I. Priority Tests (First Match Wins)
    // =============================================================================

    // "code" matches CodeGeneration, "analyze" matches DataAnalysis
    // CodeGeneration should win due to priority order
    //
    // Assert - "code" should match first

    /// <summary>
    /// Verifies that CodeGeneration takes priority over DataAnalysis.
    /// </summary>
    [Test]
    public async Task Classify_MultipleMatches_CodeTakesPriorityOverAnalysis()
    {
        var result = new TaskCategoryClassifier().Classify("Analyze the code");

        await Assert.That(result).IsEqualTo(TaskCategory.CodeGeneration);
    }

    // "data" matches DataAnalysis, "search" matches WebSearch
    // DataAnalysis should win due to priority order
    //
    // Assert - CodeGeneration check comes before WebSearch, but "data" is DataAnalysis
    // Actually "search" comes before "data" in the string, but classification checks categories in order

    /// <summary>
    /// Verifies that earlier categories take priority.
    /// </summary>
    [Test]
    public async Task Classify_DataOverWeb_WhenBothPresent()
    {
        var result = new TaskCategoryClassifier().Classify("Search the data");

        await Assert.That(result).IsEqualTo(TaskCategory.DataAnalysis);
    }
}
