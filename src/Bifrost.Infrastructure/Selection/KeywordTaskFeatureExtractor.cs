// =============================================================================
// <copyright file="KeywordTaskFeatureExtractor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;

using Bifrost.Abstractions;
using Bifrost.Collections;
using Bifrost.Selection;

using Microsoft.Extensions.Logging;

namespace Bifrost.Infrastructure.Selection;

/// <summary>
/// Keyword-based implementation of <see cref="ITaskFeatureExtractor"/> for extracting
/// task features from descriptions.
/// </summary>
/// <remarks>
/// <para>
/// Uses SIMD-accelerated <see cref="SearchValues{T}"/> case-insensitive span scanning
/// to classify tasks into categories without intermediate string allocations, paired with
/// span heuristics to estimate complexity.
/// </para>
/// <para>
/// Complexity estimation uses:
/// <list type="bullet">
///   <item><description>Description length (normalized)</description></item>
///   <item><description>Sentence count (approximated by periods)</description></item>
/// </list>
/// </para>
/// </remarks>
public sealed class KeywordTaskFeatureExtractor : ITaskFeatureExtractor
{
    private const int MaxDescriptionLength = 500;
    private const int MaxSentences = 10;

    private static readonly TaskFeatures DefaultFeatures = TaskFeatures.CreateDefault();

    private static readonly CategoryMatcher[] Matchers =
    [
        CreateMatcher(
            TaskCategory.CodeGeneration,
            [
                "code", "program", "function", "debug", "algorithm", "implement",
                "refactor", "compile", "class", "method", "syntax", "programming",
            ]),
        CreateMatcher(
            TaskCategory.DataAnalysis,
            [
                "analyze", "analysis", "statistics", "chart", "visualize", "visualization",
                "data", "graph", "plot", "metric", "trend", "correlation", "regression",
            ]),
        CreateMatcher(
            TaskCategory.WebSearch,
            [
                "search", "lookup", "browse", "web", "internet",
                "url", "website", "online", "google",
            ]),
        CreateMatcher(
            TaskCategory.FileOperation,
            [
                "file", "directory", "document", "folder", "path",
                "filesystem", "disk", "storage", "csv", "json", "xml", "pdf",
            ]),
        CreateMatcher(
            TaskCategory.Reasoning,
            [
                "reason", "plan", "decide", "evaluate", "compare",
                "assess", "judge", "logic", "think", "consider",
            ]),
        CreateMatcher(
            TaskCategory.TextGeneration,
            [
                "summarize", "translate", "compose", "draft", "edit",
                "paraphrase", "rewrite", "generate text",
            ]),
    ];

    private readonly ILogger<KeywordTaskFeatureExtractor> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="KeywordTaskFeatureExtractor"/> class.
    /// </summary>
    /// <param name="logger">The logger instance.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="logger"/> is null.
    /// </exception>
    public KeywordTaskFeatureExtractor(ILogger<KeywordTaskFeatureExtractor> logger)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        _logger = logger;
    }

    /// <inheritdoc/>
    public TaskFeatures ExtractFeatures(AgentSelectionContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        var description = context.TaskDescription;
        if (string.IsNullOrEmpty(description))
        {
            _logger.LogWarning("Empty or null task description provided, returning default features");
            return DefaultFeatures;
        }

        var fullSpan = description.AsSpan();
        if (fullSpan.Trim().IsEmpty)
        {
            _logger.LogWarning("Empty or null task description provided, returning default features");
            return DefaultFeatures;
        }

        var (category, matchedKeywords) = ClassifyWithKeywords(fullSpan);
        var complexity = EstimateComplexity(fullSpan);

        return new TaskFeatures
        {
            Category = category,
            Complexity = complexity,
            MatchedKeywords = matchedKeywords,
        };
    }

    private static CategoryMatcher CreateMatcher(TaskCategory category, string[] keywords)
    {
        var singletons = new string[keywords.Length][];
        for (var i = 0; i < keywords.Length; i++)
        {
            singletons[i] = [keywords[i]];
        }

        return new CategoryMatcher(
            category,
            SearchValues.Create(keywords, StringComparison.OrdinalIgnoreCase),
            keywords,
            singletons);
    }

    private static (TaskCategory Category, IReadOnlyList<string> MatchedKeywords) ClassifyWithKeywords(
        ReadOnlySpan<char> description)
    {
        var matchers = Matchers;
        for (var m = 0; m < matchers.Length; m++)
        {
            ref readonly var matcher = ref matchers[m];
            if (!description.ContainsAny(matcher.SearchValues))
            {
                continue;
            }

            if (TryMatchCategory(description, in matcher, out var matched))
            {
                return (matcher.Category, matched);
            }
        }

        return (TaskCategory.General, Array.Empty<string>());
    }

    private static bool TryMatchCategory(
        ReadOnlySpan<char> description,
        in CategoryMatcher matcher,
        out IReadOnlyList<string> matchedKeywords)
    {
        var keywords = matcher.Keywords;
        ulong mask = 0;
        var matchCount = 0;
        var firstIndex = 0;

        for (var i = 0; i < keywords.Length; i++)
        {
            if (!description.Contains(keywords[i].AsSpan(), StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (matchCount == 0)
            {
                firstIndex = i;
            }

            mask |= 1UL << i;
            matchCount++;
        }

        if (matchCount == 0)
        {
            matchedKeywords = Array.Empty<string>();
            return false;
        }

        if (matchCount == 1)
        {
            matchedKeywords = matcher.Singletons[firstIndex];
            return true;
        }

        var matched = new string[matchCount];
        var writeIdx = 0;
        foreach (int bit in BitMask64.SetBits(mask))
        {
            matched[writeIdx++] = keywords[bit];
        }

        matchedKeywords = matched;
        return true;
    }

    private static double EstimateComplexity(ReadOnlySpan<char> description)
    {
        var lengthScore = Math.Min((double)description.Length / MaxDescriptionLength, 1.0) * 0.5;
        var sentenceCount = MemoryExtensions.Count(description, '.');
        var sentenceScore = Math.Min((double)sentenceCount / MaxSentences, 1.0) * 0.5;
        var complexity = lengthScore + sentenceScore;

        return Math.Clamp(complexity, 0.0, 1.0);
    }

    private readonly record struct CategoryMatcher(
        TaskCategory Category,
        SearchValues<string> SearchValues,
        string[] Keywords,
        string[][] Singletons);
}
