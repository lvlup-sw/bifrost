// =============================================================================
// <copyright file="TaskCategoryClassifier.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;

using Bifrost.Abstractions;

namespace Bifrost.Selection;

/// <summary>
/// Classifies task descriptions into <see cref="TaskCategory"/> categories
/// for Thompson Sampling agent selection.
/// </summary>
/// <remarks>
/// <para>
/// The classifier uses SIMD-accelerated <see cref="SearchValues{T}"/> multi-substring
/// matching to infer task categories from natural language descriptions without heap allocations.
/// Keywords are matched case-insensitively.
/// </para>
/// <para>
/// Classification priority (first match wins):
/// <list type="number">
///   <item><description>CodeGeneration: code, program, function, debug, algorithm, implement, refactor, compile</description></item>
///   <item><description>DataAnalysis: analyze, statistics, chart, visualize, data, graph, correlation</description></item>
///   <item><description>WebSearch: search, lookup, browse, web, internet, url, website</description></item>
///   <item><description>FileOperation: file, directory, document, folder, path, read, write, csv, json</description></item>
///   <item><description>Reasoning: reason, plan, decide, evaluate, compare, assess, judge</description></item>
///   <item><description>TextGeneration: write, summarize, translate, compose, draft, edit</description></item>
///   <item><description>General: default when no keywords match</description></item>
/// </list>
/// </para>
/// </remarks>
public sealed class TaskCategoryClassifier : ITaskCategoryClassifier
{
    private static readonly string[] CodeKeywords =
    [
        "code", "program", "function", "debug", "algorithm", "implement",
        "refactor", "compile", "class", "method", "syntax", "programming",
    ];

    private static readonly string[] AnalysisKeywords =
    [
        "analyze", "analysis", "statistics", "chart", "visualize", "visualization",
        "data", "graph", "plot", "metric", "trend", "correlation", "regression",
    ];

    private static readonly string[] WebKeywords =
    [
        "search", "lookup", "browse", "web", "internet",
        "url", "website", "online", "google",
    ];

    private static readonly string[] FileKeywords =
    [
        "file", "directory", "document", "folder", "path",
        "filesystem", "disk", "storage", "csv", "json", "xml", "pdf",
    ];

    private static readonly string[] ReasoningKeywords =
    [
        "reason", "plan", "decide", "evaluate", "compare",
        "assess", "judge", "logic", "think", "consider",
    ];

    private static readonly string[] TextKeywords =
    [
        "summarize", "translate", "compose", "draft", "edit",
        "paraphrase", "rewrite", "generate text",
    ];

    private static readonly SearchValues<string> CodeSearchValues =
        SearchValues.Create(CodeKeywords, StringComparison.OrdinalIgnoreCase);

    private static readonly SearchValues<string> AnalysisSearchValues =
        SearchValues.Create(AnalysisKeywords, StringComparison.OrdinalIgnoreCase);

    private static readonly SearchValues<string> WebSearchValues =
        SearchValues.Create(WebKeywords, StringComparison.OrdinalIgnoreCase);

    private static readonly SearchValues<string> FileSearchValues =
        SearchValues.Create(FileKeywords, StringComparison.OrdinalIgnoreCase);

    private static readonly SearchValues<string> ReasoningSearchValues =
        SearchValues.Create(ReasoningKeywords, StringComparison.OrdinalIgnoreCase);

    private static readonly SearchValues<string> TextSearchValues =
        SearchValues.Create(TextKeywords, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Classifies a task description into a <see cref="TaskCategory"/>.
    /// </summary>
    /// <param name="taskDescription">The task description to classify.</param>
    /// <returns>
    /// The inferred <see cref="TaskCategory"/> based on keyword matching,
    /// or <see cref="TaskCategory.General"/> if no keywords match.
    /// </returns>
    /// <inheritdoc/>
    public TaskCategory Classify(string? taskDescription)
    {
        if (string.IsNullOrEmpty(taskDescription))
        {
            return TaskCategory.General;
        }

        var span = taskDescription.AsSpan().Trim();
        if (span.IsEmpty)
        {
            return TaskCategory.General;
        }

        if (span.ContainsAny(CodeSearchValues))
        {
            return TaskCategory.CodeGeneration;
        }

        if (span.ContainsAny(AnalysisSearchValues))
        {
            return TaskCategory.DataAnalysis;
        }

        if (span.ContainsAny(WebSearchValues))
        {
            return TaskCategory.WebSearch;
        }

        if (span.ContainsAny(FileSearchValues))
        {
            return TaskCategory.FileOperation;
        }

        if (span.ContainsAny(ReasoningSearchValues))
        {
            return TaskCategory.Reasoning;
        }

        if (span.ContainsAny(TextSearchValues))
        {
            return TaskCategory.TextGeneration;
        }

        return TaskCategory.General;
    }
}
