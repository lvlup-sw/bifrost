// =============================================================================
// <copyright file="ExceptionFile.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;

namespace Bifrost.Analyzers.Configuration;

/// <summary>
/// The parts of <c>eng/conventions/exceptions.json</c> that the analyzer needs: each
/// recorded exception's boundary and the rules that stay inactive inside it. The owner,
/// reason, compensating check and expiry are validated by the architecture tests.
/// </summary>
internal sealed class ExceptionFile
{
    /// <summary>The repo-relative path of the exception list.</summary>
    public const string RelativePath = "eng/conventions/exceptions.json";

    private ExceptionFile(ImmutableArray<RecordedException> exceptions)
    {
        this.Exceptions = exceptions;
    }

    /// <summary>Gets the recorded exceptions, in file order.</summary>
    public ImmutableArray<RecordedException> Exceptions { get; }

    /// <summary>Parses the exception list.</summary>
    /// <param name="text">The file text.</param>
    /// <param name="file">The parsed list when there are no problems.</param>
    /// <returns>The problems, empty when the list is usable.</returns>
    public static IReadOnlyList<string> TryParse(string text, out ExceptionFile? file)
    {
        file = null;
        var problems = new List<string>();
        object? root;
        try
        {
            root = JsonReader.Parse(text);
        }
        catch (FormatException exception)
        {
            problems.Add("not valid JSON: " + exception.Message);
            return problems;
        }

        if (root is not Dictionary<string, object?> top || !top.TryGetValue("exceptions", out var value) || value is not List<object?> items)
        {
            problems.Add("the document must be an object with an array property 'exceptions'");
            return problems;
        }

        var exceptions = ImmutableArray.CreateBuilder<RecordedException>();
        foreach (var item in items)
        {
            if (item is not Dictionary<string, object?> entry
                || !entry.TryGetValue("id", out var id) || id is not string idText
                || !entry.TryGetValue("boundary", out var boundary) || boundary is not string boundaryText || boundaryText.Trim().Length == 0
                || !entry.TryGetValue("rules", out var rules) || rules is not List<object?> ruleList || ruleList.Count == 0
                || ruleList.Any(rule => rule is not string))
            {
                problems.Add("an exception lacks a string 'id', a non-empty 'boundary' or a non-empty 'rules' array");
                continue;
            }

            var ruleIds = ruleList.Cast<string>().ToImmutableArray();
            foreach (var rule in ruleIds.Where(rule => BfiCatalog.Find(rule) is null || rule == BfiCatalog.Bfi000))
            {
                problems.Add("exception '" + idText + "' names unknown rule '" + rule + "'");
            }

            exceptions.Add(new RecordedException(idText, boundaryText.Trim().TrimEnd('/'), ruleIds));
        }

        if (problems.Count == 0)
        {
            file = new ExceptionFile(exceptions.ToImmutable());
        }

        return problems;
    }

    /// <summary>Tells whether a recorded exception turns a rule off for a file.</summary>
    /// <param name="ruleId">The rule id.</param>
    /// <param name="relativePath">The repo-relative, forward-slash path of the file.</param>
    /// <returns><see langword="true"/> when an exception for the rule covers the file.</returns>
    public bool Covers(string ruleId, string relativePath) =>
        this.Exceptions.Any(exception =>
            exception.Rules.Contains(ruleId, StringComparer.Ordinal)
            && (string.Equals(relativePath, exception.Boundary, StringComparison.Ordinal)
                || relativePath.StartsWith(exception.Boundary + "/", StringComparison.Ordinal)));
}

/// <summary>One recorded exception as the analyzer sees it.</summary>
internal sealed class RecordedException
{
    /// <summary>Initializes a new instance of the <see cref="RecordedException"/> class.</summary>
    /// <param name="id">The exception id.</param>
    /// <param name="boundary">The repo-relative path prefix that the exception covers.</param>
    /// <param name="rules">The rules that stay inactive inside the boundary.</param>
    public RecordedException(string id, string boundary, ImmutableArray<string> rules)
    {
        this.Id = id;
        this.Boundary = boundary;
        this.Rules = rules;
    }

    /// <summary>Gets the exception id.</summary>
    public string Id { get; }

    /// <summary>Gets the repo-relative boundary.</summary>
    public string Boundary { get; }

    /// <summary>Gets the inactive rules.</summary>
    public ImmutableArray<string> Rules { get; }
}
