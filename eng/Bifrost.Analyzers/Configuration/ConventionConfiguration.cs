// =============================================================================
// <copyright file="ConventionConfiguration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Configuration;

/// <summary>
/// The scope file and the exception list of one compilation, read from its additional
/// files. Both files are required: a product project that loads the analyzer without
/// them gets <c>BFI000</c>, so a lost item group cannot switch every rule off unseen.
/// </summary>
internal sealed class ConventionConfiguration
{
    private ConventionConfiguration(ScopeFile? scope, ExceptionFile? exceptions, string? root, ImmutableArray<(string File, string Problem)> problems)
    {
        this.Scope = scope;
        this.Exceptions = exceptions;
        this.RepositoryRoot = root;
        this.Problems = problems;
    }

    /// <summary>Gets the parsed scope file, or <see langword="null"/> when it has problems.</summary>
    public ScopeFile? Scope { get; }

    /// <summary>Gets the parsed exception list, or <see langword="null"/> when it has problems.</summary>
    public ExceptionFile? Exceptions { get; }

    /// <summary>Gets the repository root with forward slashes and no trailing slash.</summary>
    public string? RepositoryRoot { get; }

    /// <summary>Gets each configuration problem with the file it concerns.</summary>
    public ImmutableArray<(string File, string Problem)> Problems { get; }

    /// <summary>Reads the configuration from the additional files of a compilation.</summary>
    /// <param name="options">The analyzer options of the compilation.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The configuration and its problems.</returns>
    public static ConventionConfiguration Load(AnalyzerOptions options, CancellationToken cancellationToken)
    {
        var problems = ImmutableArray.CreateBuilder<(string, string)>();
        var scopeText = Find(options, ScopeFile.RelativePath, problems, cancellationToken, out var scopeRoot);
        var exceptionText = Find(options, ExceptionFile.RelativePath, problems, cancellationToken, out var exceptionRoot);

        ScopeFile? scope = null;
        if (scopeText is not null)
        {
            foreach (var problem in ScopeFile.TryParse(scopeText, knownProjects: null, out scope))
            {
                problems.Add((ScopeFile.RelativePath, problem));
            }
        }

        ExceptionFile? exceptions = null;
        if (exceptionText is not null)
        {
            foreach (var problem in ExceptionFile.TryParse(exceptionText, out exceptions))
            {
                problems.Add((ExceptionFile.RelativePath, problem));
            }
        }

        if (scopeRoot is not null && exceptionRoot is not null && !string.Equals(scopeRoot, exceptionRoot, StringComparison.Ordinal))
        {
            problems.Add((ScopeFile.RelativePath, "the scope file and the exception list come from different repositories"));
        }

        return new ConventionConfiguration(scope, exceptions, scopeRoot, problems.ToImmutable());
    }

    /// <summary>Gets the scope of a rule when it is active for a project.</summary>
    /// <param name="ruleId">The rule id.</param>
    /// <param name="project">The project (assembly) name.</param>
    /// <returns>The scope, or <see langword="null"/> when the rule is inactive.</returns>
    public RuleScope? ActiveFor(string ruleId, string? project) =>
        this.Problems.IsEmpty && project is not null ? this.Scope?.ActiveFor(ruleId, project) : null;

    /// <summary>Tells whether a recorded exception turns a rule off at a location.</summary>
    /// <param name="ruleId">The rule id.</param>
    /// <param name="location">The location of the diagnostic.</param>
    /// <returns><see langword="true"/> when an exception covers the location's file.</returns>
    public bool IsExempt(string ruleId, Location location)
    {
        var path = location.SourceTree?.FilePath;
        if (this.Exceptions is null || this.RepositoryRoot is null || string.IsNullOrEmpty(path))
        {
            return false;
        }

        var normalized = Normalize(path!);
        var prefix = this.RepositoryRoot + "/";
        return normalized.StartsWith(prefix, StringComparison.Ordinal)
            && this.Exceptions.Covers(ruleId, normalized.Substring(prefix.Length));
    }

    private static string? Find(
        AnalyzerOptions options,
        string relativePath,
        ImmutableArray<(string, string)>.Builder problems,
        CancellationToken cancellationToken,
        out string? root)
    {
        root = null;
        string? found = null;
        var suffix = "/" + relativePath;
        foreach (var file in options.AdditionalFiles)
        {
            var path = Normalize(file.Path);
            if (!path.EndsWith(suffix, StringComparison.Ordinal))
            {
                continue;
            }

            if (found is not null)
            {
                problems.Add((relativePath, "the file is passed more than once"));
                return null;
            }

            var text = file.GetText(cancellationToken);
            if (text is null)
            {
                problems.Add((relativePath, "the file cannot be read"));
                return null;
            }

            found = text.ToString();
            root = path.Substring(0, path.Length - suffix.Length);
        }

        if (found is null)
        {
            problems.Add((relativePath, "the file is not an additional file of this project; Bifrost.Analyzers.targets passes it"));
        }

        return found;
    }

    /// <summary>Uses forward slashes and removes <c>.</c> and <c>..</c> segments, so an MSBuild path such as <c>eng/Bifrost.Analyzers/../conventions</c> compares equal to its plain form.</summary>
    internal static string Normalize(string path)
    {
        var segments = new List<string>();
        foreach (var segment in path.Replace('\\', '/').Split('/'))
        {
            if (segment == "." || (segment.Length == 0 && segments.Count > 0))
            {
                continue;
            }

            if (segment == ".." && segments.Count > 0 && segments[segments.Count - 1] != "..")
            {
                segments.RemoveAt(segments.Count - 1);
                continue;
            }

            segments.Add(segment);
        }

        return string.Join("/", segments);
    }
}
