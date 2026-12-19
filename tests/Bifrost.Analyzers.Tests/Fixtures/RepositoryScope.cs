// =============================================================================
// <copyright file="RepositoryScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Configuration;

namespace Bifrost.Analyzers.Tests.Fixtures;

/// <summary>Reads the repository's <c>eng/Bifrost.Analyzers/scopes.json</c> through the analyzer's own parser.</summary>
internal static class RepositoryScope
{
    /// <summary>Gets the text of the repository scope file.</summary>
    public static string Text => File.ReadAllText(RepoRoot.File(ScopeFile.RelativePath));

    /// <summary>Gets the product project names: each <c>src/&lt;name&gt;/&lt;name&gt;.csproj</c>.</summary>
    public static IReadOnlyList<string> ProductProjects =>
        Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "*.csproj", SearchOption.AllDirectories)
            .Select(path => Path.GetFileNameWithoutExtension(path))
            .Order(StringComparer.Ordinal)
            .ToList();

    /// <summary>Gets the restricted symbols that the repository scope file lists for a rule.</summary>
    /// <param name="ruleId">The rule id.</param>
    /// <returns>The symbols.</returns>
    public static IReadOnlyList<string> Symbols(string ruleId)
    {
        var problems = ScopeFile.TryParse(Text, ProductProjects, out var scope);
        if (problems.Count != 0 || scope is null)
        {
            throw new InvalidOperationException("The repository scope file is invalid: " + string.Join("; ", problems));
        }

        return scope.Rules[ruleId].Symbols;
    }
}
