// =============================================================================
// <copyright file="RepositoryScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Xml.Linq;
using Bifrost.Analyzers.Configuration;

namespace Bifrost.Analyzers.Tests.Fixtures;

/// <summary>Reads the repository's <c>eng/Bifrost.Analyzers/scopes.json</c> through the analyzer's own parser.</summary>
internal static class RepositoryScope
{
    private static readonly string[] EnrolledRoots = ["src", "tests", "samples", "verification", "benchmarks", "contracts", "eng", "scripts"];

    /// <summary>The SDK's local npm dependency links back to the contracts root. Follow only real directories.</summary>
    private static readonly EnumerationOptions ProjectSearch = new()
    {
        RecurseSubdirectories = true,
        AttributesToSkip = FileAttributes.ReparsePoint,
        IgnoreInaccessible = false,
    };

    /// <summary>Gets the text of the repository scope file.</summary>
    public static string Text => File.ReadAllText(RepoRoot.File(ScopeFile.RelativePath));

    /// <summary>Gets all enrolled project names across Rings 1–3 (<c>src/</c>, <c>tests/</c>, <c>samples/</c>, <c>verification/</c>, <c>benchmarks/</c>, <c>contracts/</c>, <c>eng/</c>, <c>scripts/</c>).</summary>
    public static IReadOnlyList<string> ProductProjects =>
        EnrolledRoots
            .Select(root => Path.Combine(RepoRoot.Path, root))
            .Where(Directory.Exists)
            .SelectMany(dir => Directory.EnumerateFiles(dir, "*.csproj", ProjectSearch))
            .Where(path => !Path.GetRelativePath(RepoRoot.Path, path)
                .Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
                .Any(part => part is "bin" or "obj" or "node_modules"))
            .Select(AssemblyName)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToList();

    /// <summary>Returns the name Roslyn receives for a project, including explicit assembly names in probes and tools.</summary>
    /// <param name="path">The project file.</param>
    /// <returns>The declared assembly name or the SDK default project name.</returns>
    public static string AssemblyName(string path) =>
        XDocument.Load(path).Descendants("AssemblyName").LastOrDefault()?.Value.Trim()
        ?? Path.GetFileNameWithoutExtension(path);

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
