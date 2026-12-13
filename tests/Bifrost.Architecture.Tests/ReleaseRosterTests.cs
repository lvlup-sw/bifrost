// =============================================================================
// <copyright file="ReleaseRosterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Keeps the release inputs in step with the solution (#434): the product roster that the release verifier and the
/// control check names every packable project in <c>bifrost.slnx</c> outside the Contracts profile, and nothing else, and release-path names
/// retired by the Strategos rename do not come back.
/// </summary>
public class ReleaseRosterTests
{
    private const string Roster = "eng/release/roster.json";

    private static readonly Regex SolutionProject = new(@"<Project Path=""([^""]+\.csproj)""", RegexOptions.CultureInvariant);
    private static readonly Regex PackageId = new(@"<PackageId>\s*([^<\s]+)\s*</PackageId>", RegexOptions.CultureInvariant);
    private static readonly Regex NotPackable = new(@"<IsPackable>\s*false\s*</IsPackable>|<IsTestProject>\s*true\s*</IsTestProject>", RegexOptions.CultureInvariant);
    private static readonly Regex TemplatePackage = new(@"<PackageType>\s*Template\s*</PackageType>", RegexOptions.CultureInvariant);

    // Strategos-era artifact and pipeline names. The Buildkite pipelines are now bifrost-pr, bifrost-pr-run and
    // bifrost-release, so strategos-pr and strategos-release are retired too. strategos-contracts is the old roster key
    // that the schema diff still refuses on a base commit.
    private static readonly Regex RetiredStrategosName = new(@"\bstrategos-(?!contracts\b)[a-z0-9]", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    private static readonly string[] TextExtensions = [".cs", ".md", ".mdx", ".sh", ".mjs", ".js", ".ts", ".json", ".yml", ".yaml", ".py", ".props", ".targets", ".csproj", ".slnx", ".html", ".txt", ".tsp"];

    private static readonly string[] HistoricalPaths = ["CHANGELOG.md", "docs/handoffs/", "docs/research/", "docs/designs/archive/", "docs/plans/archive/"];

    /// <summary>
    /// The roster names every project the SDK would pack: any project not marked non-packable or as a test project,
    /// under its <c>PackageId</c> or else its project file name. A template package has no build output, so it is the
    /// only package without a symbols row.
    /// </summary>
    [Test]
    public async Task ProductRoster_NamesEveryPackableProjectInTheSolution()
    {
        var packable = SolutionProject.Matches(File.ReadAllText(RepoTree.RequireFile("bifrost.slnx")))
            .Select(match => (Path: match.Groups[1].Value, Text: File.ReadAllText(RepoTree.Absolute(match.Groups[1].Value))))
            .Where(project => !NotPackable.IsMatch(project.Text))
            .Select(project => (Id: PackageId.Match(project.Text) is { Success: true } id
                ? id.Groups[1].Value
                : Path.GetFileNameWithoutExtension(project.Path), Template: TemplatePackage.IsMatch(project.Text)))
            .ToList();
        var projects = packable.Select(project => project.Id).ToHashSet(StringComparer.Ordinal);
        var templates = packable.Where(project => project.Template).Select(project => project.Id).ToHashSet(StringComparer.Ordinal);

        using var roster = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile(Roster)));
        var rows = roster.RootElement.GetProperty("product").EnumerateArray()
            .Select(row => (Id: row.GetProperty("id").GetString()!, Kind: row.GetProperty("kind").GetString()!))
            .ToList();
        var packages = rows.Where(row => row.Kind == "nuget").Select(row => row.Id).ToHashSet(StringComparer.Ordinal);
        var symbols = rows.Where(row => row.Kind == "symbols").Select(row => row.Id).ToHashSet(StringComparer.Ordinal);
        var contracts = roster.RootElement.GetProperty("bifrost-contracts").EnumerateArray()
            .Where(row => row.GetProperty("kind").GetString() == "nuget")
            .Select(row => row.GetProperty("id").GetString()!)
            .ToHashSet(StringComparer.Ordinal);
        projects.ExceptWith(contracts);

        await Assert.That(contracts).IsNotEmpty().Because("the bifrost-contracts profile publishes LevelUp.Bifrost.Contracts");
        await Assert.That(projects).IsNotEmpty().Because("no packable product project with a PackageId was found in bifrost.slnx");
        await Assert.That(packages.Order(StringComparer.Ordinal)).IsEquivalentTo(projects.Order(StringComparer.Ordinal))
            .Because($"{Roster} lists the packages 'dotnet pack bifrost.slnx' produces. Missing: [{string.Join(", ", projects.Except(packages))}]; extra: [{string.Join(", ", packages.Except(projects))}]");
        await Assert.That(templates).IsEquivalentTo(["LevelUp.Bifrost.Templates"]).Because("bifrost.slnx packs one template package");
        await Assert.That(symbols.Order(StringComparer.Ordinal)).IsEquivalentTo(packages.Except(templates).Order(StringComparer.Ordinal))
            .Because("every product package except a template package ships a symbols package");
    }

    [Test]
    public async Task RetiredReleaseNames_DoNotReturn()
    {
        var files = RepoTree.TrackedFiles
            .Where(path => TextExtensions.Contains(Path.GetExtension(path), StringComparer.OrdinalIgnoreCase))
            .Where(path => !HistoricalPaths.Any(prefix => path.StartsWith(prefix, StringComparison.Ordinal)))
            .Where(path => !path.StartsWith("tests/Bifrost.Architecture.Tests/", StringComparison.Ordinal))
            .Select(RepoTree.Absolute)
            .Where(File.Exists)
            .ToList();
        var hits = RepoTree.Grep(files, RetiredStrategosName).ToList();

        await Assert.That(hits).IsEmpty()
            .Because($"use the current artifact and pipeline names. Offending lines:\n{RepoTree.Format(hits)}");
    }
}
