// =============================================================================
// <copyright file="ConventionRegistrationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Check 10.1 of <c>docs/architecture/invariants/deterministic-checks.md</c>: each of
/// U-10 to U-19 states an owner, the construction, compilation and conformance
/// answers, and its enforcement scope in v4.2.0 and in the second stack. The
/// catalog pairing tests keep the files and entries one-to-one; this test keeps each
/// entry complete. A deliberately incomplete entry held here must fail the same check.
/// </summary>
public class ConventionRegistrationTests
{
    private const string ProseDirectory = "docs/architecture/invariants";

    private static readonly string[] ConventionIds =
        Enumerable.Range(10, 10).Select(n => $"U-{n}").ToArray();

    private static readonly Regex ReadmeRow = new(@"^\| \[(U-\d+)\]\(([^)]+)\) \|", RegexOptions.CultureInvariant);

    /// <summary>The catalog, the index and the prose directory all carry U-10 to U-19.</summary>
    [Test]
    public async Task Convention_Ids_AreInTheCatalogTheIndexAndTheProseDirectory()
    {
        var catalogIds = InvariantCatalogParser.Load().Invariants.Select(e => e.Id).ToHashSet(StringComparer.Ordinal);
        var readmeIds = File.ReadAllLines(RepoTree.RequireFile($"{ProseDirectory}/README.md"))
            .Select(line => ReadmeRow.Match(line))
            .Where(m => m.Success)
            .Select(m => m.Groups[1].Value)
            .ToHashSet(StringComparer.Ordinal);
        var proseIds = Directory.EnumerateFiles(RepoTree.RequireDirectory(ProseDirectory), "U-*.md")
            .Select(f => Regex.Match(Path.GetFileName(f), @"^(U-\d+)-").Groups[1].Value)
            .ToHashSet(StringComparer.Ordinal);

        var missing = ConventionIds
            .SelectMany(id => new[]
            {
                (Place: "catalog", Present: catalogIds.Contains(id), Id: id),
                (Place: "README table", Present: readmeIds.Contains(id), Id: id),
                (Place: "prose directory", Present: proseIds.Contains(id), Id: id),
            })
            .Where(x => !x.Present)
            .Select(x => $"{x.Id} is missing from the {x.Place}")
            .ToList();

        await Assert.That(missing).IsEmpty()
            .Because("U-10 to U-19 must be registered in all three places together:\n" + string.Join("\n", missing));
    }

    /// <summary>Check 10.1: every convention entry has an owner, three answers and a scope.</summary>
    [Test]
    public async Task Convention_EveryEntry_StatesOwnerThreeAnswersAndScope()
    {
        var directory = RepoTree.RequireDirectory(ProseDirectory);
        var problems = new List<string>();
        foreach (var id in ConventionIds)
        {
            var files = Directory.EnumerateFiles(directory, $"{id}-*.md").ToList();
            if (files.Count != 1)
            {
                problems.Add($"{id} has {files.Count} prose files under {ProseDirectory}");
                continue;
            }

            problems.AddRange(ConventionEntryChecker.Problems(id, File.ReadAllText(files[0])));
        }

        await Assert.That(problems).IsEmpty()
            .Because("each of U-10 to U-19 must state an owner, three answers and its enforcement scope:\n" + string.Join("\n", problems));
    }

    /// <summary>Broken control: an entry with no owner, no compilation answer and no scope fails check 10.1.</summary>
    [Test]
    public async Task Convention_IncompleteEntry_FailsTheSameCheck()
    {
        const string incomplete = """
            # U-99: Incomplete

            A rule.

            ## Three answers

            - **Construction** — One owner.
            - **Conformance** — A test.

            ## Enforcement scope

            - **v4.2.0 (the workflow path)** — Everything.
            """;

        var problems = ConventionEntryChecker.Problems("U-99", incomplete);

        await Assert.That(problems).Contains(p => p.Contains("owner", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("Compilation", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("Second stack", StringComparison.Ordinal));
        await Assert.That(problems).HasCount().EqualTo(3);
    }

    /// <summary>Control for the control: a complete entry passes, so the broken control fails for the right reason.</summary>
    [Test]
    public async Task Convention_CompleteEntry_PassesTheCheck()
    {
        const string complete = """
            # U-99: Complete

            A rule.

            ## Owner

            The store.

            ## Three answers

            - **Construction** — One owner.
            - **Compilation** — A diagnostic.
            - **Conformance** — A test.

            ## Enforcement scope

            - **v4.2.0 (the workflow path)** — Everything.
            - **Second stack (v4.3.0)** — The rest.
            """;

        await Assert.That(ConventionEntryChecker.Problems("U-99", complete)).IsEmpty();
    }
}
