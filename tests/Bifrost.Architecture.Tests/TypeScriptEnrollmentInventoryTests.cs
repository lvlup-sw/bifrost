// =============================================================================
// <copyright file="TypeScriptEnrollmentInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// DR-20: closed-world inventory over every tracked JS/TS file in the repository with
/// bidirectional exact set equality (<c>missing == 0 &amp;&amp; stale == 0</c>) and broken controls.
/// </summary>
public sealed class TypeScriptEnrollmentInventoryTests
{
    private static readonly string[] Extensions = [".ts", ".tsx", ".mts", ".cts", ".js", ".jsx", ".mjs", ".cjs"];

    private static readonly string[] ExactGeneratedOrExternalPrefixes =
    [
        "contracts/typescript/generated.ts",
        "src/Bifrost.Platform.Contracts/Generated/zod/",
        "tools/conventions/typescript/",
        "verification/benchmarks/postgres-dispatch/InngestBench/",
    ];

    private static readonly string[] ExactAuthoredScriptPrefixes =
    [
        "benchmarks/site/",
        "contracts/scripts/",
        "contracts/sdk/test/",
        "contracts/tests/",
        "docs/",
        "eng/release/",
        "samples/Bifrost.PrAssurance/Viewer/",
        "scripts/",
        "src/Bifrost.Inspector/Assets/",
        "src/Bifrost.Platform.Contracts/Ontology/",
        "src/Bifrost.Platform.Contracts/scripts/",
        "src/Bifrost.Platform.Contracts/typecheck/",
        "tools/conventions/bifrost-ts-rules",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/",
        "verification/benchmarks/postgres-dispatch/wake-workload.mjs",
    ];

    /// <summary>Every tracked JS/TS file is either enrolled in enrollment.json, comment-enrolled authored code, or an exact-pinned exclusion.</summary>
    [Test]
    public async Task EveryTrackedJsTsFile_IsAccountedForWithExactBidirectionalParity()
    {
        var tracked = RepoTree.TrackedFiles
            .Where(path => Extensions.Any(ext => path.EndsWith(ext, StringComparison.OrdinalIgnoreCase)))
            .Order(StringComparer.Ordinal)
            .ToList();
        var enrolledPrefixes = LoadEnrolledSourcePrefixes();

        var result = Evaluate(tracked, enrolledPrefixes, ExactAuthoredScriptPrefixes, ExactGeneratedOrExternalPrefixes);

        await Assert.That(tracked).IsNotEmpty();
        await Assert.That(result.Uncovered).IsEmpty()
            .Because("every tracked JS/TS file must be enrolled or explicitly classified:\n" + string.Join("\n", result.Uncovered));
        await Assert.That(result.StalePrefixes).IsEmpty()
            .Because("stale JS/TS enrollment or exclusion prefixes must be removed:\n" + string.Join("\n", result.StalePrefixes));
    }

    /// <summary>Broken controls: an unclassified tracked TS file and a stale exclusion prefix both fail.</summary>
    [Test]
    public async Task BrokenControls_UnclassifiedFileAndStalePrefix_BothFail()
    {
        var tracked = RepoTree.TrackedFiles
            .Where(path => Extensions.Any(ext => path.EndsWith(ext, StringComparison.OrdinalIgnoreCase)))
            .ToList();
        var enrolledPrefixes = LoadEnrolledSourcePrefixes();

        var withRogue = tracked.Append("unclassified/rogue.ts").ToList();
        var missingResult = Evaluate(withRogue, enrolledPrefixes, ExactAuthoredScriptPrefixes, ExactGeneratedOrExternalPrefixes);
        await Assert.That(missingResult.Uncovered).IsEquivalentTo(["unclassified/rogue.ts"]);

        var withStale = ExactGeneratedOrExternalPrefixes.Append("does-not-exist/generated/").ToArray();
        var staleResult = Evaluate(tracked, enrolledPrefixes, ExactAuthoredScriptPrefixes, withStale);
        await Assert.That(staleResult.StalePrefixes).IsEquivalentTo(["does-not-exist/generated/"]);
    }

    /// <summary>Verifies verification/policy/repository.json enables typescript alongside csharp.</summary>
    [Test]
    public async Task PolicyRepository_EnablesTypeScriptAlongsideCSharp()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile("verification/policy/repository.json")));
        var languages = doc.RootElement.GetProperty("languages").EnumerateArray().Select(e => e.GetString()).ToList();

        await Assert.That(languages).Contains("csharp").And.Contains("typescript");
    }

    private static string[] LoadEnrolledSourcePrefixes()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile("tools/conventions/enrollment.json")));
        var prefixes = new List<string>();
        foreach (var project in doc.RootElement.GetProperty("projects").EnumerateArray())
        {
            foreach (var source in project.GetProperty("sources").EnumerateArray())
            {
                if (source.GetString() is { Length: > 0 } text)
                {
                    prefixes.Add(text);
                }
            }
        }

        return prefixes.ToArray();
    }

    private static Evaluation Evaluate(
        IReadOnlyList<string> files,
        IReadOnlyList<string> enrolled,
        IReadOnlyList<string> authored,
        IReadOnlyList<string> excluded)
    {
        var allPrefixes = enrolled.Concat(authored).Concat(excluded).ToList();
        var matchedPrefixes = new HashSet<string>(StringComparer.Ordinal);
        var uncovered = new List<string>();

        foreach (var file in files)
        {
            var matched = false;
            foreach (var prefix in allPrefixes)
            {
                if (Matches(file, prefix))
                {
                    matched = true;
                    matchedPrefixes.Add(prefix);
                }
            }

            if (!matched)
            {
                uncovered.Add(file);
            }
        }

        var stale = allPrefixes.Where(p => !matchedPrefixes.Contains(p)).Order(StringComparer.Ordinal).ToList();
        return new Evaluation(uncovered, stale);
    }

    private static bool Matches(string file, string prefix) =>
        file == prefix
        || (prefix.EndsWith('/') && file.StartsWith(prefix, StringComparison.Ordinal))
        || file.StartsWith(prefix + "/", StringComparison.Ordinal)
        || (!prefix.EndsWith('/') && file.StartsWith(prefix, StringComparison.Ordinal) && prefix == "tools/conventions/bifrost-ts-rules");

    private sealed record Evaluation(List<string> Uncovered, List<string> StalePrefixes);
}
