// =============================================================================
// <copyright file="ZeroArrowCliTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The zero-arrow measuring tool: its output and exit codes, the constructs that only it can compile (unsafe code
/// and top-level statements), and its agreement with the analyzer on the same source.
/// </summary>
public sealed class ZeroArrowCliTests
{
    private const string Deep = """
        using System;
        using System.Collections.Generic;
        using System.Linq;
        namespace Fixture;
        public sealed class Deep
        {
            private int total;
            public int Run(List<int> xs, int limit)
            {
                foreach (var x in xs)
                {
                    if (x > 0)
                    {
                        while (this.total < x) { this.total++; }
                        this.total--;
                    }
                    else { this.total += xs.Count(y => y > limit); }
                    this.total++;
                }
                if (limit > 0) { return 1; }
                else if (limit < -5) { if (limit < -9) { this.total = 0; } }
                if (limit == 0) { this.total = 1; this.total++; }
                return 0;
            }
        }
        """;

    private const string Clean = """
        namespace Fixture;
        public static class Clean
        {
            public static int Twice(int value) => value * 2;
        }
        """;

    private const string Unsafe = """
        namespace Fixture;
        public static class Pinned
        {
            public static int Sum(int[] xs)
            {
                var total = 0;
                foreach (var x in xs)
                {
                    if (x > 0)
                    {
                        unsafe { total += sizeof(int); }
                        total += x;
                    }
                    total++;
                }
                for (var k = 0; k < 2; k++)
                {
                    unsafe
                    {
                        fixed (int* first = xs) { total += *first; }
                        total++;
                    }
                }
                return total;
            }
        }
        """;

    private const string TopLevel = """
        var total = 0;
        foreach (var x in new[] { 1, 2 })
        {
            if (x > 0)
            {
                while (total < x) { total++; }
                total--;
            }
            total++;
        }
        System.Console.WriteLine(total);
        """;

    /// <summary>The tool prints one line for each finding, one count for each file with findings and a total, and exits with 1.</summary>
    [Test]
    public async Task TheToolPrintsFindingsCountsAndATotal()
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-zero-arrow-").FullName;
        await File.WriteAllTextAsync(Path.Combine(directory, "Deep.cs"), Deep);
        await File.WriteAllTextAsync(Path.Combine(directory, "Clean.cs"), Clean);

        var (exit, lines) = await RunAsync(directory, ".");
        var summary = await RunAsync(directory, ".", "--summary");
        var hot = await RunAsync(directory, "Deep.cs", "--hot-path", "--summary");
        Directory.Delete(directory, recursive: true);

        await Assert.That(exit).IsEqualTo(1);
        await Assert.That(lines).IsEquivalentTo(
        [
            "Deep.cs(14,17): " + BfiCatalog.Bfi019 + " 'while at control-flow depth 3, deepest 3, maximum 2' breaks the zero-arrow line of sight in Deep.Run; use guard clauses, or a private static helper that holds the inner block, instead (U-21)",
            "Deep.cs(17,43): " + BfiCatalog.Bfi019 + " 'LINQ call Count at control-flow depth 3, deepest 3, maximum 2' breaks the zero-arrow line of sight in Deep.Run; use a loop in a private static helper (a LINQ call that takes a lambda counts as a loop) instead (U-21)",
            "Deep.cs(21,9): " + BfiCatalog.Bfi019 + " 'else after an if body that always exits' breaks the zero-arrow line of sight in Deep.Run; use the else body on the left margin after the if, without else, instead (U-21)",
            "Deep.cs(21,14): " + BfiCatalog.Bfi019 + " 'staircase if, an if whose only statement is another if,' breaks the zero-arrow line of sight in Deep.Run; use one condition joined with && or a recursive pattern, or sequential guard clauses, instead (U-21)",
            "Deep.cs(22,9): " + BfiCatalog.Bfi019 + " 'tail-wrapping if with 2 statements at the end of the callable' breaks the zero-arrow line of sight in Deep.Run; use the inverted condition as a guard clause that exits, with the body on the left margin, instead (U-21)",
            "Deep.cs: 5",
            BfiCatalog.Bfi019 + " total: 5 in 1 of 2 files (depth 2, else 1, staircase 1, tail 1, closure 0)",
        ]);
        await Assert.That(summary.Lines).IsEquivalentTo(lines.Skip(5));
        await Assert.That(hot.Lines).IsEquivalentTo(["Deep.cs: 6", BfiCatalog.Bfi019 + " total: 6 in 1 of 1 files (depth 2, else 1, staircase 1, tail 1, closure 1)"]);
    }

    /// <summary>A clean run exits with 0, a context source is not reported, and a wrong command line exits with 2.</summary>
    [Test]
    public async Task TheExitCodeTellsCleanFromFindingsFromAWrongCommandLine()
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-zero-arrow-").FullName;
        await File.WriteAllTextAsync(Path.Combine(directory, "Deep.cs"), Deep);
        await File.WriteAllTextAsync(Path.Combine(directory, "Clean.cs"), Clean);

        var clean = await RunAsync(directory, "Clean.cs", "--context", "Deep.cs");
        var none = await RunAsync(directory);
        var unknown = await RunAsync(directory, "Clean.cs", "--fast");
        var missing = await RunAsync(directory, "Absent.cs");
        Directory.Delete(directory, recursive: true);

        await Assert.That(clean.Exit).IsEqualTo(0);
        await Assert.That(clean.Lines).IsEquivalentTo([BfiCatalog.Bfi019 + " total: 0 in 0 of 1 files (depth 0, else 0, staircase 0, tail 0, closure 0)"]);
        await Assert.That(none.Exit).IsEqualTo(2);
        await Assert.That(none.Lines[0]).StartsWith("usage: ZERO_ARROW=");
        await Assert.That(unknown.Exit).IsEqualTo(2);
        await Assert.That(unknown.Lines[0]).StartsWith("unknown or incomplete option '--fast'");
        await Assert.That(missing.Exit).IsEqualTo(2);
        await Assert.That(missing.Lines[0]).StartsWith("no such file or directory: ");
    }

    /// <summary>Unsafe and fixed blocks and top-level statements, which the fixture harness cannot compile, are measured by the tool.</summary>
    [Test]
    public async Task UnsafeBlocksAndTopLevelStatementsAreMeasured()
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-zero-arrow-").FullName;
        await File.WriteAllTextAsync(Path.Combine(directory, "Pinned.cs"), Unsafe);
        await File.WriteAllTextAsync(Path.Combine(directory, "Program.cs"), TopLevel);

        var (exit, lines) = await RunAsync(directory, "Pinned.cs", "Program.cs");
        Directory.Delete(directory, recursive: true);

        await Assert.That(exit).IsEqualTo(1);
        await Assert.That(lines.Select(line => line[..Math.Max(0, line.IndexOf(" breaks", StringComparison.Ordinal))]).Where(line => line.Length > 0)).IsEquivalentTo(
        [
            "Pinned.cs(11,17): " + BfiCatalog.Bfi019 + " 'unsafe block at control-flow depth 3, deepest 3, maximum 2'",
            "Pinned.cs(20,21): " + BfiCatalog.Bfi019 + " 'fixed block at control-flow depth 3, deepest 3, maximum 2'",
            "Program.cs(6,9): " + BfiCatalog.Bfi019 + " 'while at control-flow depth 3, deepest 3, maximum 2'",
        ]);
        await Assert.That(lines).Contains(line => line.Contains("in top-level statements;", StringComparison.Ordinal));
    }

    /// <summary>The tool and the analyzer report the same lines and messages for one source, so a clean tool run means a clean build.</summary>
    [Test]
    public async Task TheToolAgreesWithTheAnalyzer()
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-zero-arrow-").FullName;
        await File.WriteAllTextAsync(Path.Combine(directory, "Deep.cs"), Deep);
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi019, """ "lists": { "hotPathProjects": ["Fixture.Product"] } """);

        var analyzed = await AnalyzerHarness.RunAsync(Deep, scope);
        var (_, lines) = await RunAsync(directory, "Deep.cs", "--hot-path");
        Directory.Delete(directory, recursive: true);

        var expected = analyzed.Diagnostics
            .Select(diagnostic => diagnostic.Location.GetLineSpan().StartLinePosition)
            .Select(position => string.Create(CultureInfo.InvariantCulture, $"Deep.cs({position.Line + 1},{position.Character + 1}): "))
            .ToList();
        var messages = analyzed.Diagnostics.Select(diagnostic => diagnostic.Id + " " + diagnostic.GetMessage(CultureInfo.InvariantCulture)).ToList();
        await Assert.That(analyzed.CompilerErrors).IsEmpty();
        await Assert.That(expected.Count).IsEqualTo(6);
        await Assert.That(lines.Take(6)).IsEquivalentTo(expected.Select((prefix, index) => prefix + messages[index]));
    }

    private static async Task<(int Exit, IReadOnlyList<string> Lines)> RunAsync(string directory, params string[] arguments)
    {
        var output = new StringWriter(CultureInfo.InvariantCulture);
        var exit = await ZeroArrowCli.RunAsync(arguments, directory, output, CancellationToken.None);
        return (exit, output.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
    }
}
