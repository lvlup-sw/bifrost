// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Xml.Linq;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>Rules for the sources of all .NET drivers.</summary>
public sealed class SuiteDriverSourceTests
{
    /// <summary>One <c>$</c> of a text of several strings does not cover the others.</summary>
    [Test]
    [Arguments("probe.Evidence = $\"{runs} runs passed. \" + \"The settings are on. {checks}\";", 1)]
    [Arguments("var verdict = new SuiteVerdict(true, \"All runs passed. {(replay ? checks : string.Empty)}\");", 1)]
    [Arguments("probe.Evidence = $\"{runs} runs passed. \" + $\"The settings are on. {checks}\";", 0)]
    public async Task ATextWithoutItsDollarIsFound(string source, int found) =>
        await Assert.That(LiteralPlaceholders(CSharpSyntaxTree.ParseText(source)).Count()).IsEqualTo(found);

    [Test]
    public async Task NoDriverHasALiteralPlaceholderInAText()
    {
        string[] files = [.. DriverFiles("*.cs")
            .Where(file => !file.Split(Path.DirectorySeparatorChar).Any(part => part is "bin" or "obj"))];
        await Assert.That(files.Length).IsGreaterThan(40);
        await Assert.That(files.SelectMany(file => LiteralPlaceholders(CSharpSyntaxTree.ParseText(File.ReadAllText(file), path: file)))).IsEmpty();
    }

    /// <summary>The log counts the seed transaction. Drain CPU excludes both the seed and the initial log query.</summary>
    [Test]
    public async Task DispatchCpuExcludesSeedingAndCoversTheDrain()
    {
        var tree = CSharpSyntaxTree.ParseText(File.ReadAllText(Harness.PathOf("BifrostBench/Program.cs")));
        var windows = tree.GetRoot().DescendantNodes().OfType<MethodDeclarationSyntax>()
            .Select(method => method.DescendantNodes().OfType<InvocationExpressionSyntax>()
                .Select(call => call.Expression.ToString()).ToList())
            .Where(calls => calls.Contains("BenchCpu.SnapshotAsync")).ToList();
        await Assert.That(windows.Count).IsEqualTo(3);
        foreach (var calls in windows)
        {
            int start = calls.IndexOf("BenchCpu.SnapshotAsync");
            int elapsed = calls.IndexOf("Stopwatch.GetElapsedTime");
            await Assert.That(calls.IndexOf("BenchWal.PositionAsync")).IsGreaterThanOrEqualTo(0).And.IsLessThan(start);
            await Assert.That(calls.LastIndexOf("SeedPoolAsync")).IsLessThan(start);
            await Assert.That(elapsed).IsGreaterThan(start).And.IsLessThan(calls.LastIndexOf("BenchCpu.SnapshotAsync"));
        }
    }

    [Test]
    public async Task EachDriverSetsTheServerGarbageCollector()
    {
        string[] projects = [.. DriverFiles("*.csproj")];
        await Assert.That(projects.Length).IsEqualTo(7);
        await Assert.That(projects.Where(project => XDocument.Load(project).Descendants("ServerGarbageCollection").Select(mode => mode.Value).ToArray() is not ["true"])).IsEmpty();
    }

    /// <summary>Files of the harness and of CombinerBench, which is beside the probe that runs it.</summary>
    private static IEnumerable<string> DriverFiles(string pattern) =>
        new[] { ".", "../../../verification/distributed-workflows/CombinerBench" }
            .SelectMany(folder => Directory.EnumerateFiles(Harness.PathOf(folder), pattern, SearchOption.AllDirectories));

    /// <summary>Strings without a <c>$</c> that hold a name in braces and belong to an evidence or to a sum with an interpolated string.</summary>
    private static IEnumerable<string> LiteralPlaceholders(SyntaxTree tree) => tree.GetRoot().DescendantNodes().OfType<LiteralExpressionSyntax>()
        .Where(text => text.IsKind(SyntaxKind.StringLiteralExpression) && SuiteVerdict.Placeholder().IsMatch(text.Token.ValueText) && (IsEvidence(text) || IsInASum(text)))
        .Select(text => $"{text.GetLocation().GetLineSpan()}: {text}");

    private static bool IsInASum(LiteralExpressionSyntax text) => text.Ancestors().TakeWhile(node => node is BinaryExpressionSyntax or ParenthesizedExpressionSyntax)
        .LastOrDefault()?.DescendantNodes().Any(node => node is InterpolatedStringExpressionSyntax) == true;

    private static bool IsEvidence(LiteralExpressionSyntax text) => text.Ancestors().Any(node =>
        node is AssignmentExpressionSyntax { Left: var target } && target.ToString().EndsWith("Evidence", StringComparison.Ordinal)
        || node is ObjectCreationExpressionSyntax { Type: var type } && type.ToString() == nameof(SuiteVerdict));
}
