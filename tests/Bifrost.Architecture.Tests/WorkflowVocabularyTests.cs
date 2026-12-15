// =============================================================================
// <copyright file="WorkflowVocabularyTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>Applies the declaration vocabulary to both public API baselines, including protected helpers.</summary>
public sealed class WorkflowVocabularyTests
{
    private static readonly string Source = File.ReadAllText(RepoTree.RequireFile("eng/api/workflow-vocabulary.yml"))
        .ReplaceLineEndings("\n");

    internal static readonly JsonNode Vocabulary = JsonNode.Parse(Source)!;

    private static readonly Regex Declaration = new(
        @"^(?:[a-z]+ )*Bifrost\.Services\.(?<type>Workflow<TState>|Routes\.\w+(?:<[^>]+>)?)(?:\.(?<member>\w+))?",
        RegexOptions.CultureInvariant);

    private static readonly Regex Extension = new(
        @"\.(?<member>\w+)(?:<[^>]+>)?\(this Bifrost\.Services\.(?:Workflow(?:Plan|FlowItem)?<|Routes\.\w+Route\b)",
        RegexOptions.CultureInvariant);

    [Test]
    [Arguments("net10.0")]
    [Arguments("net11.0")]
    public async Task AuthoringNamesFollowTheSharedVocabulary(string target)
    {
        var lines = CurrentSymbols(target).ToArray();
        await Assert.That(lines.Any(line => line.StartsWith("static Bifrost.Services.Workflow<TState>.Dispatch", StringComparison.Ordinal))).IsTrue();
        await Assert.That(lines.Any(line => line.Contains("Bifrost.Services.Routes.WorkflowRoute<TState>.From(", StringComparison.Ordinal))).IsTrue();
        await Assert.That(lines.Where(IsViolation)).IsEmpty();
    }

    [Test]
    [Arguments("static Bifrost.Services.Workflow<TState>.DispatchAsync() -> void", true)]
    [Arguments("static Bifrost.Services.Workflow<TState>.Delay() -> System.Threading.Tasks.Task!", true)]
    [Arguments("static Bifrost.Services.Workflow<TState>.Send() -> void", true)]
    [Arguments("Bifrost.Services.Routes.SuccessRoute<TState>.ToVertex() -> void", true)]
    [Arguments("Bifrost.Services.Routes.WorkflowNode<TState>.NextEdge.get -> string!", true)]
    [Arguments("Bifrost.Services.Routes.GraphPath", true)]
    [Arguments("static Bifrost.Extensions.AddNode<T>(this Bifrost.Services.WorkflowPlan<T>! plan) -> void", true)]
    [Arguments("static Bifrost.Services.Workflow<TState>.Branch() -> void", false)]
    [Arguments("Bifrost.Execution.Run.StartAsync() -> System.Threading.Tasks.Task!", false)]
    [Arguments("Bifrost.Ontology.Graph.AddEdge() -> void", false)]
    public async Task DeclarationsAreDistinctFromOperationsAndOntology(string signature, bool violation)
    {
        await Assert.That(IsViolation(signature)).IsEqualTo(violation);
    }

    // The coverage job also runs on table-only commits. The quality job checks the full rendering.
    [Test]
    public async Task GuideIsGeneratedFromTheCurrentTable()
    {
        var guide = File.ReadAllText(RepoTree.RequireFile("docs/src/content/docs/guide/workflow-vocabulary.md"));
        await Assert.That(HasDigest(guide, Source)).IsTrue()
            .Because("Run python3 scripts/ci/workflow-vocabulary.py --write");
        await Assert.That(HasDigest(guide, Source.Replace("WatchAsync", "SubscribeAsync", StringComparison.Ordinal))).IsFalse();
    }

    private static bool HasDigest(string guide, string source)
    {
        var digest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(source)));
        return guide.Contains($"<!-- Vocabulary SHA256 {digest} -->", StringComparison.Ordinal);
    }

    // PublicApiAnalyzers resolves signatures from Roslyn symbols. Apply tombstones per assembly
    // so that a deleted overload cannot grant a permanent exception to a replacement.
    internal static IEnumerable<string> CurrentSymbols(string target)
    {
        const string Removed = "*REMOVED*";
        foreach (var path in RepoTree.Files("src", "PublicAPI.Unshipped.txt")
            .Where(path => Path.GetFileName(Path.GetDirectoryName(path)) == target))
        {
            var shipped = Path.Combine(Path.GetDirectoryName(path)!, "PublicAPI.Shipped.txt");
            var lines = File.ReadLines(shipped).Concat(File.ReadLines(path)).ToArray();
            var deleted = lines.Where(line => line.StartsWith(Removed, StringComparison.Ordinal))
                .Select(line => line[Removed.Length..]).ToHashSet(StringComparer.Ordinal);
            foreach (var line in lines)
            {
                if (line.Length > 0 && line[0] is not ('#' or '*') && !deleted.Contains(line))
                {
                    yield return line;
                }
            }
        }
    }

    internal static bool ExceptionFor(string receiver, string member) =>
        Vocabulary["exceptions"]!.AsArray().Any(row => row!["receiver"]!.GetValue<string>() == receiver &&
            row["members"]!.AsArray().Any(name => name!.GetValue<string>() == member));

    private static bool Declared(string receiver, string member) =>
        Vocabulary["declarations"]!.AsArray().Single(row => row!["receiver"]!.GetValue<string>() == receiver)!["members"]!
            .AsArray().Any(name => name!.GetValue<string>() == member);

    private static bool IsViolation(string signature)
    {
        var asynchronous = signature.Contains(" -> System.Threading.Tasks.", StringComparison.Ordinal) ||
            signature.Contains(" -> System.Collections.Generic.IAsyncEnumerable<", StringComparison.Ordinal);
        var extension = Extension.Match(signature);
        if (extension.Success)
        {
            return asynchronous || Forbidden(extension.Groups["member"].Value);
        }

        var match = Declaration.Match(signature);
        if (!match.Success)
        {
            return false;
        }

        var type = match.Groups["type"].Value;
        var member = match.Groups["member"].Value;
        if (type == "Workflow<TState>")
        {
            return asynchronous || (member is not ("" or "Workflow" or "Flow") && !Declared(type, member));
        }

        var route = type["Routes.".Length..];
        var name = route.Split('<')[0];
        if (member == name)
        {
            return false;
        }

        var identity = member.Length == 0 ? route : $"{route}.{member}";
        if (ExceptionFor("Bifrost.Services.Routes", identity))
        {
            return false;
        }

        return asynchronous || Forbidden(member.Length == 0 ? name : member) ||
            (name.EndsWith("Route", StringComparison.Ordinal) && signature.Contains('(') && !Declared("Routes.*Route", member));
    }

    private static bool Forbidden(string name) =>
        name.EndsWith(Vocabulary["forbiddenSuffix"]!.GetValue<string>(), StringComparison.Ordinal) ||
        Words("forbiddenTerms").Any(term => name.Contains(term, StringComparison.Ordinal));

    private static IEnumerable<string> Words(string key) =>
        Vocabulary[key]!.AsArray().Select(item => item!.GetValue<string>());
}
