// =============================================================================
// <copyright file="AmbientTimeRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>BFI005: designated deterministic code reads no ambient time or entropy (U-16).</summary>
public sealed class AmbientTimeRuleTests
{
    /// <summary>Gets the scope that the repository file starts with, made active for the fixture's planner.</summary>
    private static string Scope
    {
        get
        {
            var symbols = RepositoryScope.Symbols(BfiCatalog.Bfi005);
            return AnalyzerHarness.Scope(
                BfiCatalog.Bfi005,
                "\"deterministic\": [\"Fixture.Product.Planner\"], \"symbols\": [" + string.Join(", ", symbols.Select(s => "\"" + s + "\"")) + "]");
        }
    }

    [Test]
    public async Task RecordedInputsAreValidAndUndesignatedCodeIsOutOfScope()
    {
        var result = await AnalyzerHarness.RunAsync("""
            namespace Fixture.Product
            {
                using System;

                public sealed class Planner
                {
                    public DateTimeOffset Due(DateTimeOffset recordedNow, TimeSpan delay) => recordedNow + delay;

                    public Guid Next(Func<Guid> mint) => mint();
                }

                public sealed class Host
                {
                    public DateTimeOffset Now() => DateTimeOffset.UtcNow;

                    public DateTimeOffset Plan(Planner planner) => planner.Due(DateTimeOffset.UtcNow, TimeSpan.FromSeconds(1));
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    [Arguments("DateTime.UtcNow")]
    [Arguments("DateTime.Now")]
    [Arguments("DateTimeOffset.UtcNow")]
    [Arguments("DateTimeOffset.Now")]
    [Arguments("Guid.NewGuid()")]
    [Arguments("new Random().Next()")]
    [Arguments("Random.Shared.Next()")]
    [Arguments("Stopwatch.GetTimestamp()")]
    [Arguments("Stopwatch.StartNew().Elapsed")]
    [Arguments("TimeProvider.System.GetUtcNow()")]
    [Arguments("Environment.TickCount")]
    [Arguments("Environment.TickCount64")]
    [Arguments("((Func<Guid>)Guid.NewGuid)()")]
    [Arguments("new Func<long>(() => Environment.TickCount64)()")]
    public async Task AmbientReadInThePlannerReportsBfi005(string expression)
    {
        var result = await AnalyzerHarness.RunAsync($$"""
            namespace Fixture.Product
            {
                using System;
                using System.Diagnostics;

                public sealed class Planner
                {
                    public object Decide() => {{expression}};
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsNotEmpty();
        await Assert.That(result.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi005]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("Fixture.Product.Planner");
    }

    /// <summary>Reads the designated types and ambient symbols of the repository scope file.</summary>
    private static RuleScope RepositoryRule()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);
        return problems.Count == 0 && scope is not null
            ? scope.Rules[BfiCatalog.Bfi005]
            : throw new InvalidOperationException("The repository scope file is invalid: " + string.Join("; ", problems));
    }

    [Test]
    public async Task TheRepositoryScopeActivatesTheRuleForThePlannerTheEvaluatorAndTheCodec()
    {
        var rule = RepositoryRule();

        await Assert.That(rule.Projects).Contains("Bifrost");
        await Assert.That(rule.Deterministic).Contains("Bifrost.Execution.Continuation.WorkflowPlanner");
        await Assert.That(rule.Deterministic).Contains("Bifrost.Services.Compilation.CanonicalGraphJson");
        await Assert.That(rule.Deterministic.Any(name => name.StartsWith("Bifrost.Execution.Portable.", StringComparison.Ordinal))).IsTrue();
    }

    [Test]
    public async Task EveryDesignatedTypeOfTheRepositoryScopeIsDeclaredInTheProduct()
    {
        var sources = Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src", "Bifrost"), "*.cs", SearchOption.AllDirectories)
            .Where(path => !path.Contains("/obj/", StringComparison.Ordinal) && !path.Contains("/bin/", StringComparison.Ordinal))
            .Select(File.ReadAllText)
            .ToList();
        var missing = new List<string>();
        foreach (var name in RepositoryRule().Deterministic)
        {
            var split = name.LastIndexOf('.');
            var space = name[..split];
            var type = name[(split + 1)..];
            var declared = sources.Any(text =>
                Regex.IsMatch(text, @"^namespace\s+" + Regex.Escape(space) + @"\s*;", RegexOptions.Multiline)
                && Regex.IsMatch(text, @"\b(class|struct|record)\s+" + Regex.Escape(type) + @"\b"));
            if (!declared)
            {
                missing.Add(name);
            }
        }

        await Assert.That(missing).IsEmpty();
    }

    [Test]
    public async Task AnAmbientReadInEachDesignatedTypeOfTheRepositoryScopeFailsTheBuild()
    {
        var rule = RepositoryRule();
        var types = rule.Deterministic.Select(name => (Space: name[..name.LastIndexOf('.')], Type: name[(name.LastIndexOf('.') + 1)..])).ToList();
        var source = string.Join(
            "\n",
            types.Select(t => "namespace " + t.Space + " { public sealed class " + t.Type + " { public System.Guid Mint() => System.Guid.NewGuid(); public long Now() => System.DateTime.UtcNow.Ticks; } }"));
        var scope = AnalyzerHarness.Scope(
            BfiCatalog.Bfi005,
            "\"deterministic\": [" + string.Join(", ", rule.Deterministic.Select(n => "\"" + n + "\"")) + "], \"symbols\": ["
            + string.Join(", ", rule.Symbols.Select(s => "\"" + s + "\"")) + "]");

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids.Count).IsEqualTo(types.Count * 2);
        await Assert.That(result.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi005]);
    }
}
