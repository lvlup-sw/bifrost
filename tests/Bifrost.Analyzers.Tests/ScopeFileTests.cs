// =============================================================================
// <copyright file="ScopeFileTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The scope file is the only switch for a rule, so it must be exact: an unknown rule, an
/// unimplemented rule or an unknown project fails, and the analyzer reports BFI000 rather
/// than leaving a rule silently off.
/// </summary>
public sealed class ScopeFileTests
{
    [Test]
    public async Task RepositoryScopeFileIsValidAndActivatesOnlyTheRulesOfThisStack()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(problems).IsEmpty();
        await Assert.That(scope!.Rules.Keys.Order(StringComparer.Ordinal)).IsEquivalentTo(BfiCatalog.ScopableIds().ToList());
        await Assert.That(scope.Rules.Where(rule => rule.Value.Projects.Length != 0).Select(rule => rule.Key)).IsEquivalentTo([BfiCatalog.Bfi005]);
    }

    [Test]
    public async Task UnknownRuleFails()
    {
        var problems = ScopeFile.TryParse("""{ "rules": { "BFX999": { "projects": [] } } }""", RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).Contains(problem => problem.Contains("unknown rule 'BFX999'", StringComparison.Ordinal));
    }

    [Test]
    public async Task UnimplementedRuleFails()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi002}}": { "projects": [] } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).Contains(problem => problem.Contains("not implemented", StringComparison.Ordinal));
    }

    [Test]
    public async Task UnknownProjectFails()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi009}}": { "projects": ["Bifrost.Durable", "Bifrost.Nowhere"], "closedOutcomes": [] } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).IsEquivalentTo(["rule '" + BfiCatalog.Bfi009 + "' names unknown project 'Bifrost.Nowhere'"]);
    }

    [Test]
    public async Task UnknownPropertyFails()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi005}}": { "projects": [], "exempt": ["Fixture.Product.Planner"] } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out _);

        await Assert.That(problems).Contains(problem => problem.Contains("unknown property 'exempt'", StringComparison.Ordinal));
    }

    [Test]
    public async Task AnalyzerReportsBfi000ForAnUnknownRule()
    {
        var result = await AnalyzerHarness.RunAsync("public sealed class C { }", """{ "rules": { "BFX999": { "projects": [] } } }""");

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains("BFX999");
    }

    [Test]
    public async Task AnalyzerReportsBfi000WhenTheConfigurationIsNotPassed()
    {
        var withoutScope = await AnalyzerHarness.RunAsync("public sealed class C { }", scope: null);
        var withoutExceptions = await AnalyzerHarness.RunAsync("public sealed class C { }", """{ "rules": {} }""", exceptions: null);

        await Assert.That(withoutScope.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(withoutExceptions.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task AnalyzerReportsBfi000ForAnExceptionNamingAnUnknownRule()
    {
        var exceptions = """{ "exceptions": [ { "id": "EX-900", "boundary": "src/Fixture.Product", "rules": ["BFX999"] } ] }""";

        var result = await AnalyzerHarness.RunAsync("public sealed class C { }", """{ "rules": {} }""", exceptions);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task AnActiveRuleWhoseSymbolsDoNotResolveReportsBfi000()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi001, """
        "restrictions": [ { "symbols": ["Fixture.Missing.Executor"], "owners": [] } ]
        """);

        var result = await AnalyzerHarness.RunAsync("public sealed class C { }", scope);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task RepositoryExceptionListParsesForTheAnalyzer()
    {
        var problems = ExceptionFile.TryParse(File.ReadAllText(RepoRoot.File(ExceptionFile.RelativePath)), out var file);

        await Assert.That(problems).IsEmpty();
        await Assert.That(file!.Exceptions).IsNotEmpty();
    }

    [Test]
    public async Task PartiallyUnresolvedSymbolsAndOverlappingProjectPrefixesReportBfi000()
    {
        const string source = """
            namespace Fixture.Product
            {
                public readonly record struct RunId(System.Guid Value);
                public sealed class KernelStore { }
                public sealed class Planner { }
            }
            """;

        var bfi001OwnerMissing = AnalyzerHarness.Scope(BfiCatalog.Bfi001, """
            "restrictions": [ { "symbols": ["System.DateTime.UtcNow"], "owners": ["Fixture.Product.KernelStore", "Fixture.Product.MissingOwner"] } ]
            """);
        var bfi004IdentityMissing = AnalyzerHarness.Scope(BfiCatalog.Bfi004, """
            "boundaries": ["Fixture.Product.KernelStore"], "identityTypes": ["Fixture.Product.RunId", "Fixture.Product.MissingIdentity"]
            """);
        var bfi005PartialMissing = AnalyzerHarness.Scope(BfiCatalog.Bfi005, """
            "deterministic": ["Fixture.Product.Planner", "Fixture.Product.MissingPlanner"], "symbols": ["System.DateTime.UtcNow"]
            """);
        var overlappingPrefix = $$"""
            { "rules": { "{{BfiCatalog.Bfi009}}": { "projects": ["Fixture", "Fixture.Product"], "closedOutcomes": ["Fixture.Product.MissingOutcome"] } } }
            """;

        var r1 = await AnalyzerHarness.RunAsync(source, bfi001OwnerMissing);
        var r4 = await AnalyzerHarness.RunAsync(source, bfi004IdentityMissing);
        var r5 = await AnalyzerHarness.RunAsync(source, bfi005PartialMissing);
        var r9 = await AnalyzerHarness.RunAsync(source, overlappingPrefix);

        await Assert.That(r1.Ids).Contains(BfiCatalog.Bfi000);
        await Assert.That(r4.Ids).Contains(BfiCatalog.Bfi000);
        await Assert.That(r5.Ids).Contains(BfiCatalog.Bfi000);
        await Assert.That(r9.Ids).Contains(BfiCatalog.Bfi000);
    }
}
