// =============================================================================
// <copyright file="SubstrateRuleScaffoldTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Reflection;
using System.Text.Json.Nodes;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Each U-21 substrate rule is wired into the analyzer. The rules share one scope
/// schema, and a rule declares the names of its <c>lists</c> and <c>settings</c> beside its code. No test here
/// depends on what a rule reports, so the rules change without a change to this file.
/// </summary>
public sealed class SubstrateRuleScaffoldTests
{
    private const string AnalyzerCrash = "AD0001";

    /// <summary>The rules of the shared schema with the names that each declares. The names grow as a rule is written.</summary>
    private static readonly (string Id, ImmutableArray<string> Lists, ImmutableArray<string> Settings)[] Declared =
    [
        (BfiCatalog.Bfi019, ZeroArrowControlFlowRule.ListNames, ZeroArrowControlFlowRule.SettingNames),
        (BfiCatalog.Bfi020, CanonicalPostgresPlumbingRule.ListNames, CanonicalPostgresPlumbingRule.SettingNames),
        (BfiCatalog.Bfi021, BoundedBufferAndArrayPoolRule.ListNames, BoundedBufferAndArrayPoolRule.SettingNames),
        (BfiCatalog.Bfi022, CanonicalJsonBufferRule.ListNames, CanonicalJsonBufferRule.SettingNames),
        (BfiCatalog.Bfi023, CancellationAndDeadlineScopeRule.ListNames, CancellationAndDeadlineScopeRule.SettingNames),
        (BfiCatalog.Bfi024, BitsetAndGraphWalkRule.ListNames, BitsetAndGraphWalkRule.SettingNames),
        (BfiCatalog.Bfi025, RoslynHelperHygieneRule.ListNames, RoslynHelperHygieneRule.SettingNames),
        (BfiCatalog.Bfi026, UniversalLifecycleAndRetryCeremonyRule.ListNames, UniversalLifecycleAndRetryCeremonyRule.SettingNames),
        (BfiCatalog.Bfi028, UnbatchedHotPathPersistenceRule.ListNames, UnbatchedHotPathPersistenceRule.SettingNames),
        (BfiCatalog.Bfi029, LookupAndIdentifierSubstrateRule.ListNames, LookupAndIdentifierSubstrateRule.SettingNames),
        (BfiCatalog.Bfi030, HotPathAsyncAndTelemetryRule.ListNames, HotPathAsyncAndTelemetryRule.SettingNames),
        (BfiCatalog.Bfi031, DigestMatchAndValidatedIdentityRule.ListNames, DigestMatchAndValidatedIdentityRule.SettingNames),
        (BfiCatalog.Bfi036, HybridCacheConservationRule.ListNames, HybridCacheConservationRule.SettingNames),
    ];

    /// <summary>
    /// A rule class that the analyzer never calls is off for every project. The check reads the rule classes (each
    /// type named <c>...Rule</c> with a <c>Register</c> method, one for each scopable id) from the analyzer assembly
    /// and the calls from the analyzer source, so a new rule file without its call fails here.
    /// </summary>
    [Test]
    public async Task EveryRuleWithARegisterMethodIsWiredIntoTheAnalyzer()
    {
        var analyzer = File.ReadAllText(RepoRoot.File("eng/Bifrost.Analyzers/ConventionAnalyzer.cs"));
        var rules = typeof(ConventionAnalyzer).Assembly.GetTypes()
            .Where(type => type.Namespace == typeof(RuleReporter).Namespace
                && type.Name.EndsWith("Rule", StringComparison.Ordinal)
                && type.GetMethod("Register", BindingFlags.Public | BindingFlags.Static) is not null)
            .Select(type => type.Name)
            .Order(StringComparer.Ordinal)
            .ToList();
        var unwired = rules.Where(rule => !analyzer.Contains(rule + ".Register(start, ", StringComparison.Ordinal)).ToList();
        var unscoped = Declared
            .Select(rule => rule.Id)
            .Where(id => !analyzer.Contains("configuration.ActiveFor(BfiCatalog.Bfi" + id[3..] + ", project)", StringComparison.Ordinal))
            .ToList();

        await Assert.That(rules.Count).IsEqualTo(BfiCatalog.ScopableIds().Count());
        await Assert.That(unwired).IsEmpty().Because("ConventionAnalyzer.Start calls Register of each rule class");
        await Assert.That(unscoped).IsEmpty().Because("ConventionAnalyzer.Start asks the scope file for each rule of the shared schema");
        await Assert.That(Declared.Select(rule => rule.Id).ToList())
            .IsEquivalentTo(BfiCatalog.All
                .Where(rule => rule.Invariant is BfiCatalog.SubstrateInvariant or BfiCatalog.ConservationInvariant)
                .Select(rule => rule.Id)
                .ToList());
    }

    [Test]
    public async Task TheSharedSchemaCarriesOwnersSymbolsRestrictionsListsAndSettings()
    {
        foreach (var (id, _, _) in Declared)
        {
            var text = $$"""
                { "rules": { "{{id}}": {
                  "projects": ["Bifrost.Durable"],
                  "owners": ["Fixture.Owner"],
                  "symbols": ["System.DateTime.UtcNow"],
                  "restrictions": [ { "symbols": ["Fixture.Raw.Run"], "owners": ["Fixture.Owner"], "entryPoint": "Owner.Run" } ],
                  "lists": {},
                  "settings": {},
                  "entryPoint": "the owner"
                } } }
                """;

            var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

            await Assert.That(problems).IsEmpty().Because(id);
            var rule = scope!.ActiveFor(id, "Bifrost.Durable")!;
            await Assert.That(rule.Owners).IsEquivalentTo(["Fixture.Owner"]);
            await Assert.That(rule.Symbols).IsEquivalentTo(["System.DateTime.UtcNow"]);
            await Assert.That(rule.Restrictions.Single().Symbols).IsEquivalentTo(["Fixture.Raw.Run"]);
            await Assert.That(rule.Restrictions.Single().EntryPoint).IsEqualTo("Owner.Run");
            await Assert.That(rule.EntryPoint).IsEqualTo("the owner");
        }
    }

    /// <summary>A block with <c>projects</c> alone is valid, so a rule can be listed before it is active.</summary>
    [Test]
    public async Task ABlockWithAnEmptyProjectListIsValidAndInactive()
    {
        foreach (var (id, _, _) in Declared)
        {
            var problems = ScopeFile.TryParse($$"""{ "rules": { "{{id}}": { "projects": [] } } }""", RepositoryScope.ProductProjects, out var scope);

            await Assert.That(problems).IsEmpty().Because(id);
            await Assert.That(scope!.ActiveFor(id, "Bifrost.Durable")).IsNull();
            await Assert.That(scope.Rules[id].EntryPoint).IsEqualTo(BfiCatalog.Find(id)!.EntryPoint);
        }
    }

    /// <summary>A name that the rule does not declare fails the file, so a misspelled list is never silently empty.</summary>
    [Test]
    public async Task AListOrSettingThatTheRuleDoesNotDeclareFails()
    {
        foreach (var (id, _, _) in Declared)
        {
            var text = $$"""
                { "rules": { "{{id}}": {
                  "projects": [],
                  "lists": { "aNameThatNoRuleDeclares": ["Fixture.Owner"] },
                  "settings": { "aNameThatNoRuleDeclares": "1" }
                } } }
                """;

            var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

            await Assert.That(scope).IsNull();
            await Assert.That(problems).IsEquivalentTo(
            [
                "rule '" + id + "' has unknown list 'aNameThatNoRuleDeclares'",
                "rule '" + id + "' has unknown setting 'aNameThatNoRuleDeclares'",
            ]);
        }
    }

    [Test]
    public async Task AListsOrSettingsPropertyOfTheWrongShapeFails()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi019}}": { "projects": [], "lists": [], "settings": "none" } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).IsEquivalentTo(
        [
            "rule '" + BfiCatalog.Bfi019 + "' property 'lists' must be an object of named string arrays",
            "rule '" + BfiCatalog.Bfi019 + "' property 'settings' must be an object of named strings",
        ]);
    }

    /// <summary>The rules of the first two waves keep their own keys: the shared schema does not widen them.</summary>
    [Test]
    public async Task ARuleOutsideTheSharedSchemaTakesNoListsOrSettings()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi018}}": { "projects": [], "lists": {}, "settings": {} } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).IsEquivalentTo(
        [
            "rule '" + BfiCatalog.Bfi018 + "' has unknown property 'lists'",
            "rule '" + BfiCatalog.Bfi018 + "' has unknown property 'settings'",
        ]);
    }

    /// <summary>
    /// Each declared name parses and reads back, and a declared name that the file omits reads as empty or
    /// <see langword="null"/>. The test follows the declarations, so it covers each name that a rule adds.
    /// </summary>
    [Test]
    public async Task EachDeclaredListAndSettingReadsBackAndAnOmittedOneIsEmpty()
    {
        foreach (var (id, lists, settings) in Declared)
        {
            var body = new JsonObject
            {
                ["projects"] = new JsonArray(),
                ["lists"] = new JsonObject(lists.Select(name => KeyValuePair.Create<string, JsonNode?>(name, new JsonArray("Fixture." + name)))),
                ["settings"] = new JsonObject(settings.Select(name => KeyValuePair.Create<string, JsonNode?>(name, JsonValue.Create("value of " + name)))),
            };
            var full = new JsonObject { ["rules"] = new JsonObject { [id] = body } }.ToJsonString();
            var bare = $$"""{ "rules": { "{{id}}": { "projects": [] } } }""";

            var fullProblems = ScopeFile.TryParse(full, RepositoryScope.ProductProjects, out var fullScope);
            var bareProblems = ScopeFile.TryParse(bare, RepositoryScope.ProductProjects, out var bareScope);

            await Assert.That(fullProblems).IsEmpty().Because(id);
            await Assert.That(bareProblems).IsEmpty().Because(id);
            await Assert.That(lists.Where(name => !fullScope!.Rules[id].List(name).SequenceEqual(["Fixture." + name])).ToList()).IsEmpty();
            await Assert.That(settings.Where(name => fullScope!.Rules[id].Setting(name) != "value of " + name).ToList()).IsEmpty();
            await Assert.That(lists.Where(name => !bareScope!.Rules[id].List(name).IsEmpty).ToList()).IsEmpty();
            await Assert.That(settings.Where(name => bareScope!.Rules[id].Setting(name) is not null).ToList()).IsEmpty();
        }
    }

    /// <summary>A rule that reads a name it did not declare has a defect, and the read throws; it does not look like an empty list.</summary>
    [Test]
    public async Task AReadOfAnUndeclaredListOrSettingThrows()
    {
        var empty = ImmutableArray<string>.Empty;
        var scope = new RuleScope(
            BfiCatalog.Bfi019,
            "entry",
            empty,
            ImmutableArray<Restriction>.Empty,
            empty,
            empty,
            empty,
            empty,
            empty,
            empty,
            lists: ImmutableDictionary.CreateRange(StringComparer.Ordinal, [KeyValuePair.Create("declared", ImmutableArray.Create("Fixture.Owner"))]),
            settings: ImmutableDictionary.CreateRange(StringComparer.Ordinal, [KeyValuePair.Create("declared", (string?)"1")]));

        await Assert.That(scope.List("declared")).IsEquivalentTo(["Fixture.Owner"]);
        await Assert.That(scope.Setting("declared")).IsEqualTo("1");
        await Assert.That(() => scope.List("undeclared")).ThrowsExactly<KeyNotFoundException>();
        await Assert.That(() => scope.Setting("undeclared")).ThrowsExactly<KeyNotFoundException>();
    }

    /// <summary>
    /// An active rule with an otherwise empty scope may report a configuration problem, and it may not throw: an
    /// exception in a rule is a failed build of every project that the rule covers.
    /// </summary>
    [Test]
    public async Task AnActiveRuleWithAnEmptyScopeDoesNotThrow()
    {
        foreach (var (id, _, _) in Declared)
        {
            var result = await AnalyzerHarness.RunAsync("namespace Fixture;\n\npublic sealed class Plain { }\n", AnalyzerHarness.Scope(id, string.Empty));

            await Assert.That(result.CompilerErrors).IsEmpty();
            await Assert.That(result.Ids).DoesNotContain(AnalyzerCrash).Because(id + ": " + string.Join("; ", result.Diagnostics.Select(d => d.GetMessage())));
        }
    }

    /// <summary>
    /// Each rule of the shared schema has its own block in the repository scope file, with a blank line before it, so
    /// that a change to one rule and a change to its neighbour never meet in one hunk.
    /// </summary>
    [Test]
    public async Task EachRuleOfTheSharedSchemaHasItsOwnBlockInTheRepositoryScopeFile()
    {
        var lines = RepositoryScope.Text.Split('\n').Select(line => line.TrimEnd('\r')).ToList();
        var crowded = Declared
            .Select(rule => rule.Id)
            .Where(id => lines.IndexOf("    \"" + id + "\": {") is var at && (at <= 0 || lines[at - 1].Length != 0))
            .ToList();

        await Assert.That(crowded).IsEmpty();
    }
}
