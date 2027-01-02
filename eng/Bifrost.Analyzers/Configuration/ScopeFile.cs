// =============================================================================
// <copyright file="ScopeFile.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Bifrost.Analyzers.Rules;

namespace Bifrost.Analyzers.Configuration;

/// <summary>
/// The parsed <c>eng/Bifrost.Analyzers/scopes.json</c>. A rule is active for a project
/// only when the file lists the project under that rule, and it restricts only the exact
/// symbols, owners and types that the file names. Nothing in source code can widen an
/// owner list or remove a project, so a class name, a directory or an attribute that a
/// type applies to itself grants no exemption.
/// </summary>
internal sealed class ScopeFile
{
    /// <summary>The repo-relative path of the scope file.</summary>
    public const string RelativePath = "eng/Bifrost.Analyzers/scopes.json";

    /// <summary>
    /// The properties of BFI019 to BFI026. They share one schema, so a rule of that group needs no change to this
    /// file: <c>owners</c> and <c>symbols</c> are type and member names, <c>restrictions</c> pairs symbols with their
    /// owners as BFI001 does, and <c>lists</c> and <c>settings</c> carry what the rule declares in <see cref="Declared"/>.
    /// </summary>
    private static readonly ImmutableArray<string> SubstrateKeys =
        ImmutableArray.Create("projects", "owners", "symbols", "restrictions", "lists", "settings", "entryPoint");

    private static readonly ImmutableDictionary<string, ImmutableArray<string>> AllowedKeys =
        new Dictionary<string, ImmutableArray<string>>(StringComparer.Ordinal)
        {
            [BfiCatalog.Bfi001] = ImmutableArray.Create("projects", "restrictions"),
            [BfiCatalog.Bfi002] = ImmutableArray.Create("projects", "participants", "owners", "symbols", "entryPoint"),
            [BfiCatalog.Bfi003] = ImmutableArray.Create("projects", "stagingTypes", "receipts", "symbols", "entryPoint"),
            [BfiCatalog.Bfi004] = ImmutableArray.Create("projects", "boundaries", "identityTypes", "checkDurationNarrowing", "entryPoint"),
            [BfiCatalog.Bfi005] = ImmutableArray.Create("projects", "deterministic", "symbols", "entryPoint"),
            [BfiCatalog.Bfi006] = ImmutableArray.Create("projects", "owners", "receipts", "symbols", "restrictions", "entryPoint"),
            [BfiCatalog.Bfi007] = ImmutableArray.Create("projects", "catalogs"),
            [BfiCatalog.Bfi008] = ImmutableArray.Create("projects", "owners", "lists", "entryPoint"),
            [BfiCatalog.Bfi009] = ImmutableArray.Create("projects", "closedOutcomes", "entryPoint"),
            [BfiCatalog.Bfi010] = ImmutableArray.Create("projects", "entryPoint"),
            [BfiCatalog.Bfi011] = ImmutableArray.Create("projects", "scopedResources", "entryPoint"),
            [BfiCatalog.Bfi012] = ImmutableArray.Create("projects", "owners", "entryPoint"),
            [BfiCatalog.Bfi013] = ImmutableArray.Create("projects", "owners", "entryPoint"),
            [BfiCatalog.Bfi014] = ImmutableArray.Create("projects", "entryPoint"),
            [BfiCatalog.Bfi015] = ImmutableArray.Create("projects", "closedOutcomes", "entryPoint"),
            [BfiCatalog.Bfi016] = ImmutableArray.Create("projects", "boundaries", "entryPoint"),
            [BfiCatalog.Bfi017] = ImmutableArray.Create("projects", "owners", "entryPoint"),
            [BfiCatalog.Bfi018] = ImmutableArray.Create("projects", "owners", "entryPoint"),
            [BfiCatalog.Bfi019] = SubstrateKeys,
            [BfiCatalog.Bfi020] = SubstrateKeys,
            [BfiCatalog.Bfi021] = SubstrateKeys,
            [BfiCatalog.Bfi022] = SubstrateKeys,
            [BfiCatalog.Bfi023] = SubstrateKeys,
            [BfiCatalog.Bfi024] = SubstrateKeys,
            [BfiCatalog.Bfi025] = SubstrateKeys,
            [BfiCatalog.Bfi026] = SubstrateKeys,
            [BfiCatalog.Bfi027] = ImmutableArray.Create("projects", "restrictions", "entryPoint"),
            [BfiCatalog.Bfi028] = SubstrateKeys,
            [BfiCatalog.Bfi029] = SubstrateKeys,
            [BfiCatalog.Bfi030] = SubstrateKeys,
            [BfiCatalog.Bfi031] = SubstrateKeys,
            [BfiCatalog.Bfi032] = SubstrateKeys,
            [BfiCatalog.Bfi033] = SubstrateKeys,
            [BfiCatalog.Bfi034] = SubstrateKeys,
            [BfiCatalog.Bfi035] = SubstrateKeys,
            [BfiCatalog.Bfi036] = SubstrateKeys,
        }.ToImmutableDictionary(StringComparer.Ordinal);

    /// <summary>
    /// The names that <c>lists</c> and <c>settings</c> may carry for each rule that declares them. Each rule declares
    /// its names beside its code, in <c>ListNames</c> and <c>SettingNames</c>, and the parser rejects every other name.
    /// So a misspelled name fails the file; it cannot leave a list silently empty.
    /// </summary>
    private static readonly ImmutableDictionary<string, DeclaredNames> Declared =
        new Dictionary<string, DeclaredNames>(StringComparer.Ordinal)
        {
            [BfiCatalog.Bfi008] = new DeclaredNames(DetachedLaunchAndDrainRule.ListNames, ImmutableArray<string>.Empty),
            [BfiCatalog.Bfi019] = new DeclaredNames(ZeroArrowControlFlowRule.ListNames, ZeroArrowControlFlowRule.SettingNames),
            [BfiCatalog.Bfi020] = new DeclaredNames(CanonicalPostgresPlumbingRule.ListNames, CanonicalPostgresPlumbingRule.SettingNames),
            [BfiCatalog.Bfi021] = new DeclaredNames(BoundedBufferAndArrayPoolRule.ListNames, BoundedBufferAndArrayPoolRule.SettingNames),
            [BfiCatalog.Bfi022] = new DeclaredNames(CanonicalJsonBufferRule.ListNames, CanonicalJsonBufferRule.SettingNames),
            [BfiCatalog.Bfi023] = new DeclaredNames(CancellationAndDeadlineScopeRule.ListNames, CancellationAndDeadlineScopeRule.SettingNames),
            [BfiCatalog.Bfi024] = new DeclaredNames(BitsetAndGraphWalkRule.ListNames, BitsetAndGraphWalkRule.SettingNames),
            [BfiCatalog.Bfi025] = new DeclaredNames(RoslynHelperHygieneRule.ListNames, RoslynHelperHygieneRule.SettingNames),
            [BfiCatalog.Bfi026] = new DeclaredNames(UniversalLifecycleAndRetryCeremonyRule.ListNames, UniversalLifecycleAndRetryCeremonyRule.SettingNames),
            [BfiCatalog.Bfi028] = new DeclaredNames(UnbatchedHotPathPersistenceRule.ListNames, UnbatchedHotPathPersistenceRule.SettingNames),
            [BfiCatalog.Bfi029] = new DeclaredNames(LookupAndIdentifierSubstrateRule.ListNames, LookupAndIdentifierSubstrateRule.SettingNames),
            [BfiCatalog.Bfi030] = new DeclaredNames(HotPathAsyncAndTelemetryRule.ListNames, HotPathAsyncAndTelemetryRule.SettingNames),
            [BfiCatalog.Bfi031] = new DeclaredNames(DigestMatchAndValidatedIdentityRule.ListNames, DigestMatchAndValidatedIdentityRule.SettingNames),
            [BfiCatalog.Bfi032] = new DeclaredNames(CleanBreakRule.ListNames, CleanBreakRule.SettingNames),
            [BfiCatalog.Bfi033] = new DeclaredNames(LiveProductionWiringRule.ListNames, LiveProductionWiringRule.SettingNames),
            [BfiCatalog.Bfi034] = new DeclaredNames(OptimalDefaultsRule.ListNames, OptimalDefaultsRule.SettingNames),
            [BfiCatalog.Bfi035] = new DeclaredNames(VerificationCostRule.ListNames, VerificationCostRule.SettingNames),
            [BfiCatalog.Bfi036] = new DeclaredNames(HybridCacheConservationRule.ListNames, HybridCacheConservationRule.SettingNames),
        }.ToImmutableDictionary(StringComparer.Ordinal);

    private static readonly ImmutableArray<string> RestrictionKeys = ImmutableArray.Create("symbols", "owners", "receipts", "tables", "entryPoint");

    private ScopeFile(ImmutableDictionary<string, RuleScope> rules)
    {
        this.Rules = rules;
    }

    /// <summary>Gets the scope of each rule that the file names, by rule id.</summary>
    public ImmutableDictionary<string, RuleScope> Rules { get; }

    /// <summary>
    /// Parses and validates a scope file. Every problem is reported; a file with any
    /// problem yields no scope, so an invalid file can never leave a rule silently off.
    /// </summary>
    /// <param name="text">The file text.</param>
    /// <param name="knownProjects">
    /// The project names that exist, or <see langword="null"/> when the caller cannot
    /// enumerate them (the analyzer inside the compiler cannot read the file system).
    /// </param>
    /// <param name="scope">The parsed scope when there are no problems.</param>
    /// <returns>The problems, empty when the file is valid.</returns>
    public static IReadOnlyList<string> TryParse(string text, IEnumerable<string>? knownProjects, out ScopeFile? scope)
    {
        scope = null;
        var problems = new List<string>();
        object? root;
        try
        {
            root = JsonReader.Parse(text);
        }
        catch (FormatException exception)
        {
            problems.Add("not valid JSON: " + exception.Message);
            return problems;
        }

        if (root is not Dictionary<string, object?> top || top.Count != 1 || !top.TryGetValue("rules", out var rulesValue)
            || rulesValue is not Dictionary<string, object?> rules)
        {
            problems.Add("the document must be an object with exactly one property 'rules', an object keyed by rule id");
            return problems;
        }

        var known = knownProjects is null ? null : new HashSet<string>(knownProjects, StringComparer.Ordinal);
        var scopes = ImmutableDictionary.CreateBuilder<string, RuleScope>(StringComparer.Ordinal);
        foreach (var pair in rules)
        {
            var rule = BfiCatalog.Find(pair.Key);
            if (rule is null || pair.Key == BfiCatalog.Bfi000)
            {
                problems.Add("unknown rule '" + pair.Key + "'");
                continue;
            }

            if (!AllowedKeys.TryGetValue(pair.Key, out var keys))
            {
                problems.Add("rule '" + pair.Key + "' is not implemented, so it cannot be scoped");
                continue;
            }

            if (pair.Value is not Dictionary<string, object?> body)
            {
                problems.Add("rule '" + pair.Key + "' must be an object");
                continue;
            }

            var parsed = ParseRule(pair.Key, rule, body, keys, known, problems);
            if (parsed is not null)
            {
                scopes.Add(pair.Key, parsed);
            }
        }

        if (problems.Count == 0)
        {
            scope = new ScopeFile(scopes.ToImmutable());
        }

        return problems;
    }

    /// <summary>Gets the scope of a rule when it is active for a project.</summary>
    /// <param name="ruleId">The rule id.</param>
    /// <param name="project">The project (assembly) name.</param>
    /// <returns>The rule scope, or <see langword="null"/> when the rule is inactive for the project.</returns>
    public RuleScope? ActiveFor(string ruleId, string project) =>
        this.Rules.TryGetValue(ruleId, out var rule) && rule.Projects.Contains(project, StringComparer.Ordinal) ? rule : null;

    private static RuleScope? ParseRule(
        string id,
        BfiRule rule,
        Dictionary<string, object?> body,
        ImmutableArray<string> keys,
        HashSet<string>? known,
        List<string> problems)
    {
        var start = problems.Count;
        foreach (var key in body.Keys.Where(key => !keys.Contains(key, StringComparer.Ordinal)))
        {
            problems.Add("rule '" + id + "' has unknown property '" + key + "'");
        }

        var projects = Strings(body, "projects", id, problems, required: true);
        foreach (var project in projects)
        {
            if (known is not null && !known.Contains(project))
            {
                problems.Add("rule '" + id + "' names unknown project '" + project + "'");
            }
        }

        foreach (var duplicate in projects.GroupBy(p => p, StringComparer.Ordinal).Where(g => g.Count() > 1))
        {
            problems.Add("rule '" + id + "' lists project '" + duplicate.Key + "' more than once");
        }

        var restrictions = ParseRestrictions(id, rule, body, problems);

        var entryPoint = Text(body, "entryPoint", id, problems) ?? rule.EntryPoint;
        var checkDurationNarrowing = Bool(body, "checkDurationNarrowing", id, problems);
        Declared.TryGetValue(id, out var declared);
        var lists = NamedLists(body, id, declared, problems);
        var settings = NamedSettings(body, id, declared, problems);
        if (problems.Count != start)
        {
            return null;
        }

        return new RuleScope(
            id,
            entryPoint,
            projects,
            restrictions,
            Strings(body, "boundaries", id, problems, required: false),
            Strings(body, "identityTypes", id, problems, required: false),
            Strings(body, "deterministic", id, problems, required: false),
            Strings(body, "symbols", id, problems, required: false),
            Strings(body, "catalogs", id, problems, required: false),
            Strings(body, "closedOutcomes", id, problems, required: false),
            Strings(body, "owners", id, problems, required: false),
            Strings(body, "participants", id, problems, required: false),
            Strings(body, "stagingTypes", id, problems, required: false),
            Strings(body, "receipts", id, problems, required: false),
            Strings(body, "scopedResources", id, problems, required: false),
            checkDurationNarrowing,
            lists,
            settings);
    }

    /// <summary>
    /// Reads the <c>lists</c> object of a rule: each property is a declared name with an array of non-empty strings.
    /// The result has one entry for each declared name, empty when the file omits it.
    /// </summary>
    private static ImmutableDictionary<string, ImmutableArray<string>> NamedLists(
        Dictionary<string, object?> body,
        string id,
        DeclaredNames? declared,
        List<string> problems)
    {
        var lists = ImmutableDictionary.CreateBuilder<string, ImmutableArray<string>>(StringComparer.Ordinal);
        foreach (var name in declared?.Lists ?? ImmutableArray<string>.Empty)
        {
            lists[name] = ImmutableArray<string>.Empty;
        }

        if (!body.TryGetValue("lists", out var value))
        {
            return lists.ToImmutable();
        }

        if (value is not Dictionary<string, object?> named)
        {
            problems.Add("rule '" + id + "' property 'lists' must be an object of named string arrays");
            return lists.ToImmutable();
        }

        foreach (var name in named.Keys.Where(name => !lists.ContainsKey(name)))
        {
            problems.Add("rule '" + id + "' has unknown list '" + name + "'");
        }

        foreach (var name in named.Keys.Where(lists.ContainsKey).ToList())
        {
            lists[name] = Strings(named, name, id, problems, required: true);
        }

        return lists.ToImmutable();
    }

    /// <summary>
    /// Reads the <c>settings</c> object of a rule: each property is a declared name with a non-empty string. The
    /// result has one entry for each declared name, <see langword="null"/> when the file omits it.
    /// </summary>
    private static ImmutableDictionary<string, string?> NamedSettings(
        Dictionary<string, object?> body,
        string id,
        DeclaredNames? declared,
        List<string> problems)
    {
        var settings = ImmutableDictionary.CreateBuilder<string, string?>(StringComparer.Ordinal);
        foreach (var name in declared?.Settings ?? ImmutableArray<string>.Empty)
        {
            settings[name] = null;
        }

        if (!body.TryGetValue("settings", out var value))
        {
            return settings.ToImmutable();
        }

        if (value is not Dictionary<string, object?> named)
        {
            problems.Add("rule '" + id + "' property 'settings' must be an object of named strings");
            return settings.ToImmutable();
        }

        foreach (var name in named.Keys.Where(name => !settings.ContainsKey(name)))
        {
            problems.Add("rule '" + id + "' has unknown setting '" + name + "'");
        }

        foreach (var name in named.Keys.Where(settings.ContainsKey).ToList())
        {
            settings[name] = Text(named, name, id, problems);
        }

        return settings.ToImmutable();
    }

    private static ImmutableArray<Restriction> ParseRestrictions(
        string id,
        BfiRule rule,
        Dictionary<string, object?> body,
        List<string> problems)
    {
        if (!body.TryGetValue("restrictions", out var value))
        {
            return ImmutableArray<Restriction>.Empty;
        }

        if (value is not List<object?> list)
        {
            problems.Add("rule '" + id + "' property 'restrictions' must be an array");
            return ImmutableArray<Restriction>.Empty;
        }

        var restrictions = ImmutableArray.CreateBuilder<Restriction>(list.Count);
        foreach (var item in list)
        {
            restrictions.Add(ParseRestriction(id, rule, item, problems));
        }

        return restrictions.MoveToImmutable();
    }

    private static Restriction ParseRestriction(string id, BfiRule rule, object? item, List<string> problems)
    {
        if (item is not Dictionary<string, object?> body)
        {
            problems.Add("rule '" + id + "' has a restriction that is not an object");
            return new Restriction(ImmutableArray<string>.Empty, ImmutableArray<string>.Empty, rule.EntryPoint);
        }

        foreach (var key in body.Keys.Where(key => !RestrictionKeys.Contains(key, StringComparer.Ordinal)))
        {
            problems.Add("rule '" + id + "' has a restriction with unknown property '" + key + "'");
        }

        var symbols = Strings(body, "symbols", id, problems, required: true);
        if (symbols.IsEmpty)
        {
            problems.Add("rule '" + id + "' has a restriction without symbols");
        }

        var owners = Strings(body, "owners", id, problems, required: true);
        var receipts = Strings(body, "receipts", id, problems, required: false);
        CheckTables(id, body, owners, problems);
        return new Restriction(
            symbols,
            owners,
            Text(body, "entryPoint", id, problems) ?? rule.EntryPoint,
            receipts);
    }

    /// <summary>
    /// Checks the optional <c>tables</c> of a restriction: an object that names, for each owner, the schema-qualified
    /// tables and store functions that its SQL names. When a restriction has it, each owner has one entry, each entry
    /// is an owner, and each value is an array of names. The analyzer does not read the names; a test of the
    /// repository compares them with the source of each owner, so an owner that starts to name another table changes
    /// this file in the same review.
    /// </summary>
    private static void CheckTables(string id, Dictionary<string, object?> body, ImmutableArray<string> owners, List<string> problems)
    {
        if (!body.TryGetValue("tables", out var value))
        {
            return;
        }

        if (value is not Dictionary<string, object?> tables)
        {
            problems.Add("rule '" + id + "' has a restriction whose 'tables' is not an object keyed by owner");
            return;
        }

        foreach (var owner in owners.Where(owner => !tables.ContainsKey(owner)))
        {
            problems.Add("rule '" + id + "' has a restriction whose 'tables' has no entry for owner '" + owner + "'");
        }

        foreach (var pair in tables)
        {
            if (!owners.Contains(pair.Key, StringComparer.Ordinal))
            {
                problems.Add("rule '" + id + "' has a restriction whose 'tables' names '" + pair.Key + "', which is not an owner");
            }

            if (pair.Value is not List<object?> names || names.Any(name => name is not string text || text.Trim().Length == 0))
            {
                problems.Add("rule '" + id + "' has a restriction whose 'tables' for '" + pair.Key + "' is not an array of non-empty strings");
            }
        }
    }

    private static ImmutableArray<string> Strings(Dictionary<string, object?> body, string key, string id, List<string> problems, bool required)
    {
        if (!body.TryGetValue(key, out var value))
        {
            if (required)
            {
                problems.Add("rule '" + id + "' lacks property '" + key + "'");
            }

            return ImmutableArray<string>.Empty;
        }

        if (value is not List<object?> list || list.Any(entry => entry is not string text || text.Trim().Length == 0))
        {
            problems.Add("rule '" + id + "' property '" + key + "' must be an array of non-empty strings");
            return ImmutableArray<string>.Empty;
        }

        return list.Cast<string>().ToImmutableArray();
    }

    private static string? Text(Dictionary<string, object?> body, string key, string id, List<string> problems)
    {
        if (!body.TryGetValue(key, out var value))
        {
            return null;
        }

        if (value is not string text || text.Trim().Length == 0)
        {
            problems.Add("rule '" + id + "' property '" + key + "' must be a non-empty string");
            return null;
        }

        return text;
    }

    private static bool Bool(Dictionary<string, object?> body, string key, string id, List<string> problems)
    {
        if (!body.TryGetValue(key, out var value))
        {
            return false;
        }

        if (value is not bool flag)
        {
            problems.Add("rule '" + id + "' property '" + key + "' must be a boolean");
            return false;
        }

        return flag;
    }

    /// <summary>The list and setting names that one rule declares.</summary>
    private sealed class DeclaredNames
    {
        public DeclaredNames(ImmutableArray<string> lists, ImmutableArray<string> settings)
        {
            this.Lists = lists;
            this.Settings = settings;
        }

        public ImmutableArray<string> Lists { get; }

        public ImmutableArray<string> Settings { get; }
    }
}
