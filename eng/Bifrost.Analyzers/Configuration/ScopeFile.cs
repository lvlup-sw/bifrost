// =============================================================================
// <copyright file="ScopeFile.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;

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

    private static readonly ImmutableDictionary<string, ImmutableArray<string>> AllowedKeys =
        new Dictionary<string, ImmutableArray<string>>(StringComparer.Ordinal)
        {
            [BfiCatalog.Bfi001] = ImmutableArray.Create("projects", "restrictions"),
            [BfiCatalog.Bfi004] = ImmutableArray.Create("projects", "boundaries", "identityTypes", "entryPoint"),
            [BfiCatalog.Bfi005] = ImmutableArray.Create("projects", "deterministic", "symbols", "entryPoint"),
            [BfiCatalog.Bfi007] = ImmutableArray.Create("projects", "catalogs"),
            [BfiCatalog.Bfi009] = ImmutableArray.Create("projects", "closedOutcomes", "entryPoint"),
        }.ToImmutableDictionary(StringComparer.Ordinal);

    private static readonly ImmutableArray<string> RestrictionKeys = ImmutableArray.Create("symbols", "owners", "entryPoint");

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

        var restrictions = ImmutableArray.CreateBuilder<Restriction>();
        if (body.TryGetValue("restrictions", out var restrictionValue))
        {
            if (restrictionValue is not List<object?> list)
            {
                problems.Add("rule '" + id + "' property 'restrictions' must be an array");
            }
            else
            {
                foreach (var item in list)
                {
                    restrictions.Add(ParseRestriction(id, rule, item, problems));
                }
            }
        }

        var entryPoint = Text(body, "entryPoint", id, problems) ?? rule.EntryPoint;
        if (problems.Count != start)
        {
            return null;
        }

        return new RuleScope(
            id,
            entryPoint,
            projects,
            restrictions.ToImmutable(),
            Strings(body, "boundaries", id, problems, required: false),
            Strings(body, "identityTypes", id, problems, required: false),
            Strings(body, "deterministic", id, problems, required: false),
            Strings(body, "symbols", id, problems, required: false),
            Strings(body, "catalogs", id, problems, required: false),
            Strings(body, "closedOutcomes", id, problems, required: false));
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

        return new Restriction(
            symbols,
            Strings(body, "owners", id, problems, required: true),
            Text(body, "entryPoint", id, problems) ?? rule.EntryPoint);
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
}
