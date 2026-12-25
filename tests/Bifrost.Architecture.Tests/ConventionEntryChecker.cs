// =============================================================================
// <copyright file="ConventionEntryChecker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Reads the prose file of one convention invariant (U-10 to U-19) and lists what it
/// lacks. An entry is complete when it states an owner, one answer each for
/// construction, compilation and conformance, and its enforcement scope in v4.2.0 and
/// in the second stack. The checker is a pure function of the text so a test can run
/// it on a deliberately incomplete entry and require a failure.
/// </summary>
internal static class ConventionEntryChecker
{
    private static readonly Regex Heading = new(@"^## (.+?)\s*$", RegexOptions.CultureInvariant | RegexOptions.Multiline);

    /// <summary>Lists the missing parts of an entry; empty when the entry is complete.</summary>
    /// <param name="id">The invariant id, used in messages.</param>
    /// <param name="markdown">The text of the prose file.</param>
    /// <returns>One message per missing part.</returns>
    public static IReadOnlyList<string> Problems(string id, string markdown)
    {
        var sections = Sections(markdown);
        var problems = new List<string>();

        if (!sections.TryGetValue("Owner", out var owner) || string.IsNullOrWhiteSpace(owner))
        {
            problems.Add($"{id} states no owner (a non-empty '## Owner' section)");
        }

        sections.TryGetValue("Three answers", out var answers);
        foreach (var answer in new[] { "Construction", "Compilation", "Conformance" })
        {
            if (!HasBullet(answers, answer))
            {
                problems.Add($"{id} gives no {answer} answer (a '- **{answer}** — ...' bullet under '## Three answers')");
            }
        }

        sections.TryGetValue("Enforcement scope", out var scope);
        foreach (var label in new[] { "v4.2.0", "Second stack" })
        {
            if (!HasBullet(scope, label, prefixMatch: true))
            {
                problems.Add($"{id} states no scope for '{label}' (a '- **{label}...** — ...' bullet under '## Enforcement scope')");
            }
        }

        return problems;
    }

    private static bool HasBullet(string? section, string label, bool prefixMatch = false)
    {
        if (section is null)
        {
            return false;
        }

        var closing = prefixMatch ? @"[^*\n]*\*\*" : @"\*\*";
        var pattern = new Regex(
            @"^- \*\*" + Regex.Escape(label) + closing + @" — \S",
            RegexOptions.CultureInvariant | RegexOptions.Multiline);
        return pattern.IsMatch(section);
    }

    private static Dictionary<string, string> Sections(string markdown)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        var matches = Heading.Matches(markdown);
        for (var i = 0; i < matches.Count; i++)
        {
            var start = matches[i].Index + matches[i].Length;
            var end = i + 1 < matches.Count ? matches[i + 1].Index : markdown.Length;
            result[matches[i].Groups[1].Value] = markdown[start..end];
        }

        return result;
    }
}
