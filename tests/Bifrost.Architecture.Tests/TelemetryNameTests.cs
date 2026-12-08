// =============================================================================
// <copyright file="TelemetryNameTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Keeps the telemetry names the Aspire integration advertises equal to the meters and
/// activity sources the product code declares, so a dashboard never subscribes to a name
/// nothing emits and never misses one that is emitted.
/// </summary>
public sealed class TelemetryNameTests
{
    private const string AspireFile = "src/Bifrost.Aspire/BifrostAspireExtensions.cs";

    private static readonly Regex Declaration = new(
        @"\b(?<kind>Meter|ActivitySource)\s+\w+\s*=\s*new\s*\(\s*(?<name>""[^""]+""|[A-Za-z_][\w.]*)",
        RegexOptions.CultureInvariant);

    private static readonly Regex Constant = new(
        @"const\s+string\s+(?<id>\w+)\s*=\s*""(?<value>[^""]+)""",
        RegexOptions.CultureInvariant);

    /// <summary>Verifies the advertised meters match the declared meters.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AspireMeterListMatchesDeclaredMeters()
    {
        var declared = Declared("Meter");
        var advertised = Advertised("MeterNames");
        await Assert.That(advertised).IsEquivalentTo(declared)
            .Because($"Aspire lists [{string.Join(", ", advertised)}] but src declares [{string.Join(", ", declared)}].");
    }

    /// <summary>Verifies the advertised activity sources match the declared sources.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AspireActivitySourceListMatchesDeclaredSources()
    {
        var declared = Declared("ActivitySource");
        var advertised = Advertised("ActivitySourceNames");
        await Assert.That(advertised).IsEquivalentTo(declared)
            .Because($"Aspire lists [{string.Join(", ", advertised)}] but src declares [{string.Join(", ", declared)}].");
    }

    private static string[] Advertised(string constant)
    {
        var text = File.ReadAllText(RepoTree.RequireFile(AspireFile));
        var match = Constant.Matches(text).FirstOrDefault(item => item.Groups["id"].Value == constant)
            ?? throw new InvalidOperationException($"{AspireFile} has no {constant} constant.");
        return match.Groups["value"].Value.Split(',').Order(StringComparer.Ordinal).ToArray();
    }

    private static string[] Declared(string kind)
    {
        var files = RepoTree.Files("src", "*.cs")
            .Where(file => !RepoTree.Relative(file).StartsWith("src/Bifrost.Benchmarks/", StringComparison.Ordinal))
            .ToList();
        var constants = new Dictionary<string, string>(StringComparer.Ordinal);
        var names = new List<string>();
        foreach (var file in files)
        {
            var text = File.ReadAllText(file);
            foreach (Match match in Constant.Matches(text))
            {
                constants.TryAdd(match.Groups["id"].Value, match.Groups["value"].Value);
            }
        }

        foreach (var file in files)
        {
            var text = File.ReadAllText(file);
            foreach (Match match in Declaration.Matches(text))
            {
                if (match.Groups["kind"].Value != kind)
                {
                    continue;
                }

                var raw = match.Groups["name"].Value;
                var key = raw.Contains('.') ? raw[(raw.LastIndexOf('.') + 1)..] : raw;
                var local = Constant.Matches(text).FirstOrDefault(item => item.Groups["id"].Value == key);
                names.Add(raw.StartsWith('"') ? raw.Trim('"')
                    : local is not null ? local.Groups["value"].Value
                    : constants.TryGetValue(key, out var value) ? value
                    : throw new InvalidOperationException($"{RepoTree.Relative(file)} declares a {kind} named by unresolved '{raw}'."));
            }
        }

        return names.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
    }
}
