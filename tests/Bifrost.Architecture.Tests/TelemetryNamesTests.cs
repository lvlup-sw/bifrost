// =============================================================================
// <copyright file="TelemetryNamesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Keeps the published telemetry names (core <c>BifrostTelemetry</c>, compiled from one shared list that the Aspire
/// integration also compiles) equal to the meters and activity sources the product code creates, so a host never subscribes
/// to a name nothing emits and never misses one that is emitted.
/// </summary>
public sealed class TelemetryNamesTests
{
    private const string NamesFile = "src/Shared/Telemetry/BifrostTelemetryNames.cs";

    private const string AspireFile = "src/Bifrost.Aspire/BifrostAspireExtensions.cs";

    private static readonly Regex Declaration = new(
        @"\b(?:(?<kind>Meter|ActivitySource)\s+\w+\s*=\s*new|new\s+(?<kind>Meter|ActivitySource))\s*\(\s*(?<name>""[^""]+""|[A-Za-z_][\w.]*)",
        RegexOptions.CultureInvariant);

    private static readonly Regex Constant = new(
        @"const\s+string\s+(?<id>\w+)\s*=\s*""(?<value>[^""]+)""",
        RegexOptions.CultureInvariant);

    /// <summary>Direct and process-owned declarations both contribute to the published inventory.</summary>
    [Test]
    [Arguments("Meter M = new(\"Bifrost.Direct\");", "Meter", "\"Bifrost.Direct\"")]
    [Arguments("var trace = ProcessLifetime.Own(new ActivitySource(Names.Trace));", "ActivitySource", "Names.Trace")]
    [Arguments("Meter M = ProcessLifetime.Own(new Meter(Name, version)).Value;", "Meter", "Name")]
    public async Task DeclarationsIncludeExplicitAndTargetTypedConstruction(string source, string kind, string name)
    {
        var match = Declaration.Matches(source).Single();
        await Assert.That(match.Groups["kind"].Value).IsEqualTo(kind);
        await Assert.That(match.Groups["name"].Value).IsEqualTo(name);
    }

    /// <summary>Verifies the published meters match the meters created under src.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PublishedMeterListMatchesDeclaredMeters()
    {
        var declared = Declared("Meter");
        var published = Published("Meters");
        await Assert.That(published).IsEquivalentTo(declared)
            .Because($"BifrostTelemetry lists [{string.Join(", ", published)}] but src declares [{string.Join(", ", declared)}].");
    }

    /// <summary>Verifies the published activity sources match the sources created under src.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PublishedActivitySourceListMatchesDeclaredSources()
    {
        var declared = Declared("ActivitySource");
        var published = Published("ActivitySources");
        await Assert.That(published).IsEquivalentTo(declared)
            .Because($"BifrostTelemetry lists [{string.Join(", ", published)}] but src declares [{string.Join(", ", declared)}].");
    }

    /// <summary>Verifies the Aspire integration builds its lists from the shared names rather than its own literals.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AspireListsAreTheSharedNames()
    {
        var text = File.ReadAllText(RepoTree.RequireFile(AspireFile));
        await Assert.That(text).Contains("MeterNames = Bifrost.Diagnostics.BifrostTelemetryNames.Meters;");
        await Assert.That(text).Contains("ActivitySourceNames = Bifrost.Diagnostics.BifrostTelemetryNames.ActivitySources;");
    }

    private static string[] Published(string constant)
    {
        var text = File.ReadAllText(RepoTree.RequireFile(NamesFile));
        var match = Constant.Matches(text).FirstOrDefault(item => item.Groups["id"].Value == constant)
            ?? throw new InvalidOperationException($"{NamesFile} has no {constant} constant.");
        return match.Groups["value"].Value.Split(',').Order(StringComparer.Ordinal).ToArray();
    }

    private static string[] Declared(string kind)
    {
        var files = RepoTree.Files("src", "*.cs");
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
            ProcessFile(kind, constants, names, file);
        }

        return names.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();

        static void ProcessFile(string kind, Dictionary<string, string> constants, List<string> names, string file)
        {
            var text = File.ReadAllText(file);
            foreach (Match match in Declaration.Matches(text))
            {
                ProcessMatch(kind, constants, names, file, text, match);
            }

            static void ProcessMatch(
                string kind,
                Dictionary<string, string> constants,
                List<string> names,
                string file,
                string text,
                Match match)
            {
                if (match.Groups["kind"].Value != kind)
                {
                    return;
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
    }
}
