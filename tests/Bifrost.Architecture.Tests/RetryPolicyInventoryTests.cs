// =============================================================================
// <copyright file="RetryPolicyInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Pins the exact set of <c>[RetryPolicy]</c> types (U-21, BFI026). The marker turns the retry check off for a whole
/// type, so a new driver changes this list in the same review and a domain type cannot exempt its own loop.
/// </summary>
public sealed class RetryPolicyInventoryTests
{
    private static readonly string[] Roots =
        ["src/", "samples/", "eng/", "scripts/", "verification/", "benchmarks/", "templates/", "tests/"];

    private static readonly Regex Marker = new(
        @"^[ \t]*\[(?:[^\]\r\n]*[\s,.:])?RetryPolicy(?:Attribute)?(?:\s*\(\s*\))?\s*(?:,[^\]\r\n]*)?\]",
        RegexOptions.CultureInvariant | RegexOptions.Multiline);

    private static readonly Regex Declaration = new(
        @"\G\s*(?:\[[^\]]*\]\s*)*(?:(?:public|internal|private|protected|file|static|sealed|abstract|readonly|ref|partial|unsafe)\s+)*(?:record\s+struct|record\s+class|struct|class|record)\s+(?<name>\w+)",
        RegexOptions.CultureInvariant);

    /// <summary>
    /// BackoffRetry drives every retry that is not a PostgreSQL transaction, PostgresTransientRetry drives those,
    /// and DeploymentRegistrationRetry owns the startup registration of the handler SDK, which has its own retry on a status code.
    /// </summary>
    private static readonly string[] Drivers =
    [
        "src/Bifrost.Server.Sdk/BifrostHandlerSdkRegistration.cs DeploymentRegistrationRetry",
        "src/Shared/BifrostTransport/BackoffRetry.cs BackoffRetry",
        "src/Shared/Postgres/PostgresTransientRetry.cs PostgresTransientRetry",
    ];

    [Test]
    public async Task OnlyTheDeclaredDriversCarryTheRetryPolicyMarker()
    {
        var marked = RepoTree.TrackedFiles
            .Where(static path => path.EndsWith(".cs", StringComparison.Ordinal) && Roots.Any(root => path.StartsWith(root, StringComparison.Ordinal)))
            .SelectMany(static path => MarkedMembers(File.ReadAllText(RepoTree.Absolute(path))).Select(name => path + " " + name))
            .Order(StringComparer.Ordinal)
            .ToArray();

        await Assert.That(marked).IsEquivalentTo(Drivers).Because(string.Join("\n", marked));
    }

    /// <summary>A method cannot carry the marker, in product code or in the copy that test projects compile.</summary>
    [Test]
    [Arguments("eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs")]
    [Arguments("eng/Bifrost.Analyzers/Markers/TestConventionMarkers.cs")]
    public async Task TheMarkerTargetsOnlyTypes(string path)
    {
        var usage = Regex.Match(
            File.ReadAllText(RepoTree.RequireFile(path)),
            @"\[System\.AttributeUsage\((?<targets>[^\]]*)\)\]\s*internal sealed class RetryPolicyAttribute",
            RegexOptions.CultureInvariant);

        await Assert.That(usage.Success).IsTrue();
        await Assert.That(usage.Groups["targets"].Value)
            .IsEqualTo("System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false");
    }

    /// <summary>Broken controls: each spelling of the marker is found, on a type and on a method.</summary>
    [Test]
    [Arguments("[RetryPolicy]\ninternal struct Rogue { }", "Rogue")]
    [Arguments("[ResourcePrimitive, RetryPolicy]\npublic sealed partial class Rogue { }", "Rogue")]
    [Arguments("    [Bifrost.Conventions.RetryPolicyAttribute()]\n    [MustScopeResource]\n    private readonly struct Rogue { }", "Rogue")]
    [Arguments("[global::Bifrost.Conventions.RetryPolicy]\nprivate async Task RunAsync() { }", "a member that is not a type")]
    public async Task BrokenControls_AnUndeclaredMarkerIsFound(string source, string expected)
    {
        await Assert.That(MarkedMembers(source).ToArray()).IsEquivalentTo([expected]);
    }

    private static IEnumerable<string> MarkedMembers(string source)
    {
        var code = SourceText.StripCSharpCommentsAndStrings(source);
        foreach (Match marker in Marker.Matches(code))
        {
            var declaration = Declaration.Match(code, marker.Index + marker.Length);
            yield return declaration.Success ? declaration.Groups["name"].Value : "a member that is not a type";
        }
    }
}
