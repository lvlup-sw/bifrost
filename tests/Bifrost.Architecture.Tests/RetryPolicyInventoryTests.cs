// =============================================================================
// <copyright file="RetryPolicyInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Pins the exact set of <c>[RetryPolicy]</c> types (U-21, BFI026). The marker turns the retry check off for a whole
/// type, so a new driver changes this list in the same review and a domain type cannot exempt its own loop.
/// </summary>
public sealed class RetryPolicyInventoryTests
{
    private static readonly string[] Roots =
        ["src/", "samples/", "eng/", "scripts/", "verification/", "benchmarks/", "templates/", "tests/"];

    /// <summary>A preprocessor line. Without these lines the parser reads each branch of a condition as code.</summary>
    private static readonly Regex Directive = new(@"^[ \t]*#.*$", RegexOptions.CultureInvariant | RegexOptions.Multiline);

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
    [Arguments("[ResourcePrimitive] [RetryPolicy]\ninternal struct Rogue { }", "Rogue")]
    [Arguments("[ResourcePrimitive,\n    RetryPolicy]\ninternal struct Rogue { }", "Rogue")]
    [Arguments("[\n    RetryPolicy\n]\ninternal struct Rogue { }", "Rogue")]
    [Arguments("public sealed class Outer { [RetryPolicy] private struct Rogue { } }", "Rogue")]
    [Arguments("#if NET11_0_OR_GREATER\n[RetryPolicy]\n#endif\ninternal struct Rogue { }", "Rogue")]
    [Arguments("using Driver = Bifrost.Conventions.RetryPolicyAttribute;\n[Driver] class Rogue { }", "the alias Driver")]
    [Arguments("global using Driver = global::Bifrost.Conventions.RetryPolicyAttribute;", "the alias Driver")]
    public async Task BrokenControls_AnUndeclaredMarkerIsFound(string source, string expected)
    {
        await Assert.That(MarkedMembers(source).ToArray()).IsEquivalentTo([expected]);
    }

    /// <summary>The marker in a comment, a string or another name marks nothing.</summary>
    [Test]
    [Arguments("// [RetryPolicy]\ninternal struct Plain { }")]
    [Arguments("internal static class Plain { private const string Text = \"[RetryPolicy]\"; }")]
    [Arguments("using Settings = Fixture.RetryPolicyOptions;\n[RetryPolicyOptions] internal struct Plain { }")]
    public async Task TextThatIsNotTheMarkerIsNotFound(string source)
    {
        await Assert.That(MarkedMembers(source)).IsEmpty();
    }

    /// <summary>A Using item of a project file can declare the same alias without a line of C#.</summary>
    [Test]
    public async Task NoProjectFileNamesTheMarker()
    {
        var named = RepoTree.TrackedFiles
            .Where(static path => Path.GetExtension(path) is ".csproj" or ".props" or ".targets" or ".in")
            .Where(static path => File.ReadAllText(RepoTree.Absolute(path)).Contains("RetryPolicy", StringComparison.Ordinal))
            .ToArray();

        await Assert.That(named).IsEmpty().Because(string.Join("\n", named));
    }

    private static IEnumerable<string> MarkedMembers(string source)
    {
        if (!source.Contains("RetryPolicy", StringComparison.Ordinal))
        {
            return [];
        }

        var root = CSharpSyntaxTree.ParseText(Directive.Replace(source, string.Empty)).GetCompilationUnitRoot();
        var aliases = root.DescendantNodes().OfType<UsingDirectiveSyntax>()
            .Where(static directive => directive.Alias is not null && NamesMarker(directive.NamespaceOrType))
            .Select(static directive => "the alias " + directive.Alias!.Name.Identifier.ValueText);
        var members = root.DescendantNodes().OfType<AttributeSyntax>()
            .Where(static attribute => NamesMarker(attribute.Name))
            .Select(static attribute => attribute.Parent?.Parent is BaseTypeDeclarationSyntax type
                ? type.Identifier.ValueText
                : "a member that is not a type");
        return aliases.Concat(members);
    }

    private static bool NamesMarker(TypeSyntax name)
    {
        var last = name switch
        {
            QualifiedNameSyntax qualified => qualified.Right,
            AliasQualifiedNameSyntax qualified => qualified.Name,
            _ => name as SimpleNameSyntax,
        };
        return last?.Identifier.ValueText is "RetryPolicy" or "RetryPolicyAttribute";
    }
}
