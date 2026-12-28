// =============================================================================
// <copyright file="WorkflowCapabilityMatrixTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Layer 5 capability matrix verification paired with <c>BFI010</c>: verifies that every
/// <c>[ProviderCapability]</c> and <c>[WorkflowVerb]</c> declaration in <c>src/</c> binds to
/// an existing test class in <c>tests/</c> with no duplicate capability keys.
/// </summary>
public sealed class WorkflowCapabilityMatrixTests
{
    private static readonly Regex CapabilityAttributePattern = new(
        @"\[(?:Bifrost\.Conventions\.)?(?<kind>ProviderCapability|WorkflowVerb)\(\s*""(?<name>[^""]+)""[^]]*TestBinding\s*=\s*""(?<binding>[^""]+)""[^]]*\)\]",
        RegexOptions.CultureInvariant | RegexOptions.Singleline);

    private static readonly Regex TestTypeDeclPattern = new(
        @"\b(?:class|record|struct)\s+(?<name>[A-Za-z_][A-Za-z0-9_]*)\b",
        RegexOptions.CultureInvariant);

    /// <summary>Every declared provider capability and workflow verb binds to a real test class.</summary>
    [Test]
    public async Task AllDeclaredProviderCapabilities_BindToRealTestClasses()
    {
        var declarations = DiscoverDeclarations(RepoTree.Files("src", "*.cs"));
        var testTypes = DiscoverDeclaredTestTypes(RepoTree.Files("tests", "*.cs"));
        var problems = ValidateBindings(declarations, testTypes);

        await Assert.That(declarations.Count).IsGreaterThanOrEqualTo(6)
            .Because("the repository declares BFI010 provider capability and workflow verb bindings");
        await Assert.That(problems).IsEmpty().Because(string.Join("\n", problems));
    }

    /// <summary>Broken control: an unresolved test binding or duplicate capability fails the matrix check.</summary>
    [Test]
    public async Task UnresolvedOrDuplicateCapabilityBinding_FailsMatrixCheck()
    {
        var testTypes = DiscoverDeclaredTestTypes(RepoTree.Files("tests", "*.cs"));
        var broken = new[]
        {
            new CapabilityDeclaration("src/Fake.cs", "ProviderCapability", "fake-cap", "Bifrost.Tests.NonExistentCapabilityTests"),
            new CapabilityDeclaration("src/FakeA.cs", "ProviderCapability", "dup-cap", "Bifrost.Server.Tests.BifrostServerTests"),
            new CapabilityDeclaration("src/FakeB.cs", "ProviderCapability", "dup-cap", "Bifrost.Server.Tests.BifrostServerTests"),
        };

        var problems = ValidateBindings(broken, testTypes);

        await Assert.That(problems).HasCount().EqualTo(2);
        await Assert.That(problems.Any(p => p.Contains("NonExistentCapabilityTests", StringComparison.Ordinal))).IsTrue();
        await Assert.That(problems.Any(p => p.Contains("duplicate", StringComparison.OrdinalIgnoreCase))).IsTrue();
    }

    private static List<CapabilityDeclaration> DiscoverDeclarations(IEnumerable<string> sourceFiles)
    {
        var list = new List<CapabilityDeclaration>();
        foreach (var file in sourceFiles)
        {
            var text = File.ReadAllText(file);
            foreach (Match match in CapabilityAttributePattern.Matches(text))
            {
                list.Add(new CapabilityDeclaration(
                    RepoTree.Relative(file),
                    match.Groups["kind"].Value,
                    match.Groups["name"].Value,
                    match.Groups["binding"].Value));
            }
        }

        return list;
    }

    private static HashSet<string> DiscoverDeclaredTestTypes(IEnumerable<string> testFiles)
    {
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (var file in testFiles)
        {
            var text = File.ReadAllText(file);
            var nsMatch = Regex.Match(text, @"\bnamespace\s+(?<ns>[A-Za-z0-9_.]+)\s*[;{]", RegexOptions.CultureInvariant);
            var ns = nsMatch.Success ? nsMatch.Groups["ns"].Value : string.Empty;
            foreach (Match typeMatch in TestTypeDeclPattern.Matches(text))
            {
                var simple = typeMatch.Groups["name"].Value;
                set.Add(simple);
                if (!(ns.Length > 0))
                {
                    continue;
                }

                set.Add(ns + "." + simple);
            }
        }

        return set;
    }

    private static List<string> ValidateBindings(
        IReadOnlyList<CapabilityDeclaration> declarations,
        IReadOnlySet<string> testTypes)
    {
        var problems = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var decl in declarations)
        {
            var key = decl.Kind + ":" + decl.Name;
            if (!seen.Add(key))
            {
                problems.Add($"{decl.File}: duplicate capability key '{key}'");
            }

            if (!testTypes.Contains(decl.TestBinding))
            {
                problems.Add($"{decl.File}: capability '{decl.Name}' references unknown TestBinding '{decl.TestBinding}'");
            }
        }

        return problems;
    }

    private sealed record CapabilityDeclaration(string File, string Kind, string Name, string TestBinding);
}
