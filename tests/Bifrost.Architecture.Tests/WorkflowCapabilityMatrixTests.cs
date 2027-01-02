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

    private static readonly Regex NextTypeDeclPattern = new(
        @"\b(?:class|record|struct)\s+(?<name>[A-Za-z_][A-Za-z0-9_]*)\b",
        RegexOptions.CultureInvariant);

    private static readonly Regex TestTypeDeclPattern = new(
        @"\b(?:class|record|struct)\s+(?<name>[A-Za-z_][A-Za-z0-9_]*)\b",
        RegexOptions.CultureInvariant);

    /// <summary>Every declared provider capability and workflow verb binds to a real test class and dual-host verbs stay symmetric.</summary>
    [Test]
    public async Task AllDeclaredProviderCapabilities_BindToRealTestClasses()
    {
        var declarations = DiscoverDeclarations(RepoTree.Files("src", "*.cs"));
        var testTypes = DiscoverDeclaredTestTypes(RepoTree.Files("tests", "*.cs"));
        var problems = ValidateBindings(declarations, testTypes);

        await Assert.That(declarations.Count).IsGreaterThanOrEqualTo(16)
            .Because("the repository declares BFI010 provider capability and dual-host workflow verb bindings");
        await Assert.That(problems).IsEmpty().Because(string.Join("\n", problems));
    }

    /// <summary>Broken control: an unresolved test binding, same-type duplicate capability, or asymmetric single-host workflow verb fails the matrix check.</summary>
    [Test]
    public async Task UnresolvedDuplicateOrAsymmetricWorkflowVerbBinding_FailsMatrixCheck()
    {
        var testTypes = DiscoverDeclaredTestTypes(RepoTree.Files("tests", "*.cs"));
        var broken = new[]
        {
            new CapabilityDeclaration("src/Fake.cs", "FakeProvider", "ProviderCapability", "fake-cap", "Bifrost.Tests.NonExistentCapabilityTests"),
            new CapabilityDeclaration("src/FakeA.cs", "DupProvider", "ProviderCapability", "dup-cap", "Bifrost.Server.Tests.BifrostServerTests"),
            new CapabilityDeclaration("src/FakeB.cs", "DupProvider", "ProviderCapability", "dup-cap", "Bifrost.Server.Tests.BifrostServerTests"),
            new CapabilityDeclaration("src/Bifrost.Durable/Workflow/Coordinator/DurableCoordinator.cs", "DurableCoordinator", "WorkflowVerb", "start", "Bifrost.Durable.Tests.WorkflowCoordinatorTests"),
            new CapabilityDeclaration("src/Bifrost.Durable/Workflow/Coordinator/DurableCoordinator.cs", "DurableCoordinator", "WorkflowVerb", "durable-only-verb", "Bifrost.Durable.Tests.WorkflowCoordinatorTests"),
            new CapabilityDeclaration("src/Bifrost.Server/Runtime/ServerWorkflowRuntime.cs", "ServerWorkflowRuntime", "WorkflowVerb", "start", "Bifrost.Server.Tests.BifrostServerTests"),
        };

        var problems = ValidateBindings(broken, testTypes);

        await Assert.That(problems).HasCount().EqualTo(3);
        await Assert.That(problems.Any(p => p.Contains("NonExistentCapabilityTests", StringComparison.Ordinal))).IsTrue();
        await Assert.That(problems.Any(p => p.Contains("duplicate", StringComparison.OrdinalIgnoreCase))).IsTrue();
        await Assert.That(problems.Any(p => p.Contains("durable-only-verb", StringComparison.Ordinal))).IsTrue();
    }

    private static List<CapabilityDeclaration> DiscoverDeclarations(IEnumerable<string> sourceFiles)
    {
        var list = new List<CapabilityDeclaration>();
        foreach (var file in sourceFiles)
        {
            DiscoverFileDeclarations(file, list);
        }

        return list;
    }

    private static void DiscoverFileDeclarations(string file, List<CapabilityDeclaration> list)
    {
        var text = File.ReadAllText(file);
        var relative = RepoTree.Relative(file);
        foreach (Match match in CapabilityAttributePattern.Matches(text))
        {
            var declaringType = ExtractDeclaringType(text, match.Index + match.Length);
            list.Add(new CapabilityDeclaration(
                relative,
                declaringType,
                match.Groups["kind"].Value,
                match.Groups["name"].Value,
                match.Groups["binding"].Value));
        }
    }

    private static string ExtractDeclaringType(string text, int startIndex)
    {
        var match = NextTypeDeclPattern.Match(text, startIndex);
        return match.Success ? match.Groups["name"].Value : "<unknown>";
    }

    private static HashSet<string> DiscoverDeclaredTestTypes(IEnumerable<string> testFiles)
    {
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (var file in testFiles)
        {
            CollectTestTypesInFile(file, set);
        }

        return set;
    }

    private static void CollectTestTypesInFile(string file, HashSet<string> set)
    {
        var text = File.ReadAllText(file);
        var nsMatch = Regex.Match(text, @"\bnamespace\s+(?<ns>[A-Za-z0-9_.]+)\s*[;{]", RegexOptions.CultureInvariant);
        var ns = nsMatch.Success ? nsMatch.Groups["ns"].Value : string.Empty;
        foreach (Match typeMatch in TestTypeDeclPattern.Matches(text))
        {
            var simple = typeMatch.Groups["name"].Value;
            set.Add(simple);
            if (ns.Length > 0)
            {
                set.Add(ns + "." + simple);
            }
        }
    }

    private static List<string> ValidateBindings(
        IReadOnlyList<CapabilityDeclaration> declarations,
        IReadOnlySet<string> testTypes)
    {
        var problems = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var durableVerbs = new HashSet<string>(StringComparer.Ordinal);
        var serverVerbs = new HashSet<string>(StringComparer.Ordinal);

        foreach (var decl in declarations)
        {
            var key = decl.DeclaringType + ":" + decl.Kind + ":" + decl.Name;
            if (!seen.Add(key))
            {
                problems.Add($"{decl.File}: duplicate capability key '{key}'");
            }

            if (!testTypes.Contains(decl.TestBinding))
            {
                problems.Add($"{decl.File}: capability '{decl.Name}' references unknown TestBinding '{decl.TestBinding}'");
            }

            RecordHostVerb(decl, durableVerbs, serverVerbs);
        }

        CollectVerbParityProblems(durableVerbs, serverVerbs, problems);
        return problems;
    }

    private static void RecordHostVerb(
        CapabilityDeclaration decl,
        HashSet<string> durableVerbs,
        HashSet<string> serverVerbs)
    {
        if (decl.Kind != "WorkflowVerb")
        {
            return;
        }

        if (decl.File.StartsWith("src/Bifrost.Durable/", StringComparison.Ordinal))
        {
            durableVerbs.Add(decl.Name);
            return;
        }

        if (decl.File.StartsWith("src/Bifrost.Server/", StringComparison.Ordinal))
        {
            serverVerbs.Add(decl.Name);
        }
    }

    private static void CollectVerbParityProblems(
        HashSet<string> durableVerbs,
        HashSet<string> serverVerbs,
        List<string> problems)
    {
        if (durableVerbs.Count == 0 && serverVerbs.Count == 0)
        {
            return;
        }

        foreach (var missingInServer in durableVerbs.Except(serverVerbs, StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            problems.Add($"Dual-host WorkflowVerb parity: '{missingInServer}' is declared in Bifrost.Durable but missing in Bifrost.Server.");
        }

        foreach (var missingInDurable in serverVerbs.Except(durableVerbs, StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            problems.Add($"Dual-host WorkflowVerb parity: '{missingInDurable}' is declared in Bifrost.Server but missing in Bifrost.Durable.");
        }
    }

    private sealed record CapabilityDeclaration(string File, string DeclaringType, string Kind, string Name, string TestBinding);
}
