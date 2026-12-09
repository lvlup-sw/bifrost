// =============================================================================
// <copyright file="ReleaseContractTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Keeps <c>eng/release/contract.json</c> the single home of the values the release control
/// (lvlup-sw/.github) and this repository must agree on (bifrost#434 faults 10 and 11). The publish
/// workflows, the roster and the release tool must agree with it, and no release value may come back
/// as a literal in the release tool.
/// </summary>
public sealed class ReleaseContractTests
{
    private const string ContractFile = "eng/release/contract.json";
    private const string RosterFile = "eng/release/roster.json";
    private const string ReleaseTool = "eng/Bifrost.Release";

    // Inputs the workflows accept for their own use, not passed by the control's handoff.
    private static readonly string[] WorkflowOnlyInputs = ["operation"];

    private static readonly Regex InputKey = new(@"^      (?<key>[a-z_][a-z0-9_]*):\s*$", RegexOptions.CultureInvariant);

    /// <summary>Verifies each profile's publish workflow accepts exactly the inputs the control dispatches.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PublishWorkflowsAcceptTheContractDispatchInputs()
    {
        using var contract = Read(ContractFile);
        var expected = contract.RootElement.GetProperty("dispatch_inputs").EnumerateArray().Select(e => e.GetString()!)
            .Concat(WorkflowOnlyInputs).Order(StringComparer.Ordinal).ToArray();
        foreach (var profile in contract.RootElement.GetProperty("profiles").EnumerateObject())
        {
            var workflow = ".github/workflows/" + profile.Value.GetProperty("workflow").GetString();
            var path = RepoTree.Absolute(workflow);
            await Assert.That(File.Exists(path)).IsTrue().Because($"Profile {profile.Name} names {workflow}, which does not exist.");
            var inputs = DispatchInputs(File.ReadAllLines(path));
            await Assert.That(inputs).IsEquivalentTo(expected)
                .Because($"{workflow} accepts [{string.Join(", ", inputs)}] but the contract dispatches [{string.Join(", ", expected)}].");
        }
    }

    /// <summary>Verifies the roster releases exactly the contract's profiles.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task RosterProfilesMatchTheContract()
    {
        using var contract = Read(ContractFile);
        using var roster = Read(RosterFile);
        var profiles = contract.RootElement.GetProperty("profiles").EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal).ToArray();
        var rostered = roster.RootElement.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal).ToArray();
        await Assert.That(rostered).IsEquivalentTo(profiles)
            .Because($"The roster releases [{string.Join(", ", rostered)}] but the contract names [{string.Join(", ", profiles)}].");
    }

    /// <summary>
    /// Verifies every released NuGet id carries the reserved <c>LevelUp.Bifrost</c> prefix, which the
    /// nuget.org Trusted Publishing policy glob covers, so a new package can never fall outside it.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EveryNugetIdIsUnderTheTrustedPublishingPrefix()
    {
        using var roster = Read(RosterFile);
        var outside = roster.RootElement.EnumerateObject()
            .SelectMany(profile => profile.Value.EnumerateArray())
            .Where(row => row.GetProperty("kind").GetString() is "nuget" or "symbols")
            .Select(row => row.GetProperty("id").GetString()!)
            .Where(id => !id.StartsWith("LevelUp.Bifrost", StringComparison.Ordinal))
            .Distinct(StringComparer.Ordinal).ToArray();
        await Assert.That(outside).IsEmpty()
            .Because($"These ids fall outside the LevelUp.Bifrost* publishing policy: {string.Join(", ", outside)}.");
    }

    /// <summary>Verifies the release tool takes every contract value from the contract, never a literal.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ReleaseToolHasNoContractLiterals()
    {
        using var contract = Read(ContractFile);
        var root = contract.RootElement;
        var buildkite = root.GetProperty("buildkite");
        string[] values =
        [
            root.GetProperty("repository").GetString()!,
            root.GetProperty("repository_id").GetInt64().ToString(System.Globalization.CultureInfo.InvariantCulture),
            buildkite.GetProperty("pipeline_slug").GetString()!,
            .. buildkite.GetProperty("step_keys").EnumerateObject().Select(p => p.Value.GetString()!),
            .. root.GetProperty("artifacts").EnumerateObject().Select(p => p.Value.GetString()!),
            .. root.GetProperty("schemas").EnumerateObject().Select(p => p.Value.GetString()!),
            .. root.GetProperty("profiles").EnumerateObject().Select(p => p.Value.GetProperty("workflow").GetString()!),
        ];
        var hits = Directory.EnumerateFiles(RepoTree.Absolute(ReleaseTool), "*.cs", SearchOption.TopDirectoryOnly)
            .Where(file => Path.GetFileName(file) != "ReleaseContract.cs")
            .SelectMany(file => File.ReadAllLines(file).Select((line, index) => (file, line, index)))
            .Where(hit => !hit.line.TrimStart().StartsWith("//", StringComparison.Ordinal))
            .SelectMany(hit => values.Where(value => hit.line.Contains('"' + value + '"', StringComparison.Ordinal))
                .Select(value => $"{RepoTree.Relative(hit.file)}:{hit.index + 1} \"{value}\""))
            .ToArray();
        await Assert.That(hits).IsEmpty()
            .Because("Read these from ReleaseContract instead: " + string.Join("; ", hits));
    }

    private static JsonDocument Read(string relativePath) =>
        JsonDocument.Parse(File.ReadAllText(RepoTree.Absolute(relativePath)), new JsonDocumentOptions { AllowDuplicateProperties = false });

    // Reads the keys of on.workflow_dispatch.inputs from a workflow laid out with two-space indentation.
    private static string[] DispatchInputs(string[] lines)
    {
        var start = Array.FindIndex(lines, line => line == "  workflow_dispatch:");
        if (start < 0 || start + 1 >= lines.Length || lines[start + 1] != "    inputs:")
        {
            return [];
        }

        var keys = new List<string>();
        for (var i = start + 2; i < lines.Length; i++)
        {
            var line = lines[i];
            if (line.Length > 0 && !line.StartsWith("     ", StringComparison.Ordinal))
            {
                break;
            }

            var match = InputKey.Match(line);
            if (match.Success)
            {
                keys.Add(match.Groups["key"].Value);
            }
        }

        return [.. keys.Order(StringComparer.Ordinal)];
    }
}
