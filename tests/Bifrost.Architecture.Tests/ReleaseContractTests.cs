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

    /// <summary>
    /// Verifies the changelog of the unreleased version has a <c>Breaking:</c> entry for the runs of 4.1.0 that live in
    /// documents, and names each member that the stack removed (task 5.14).
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TheChangelogHasABreakingEntryForDocumentRunsAndEachRemovedMember()
    {
        string text = File.ReadAllText(RepoTree.RequireFile("CHANGELOG.md"));
        int promotedStart = text.IndexOf("\n## [4.2.0", StringComparison.Ordinal);
        string targetSection;
        if (promotedStart >= 0)
        {
            ProcessText(text, ref promotedStart, out targetSection);
        }
        else
        {
            int start = text.IndexOf("## [Unreleased]", StringComparison.Ordinal);
            int end = text.IndexOf("\n## [", start + 1, StringComparison.Ordinal);
            targetSection = end >= 0 ? text[start..end] : text[start..];
        }

        await Assert.That(targetSection).Contains("**Breaking: runs of 4.1.0 that live in Marten documents do not continue.**");
        await Assert.That(targetSection).Contains("**Breaking: one database cannot serve 4.1.0 and 4.2.0 hosts.**");
        string[] removed =
        [
            "AppendKernelHistoryInTxAsync",
            "RecordKernelWaitHistoryAsync",
            "RecordKernelTerminalEmittedAsync",
            "HasKernelHistoryEntriesAsync",
            "ReadKernelHistoryEntriesAsync",
            "KernelWaitHost.RecordHistory",
            "ExplicitUseWorkflowKernel",
            "ExplicitKernelEnabled",
        ];
        foreach (string member in removed)
        {
            await Assert.That(targetSection).Contains(member).Because($"The removed member {member} is not named in the changelog.");
        }

        static void ProcessText(string text, ref int promotedStart, out string targetSection)
        {
            promotedStart++;
            int cursor = promotedStart + 1;
            int promotedEnd = -1;
            while (true)
            {
                int nextHeading = text.IndexOf("\n## [", cursor, StringComparison.Ordinal);
                if (nextHeading < 0 || !text.AsSpan(nextHeading).StartsWith("\n## [4.2.0", StringComparison.Ordinal))
                {
                    promotedEnd = nextHeading;
                    break;
                }

                cursor = nextHeading + 1;
            }

            targetSection = promotedEnd >= 0 ? text[promotedStart..promotedEnd] : text[promotedStart..];
        }
    }

    /// <summary>Verifies the consumer notice tells consumers to finish or cancel the document runs on 4.1.0 first.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TheConsumerNoticeSaysToFinishOrCancelDocumentRunsOn410First()
    {
        string notice = File.ReadAllText(RepoTree.RequireFile("docs/handoffs/2026-12-19-portable-workflows-consumer-upgrade.md"));
        int first = notice.IndexOf("Finish or cancel every workflow run that lives in the Marten document tables of 4.1.0", StringComparison.Ordinal);
        await Assert.That(first).IsGreaterThan(-1);
        await Assert.That(first).IsLessThan(notice.IndexOf("## What breaks", StringComparison.Ordinal)).Because("The instruction must come before the list of changes.");
    }

    /// <summary>Verifies the runbook has the four cutover steps in order: stop, back up, migrate, start.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TheRunbookHasTheFourCutoverSteps()
    {
        string[] lines = File.ReadAllLines(RepoTree.RequireFile("docs/operations/service-release.md"));
        int heading = Array.IndexOf(lines, "## Cut over from 4.1.0 to 4.2.0");
        await Assert.That(heading).IsGreaterThan(-1);
        string[] steps = [.. lines.Skip(heading + 1).TakeWhile(static line => !line.StartsWith("## ", StringComparison.Ordinal)).Where(static line => char.IsDigit(line.FirstOrDefault()))];
        await Assert.That(steps.Length).IsEqualTo(4);
        string[] words = ["1. Stop every 4.1.0 host.", "2. Take a verified backup.", "3. Run the migration", "4. Start the 4.2.0 hosts."];
        for (int index = 0; index < 4; index++)
        {
            await Assert.That(steps[index]).StartsWith(words[index]);
        }
    }

    /// <summary>
    /// Verifies the alert rules: the seven faults of the plan, each with a threshold, a meaning and a first step, a query
    /// that reads the workflow tables or an instrument that the product emits. The runtime tests raise each rule.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EachPortableAlertRuleIsCompleteAndReadsASignalThatExists()
    {
        using var document = Read("docs/operations/portable-alerts.json");
        var rules = document.RootElement.GetProperty("rules").EnumerateArray().ToArray();
        string[] expected = ["WorkflowQueueAge", "OverdueTimers", "MissingPrograms", "OpenReviews", "RelayLag", "StaleResults", "ProgramCacheEvictions"];
        await Assert.That(rules.Select(static rule => rule.GetProperty("name").GetString()!).ToArray()).IsEquivalentTo(expected);
        string source = string.Join('\n', RepoTree.Files("src", "*.cs").Select(File.ReadAllText));
        foreach (var rule in rules)
        {
            string name = rule.GetProperty("name").GetString()!;
            foreach (string field in new[] { "id", "kind", "fires", "unit", "severity", "meaning", "firstStep" })
            {
                await Assert.That(string.IsNullOrWhiteSpace(rule.GetProperty(field).GetString())).IsFalse().Because($"{name} has no {field}.");
            }

            await Assert.That(rule.GetProperty("threshold").GetDouble()).IsGreaterThanOrEqualTo(0);
            if (rule.GetProperty("kind").GetString() == "sql")
            {
                string query = rule.GetProperty("query").GetString()!;
                await Assert.That(query).Contains("bifrost_server.");
                await Assert.That(query.Contains("clock_timestamp()", StringComparison.Ordinal) || !query.Contains("now()", StringComparison.Ordinal)).IsTrue().Because($"{name} reads a clock other than the database clock.");
            }
            else
            {
                await Assert.That(source).Contains('"' + rule.GetProperty("instrument").GetString() + '"').Because($"{name} reads an instrument that no code emits.");
            }
        }
    }

    /// <summary>Verifies the benchmark harness serves the six portable arms: the driver, the worker script and the orchestrator name them.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TheBenchmarkHarnessHasThePortableArms()
    {
        string bench = File.ReadAllText(RepoTree.RequireFile("benchmarks/engines/postgres-dispatch/BifrostServerBench/PortableArms.cs"));
        string compare = File.ReadAllText(RepoTree.RequireFile("benchmarks/engines/postgres-dispatch/compare.py"));
        RepoTree.RequireFile("benchmarks/engines/postgres-dispatch/BifrostServerBench/portable-arms.mjs");
        foreach (string arm in new[] { "portable", "approval", "signal", "crosspool", "tsworker", "mtls" })
        {
            await Assert.That(bench).Contains($"\"{arm}\"");
            await Assert.That(compare).Contains($"\"{arm}\"");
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

    /// <summary>
    /// The product pack must build and check the SDK offline while certification admits only NuGet archives.
    /// The publish path must retain the environment, identity and npm version needed for trusted publishing.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ProductPackChecksTheSdkOfflineAndPublishesOnlyCertifiedArchives()
    {
        using var roster = Read(RosterFile);
        var product = roster.RootElement.GetProperty("product").EnumerateArray()
            .Select(row => (Id: row.GetProperty("id").GetString()!, Kind: row.GetProperty("kind").GetString()!)).ToArray();
        var workflow = File.ReadAllText(RepoTree.RequireFile(".github/workflows/publish.yml"));
        var publishAction = File.ReadAllText(RepoTree.RequireFile(".github/actions/release-publish/action.yml"));
        var pack = File.ReadAllText(RepoTree.RequireFile("eng/release/pack.sh"));
        var publishJob = workflow[workflow.IndexOf("\n  publish:", StringComparison.Ordinal)..workflow.IndexOf("\n  release:", StringComparison.Ordinal)];

        await Assert.That(product.Where(p => p.Kind is not ("nuget" or "symbols")).ToArray()).IsEmpty()
            .Because("the release controller admits only NuGet packages and symbols for the product");
        await Assert.That(pack).Contains("pack-sdk.mjs \"$version\" \"$scratch\"").Because("pack.sh packs the SDK at the product version");
        await Assert.That(pack).Contains("verify-sdk \"$tag\"").Because("the staged SDK must match the product tag and the contracts of this tree");
        await Assert.That(publishJob).Contains("id-token: write").Because("npm trusted publishing exchanges the workflow identity token");
        await Assert.That(publishJob).Contains("environment: bifrost-unified-publish").Because("the publisher is bound to the protected environment");
        await Assert.That(publishAction).Contains("node-version: '24'").Because("the publish step needs the npm of Node 24");
        await Assert.That(publishAction).Contains("11.5.1").Because("npm before 11.5.1 cannot publish with trusted publishing");
        await Assert.That(publishAction).Contains("-- publish \"$PROFILE\" certified").Because("the Release tool publishes every npm row of the roster with provenance");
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
