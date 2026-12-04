// =============================================================================
// <copyright file="DesignUnitLifecycleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Nodes;
using Strategos.Contracts.Generated;

namespace Strategos.Contracts.Tests.Design;

/// <summary>
/// The lifecycle table of a design unit, published as data. Its one source is
/// <c>Design/design-unit-lifecycle.json</c>: <c>emit-zod.mjs</c> emits the
/// <c>DESIGN_UNIT_LIFECYCLE</c> constant from it, and the package build copies
/// it to <c>dist/design-units/lifecycle.json</c>.
/// </summary>
[Property("Category", "Design")]
[NotInParallel("tsp-compile")]
public class DesignUnitLifecycleTests
{
    private static string SourcePath => Path.Combine(
        RepoLayout.ContractsProjectDir, "Design", "design-unit-lifecycle.json");

    /// <summary>
    /// The C# record reads the table and writes it back unchanged, and the
    /// emitted Zod reads the same values. The Node verifier also requires the
    /// exported TypeScript constant to equal the file.
    /// </summary>
    [Test]
    public async Task Table_ReadsTheSameValues_OnTheCSharpAndZodArms()
    {
        await TspToolchain.EnsureRestoredAsync();
        var build = await Cli.RunAsync("npm", "run build:package", RepoLayout.ContractsProjectDir);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);

        var zodOutput = Path.Combine(Directory.CreateTempSubdirectory("design-unit-lifecycle-").FullName, "zod.json");
        try
        {
            var verify = await Cli.RunAsync(
                "node", $"scripts/verify-published-data.mjs --json-out \"{zodOutput}\"", RepoLayout.ContractsProjectDir);
            await Assert.That(verify.ExitCode).IsEqualTo(0).Because(verify.Output);
            await Assert.That(verify.Output).Contains("the exported constants agree");

            var source = await File.ReadAllTextAsync(SourcePath);
            var table = JsonSerializer.Deserialize<DesignUnitLifecycleV1>(source, ContractsJson.Options);
            await Assert.That(table).IsNotNull();
            var written = ContractsJson.Serialize(table);
            await Assert.That(JsonNode.DeepEquals(JsonNode.Parse(source), JsonNode.Parse(written))).IsTrue()
                .Because($"the C# arm changed a value. Expected {source}; got {written}");

            using var zod = JsonDocument.Parse(await File.ReadAllTextAsync(zodOutput));
            var zodTable = zod.RootElement.GetProperty("DesignUnitLifecycle").GetRawText();
            await Assert.That(JsonNode.DeepEquals(JsonNode.Parse(zodTable), JsonNode.Parse(written))).IsTrue()
                .Because($"the Zod and C# arms read different values. Zod {zodTable}; C# {written}");
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(zodOutput)!, recursive: true);
        }
    }

    /// <summary>Each value of <see cref="DesignUnitLifecycleStateV1"/> is one state of the table, and the table has no other.</summary>
    [Test]
    public async Task Table_ListsEachLifecycleState_Once()
    {
        var table = await ReadTableAsync();
        var states = table.States.Select(entry => entry.State).ToArray();

        await Assert.That(states).IsEquivalentTo(Enum.GetValues<DesignUnitLifecycleStateV1>());
        await Assert.That(states.Distinct().Count()).IsEqualTo(states.Length).Because("a state is listed once");
    }

    /// <summary>
    /// The table has exactly one initial state, and each transition without a
    /// <c>from</c> leads into it.
    /// </summary>
    [Test]
    public async Task Table_HasOneInitialState_AndTheFirstTransitionsLeadIntoIt()
    {
        var table = await ReadTableAsync();
        var initial = table.States.Where(entry => entry.Initial).Select(entry => entry.State).ToArray();
        await Assert.That(initial.Length).IsEqualTo(1);

        var first = table.Transitions.Where(transition => transition.From is null).ToArray();
        await Assert.That(first).IsNotEmpty();
        foreach (var transition in first)
        {
            await Assert.That(transition.To).IsEqualTo(initial[0])
                .Because($"a transition with no `from` on {transition.Trigger.EventType} must lead into the initial state");
        }

        await Assert.That(table.States.Single(entry => entry.Initial).Terminal).IsFalse();
    }

    /// <summary>A terminal state has no outgoing transition.</summary>
    [Test]
    public async Task TerminalStates_HaveNoOutgoingTransition()
    {
        var table = await ReadTableAsync();
        var terminal = table.States.Where(entry => entry.Terminal).Select(entry => entry.State).ToHashSet();
        await Assert.That(terminal).IsNotEmpty();

        var outgoing = table.Transitions
            .Where(transition => transition.From is { } from && terminal.Contains(from))
            .Select(transition => $"{transition.From} -> {transition.To} on {transition.Trigger.EventType}")
            .ToArray();
        await Assert.That(outgoing).IsEmpty();
    }

    /// <summary>
    /// Each <c>from</c> and <c>to</c> names a listed state. No transition leads
    /// back to its own state, and no transition is listed twice.
    /// </summary>
    [Test]
    public async Task Transitions_NameListedStates_WithoutSelfOrDuplicateTransitions()
    {
        var table = await ReadTableAsync();
        var listed = table.States.Select(entry => entry.State).ToHashSet();

        foreach (var transition in table.Transitions)
        {
            var name = $"{transition.From?.ToString() ?? "(none)"} -> {transition.To} on {transition.Trigger.EventType}";
            await Assert.That(listed).Contains(transition.To).Because(name);
            if (transition.From is { } from)
            {
                await Assert.That(listed).Contains(from).Because(name);
                await Assert.That(from).IsNotEqualTo(transition.To).Because($"{name} is a self-transition");
            }
        }

        var keys = table.Transitions.Select(transition => (transition.From, transition.To, transition.Trigger.EventType)).ToArray();
        await Assert.That(keys.Distinct().Count()).IsEqualTo(keys.Length).Because("a transition is listed once");
    }

    /// <summary>
    /// Each example <see cref="DesignUnitStateV1"/> of the corpus holds a state
    /// and a trigger event type that some transition into that state allows.
    /// </summary>
    [Test]
    public async Task StateExamples_AreAllowedByTheTable()
    {
        var table = await ReadTableAsync();
        var examples = Directory.GetFiles(
            Path.Combine(RepoLayout.ContractsProjectDir, "fixtures", "design-units", "DesignUnitStateV1"), "*.json");
        await Assert.That(examples).IsNotEmpty();

        foreach (var path in examples)
        {
            var example = JsonSerializer.Deserialize<DesignUnitStateV1>(await File.ReadAllTextAsync(path), ContractsJson.Options)!;
            await Assert.That(table.Transitions.Any(transition =>
                    transition.To == example.State
                    && string.Equals(transition.Trigger.EventType, example.Trigger.EventType, StringComparison.Ordinal)))
                .IsTrue()
                .Because($"{Path.GetFileName(path)}: no transition into {example.State} on {example.Trigger.EventType}");
        }
    }

    private static async Task<DesignUnitLifecycleV1> ReadTableAsync() =>
        JsonSerializer.Deserialize<DesignUnitLifecycleV1>(await File.ReadAllTextAsync(SourcePath), ContractsJson.Options)!;
}
