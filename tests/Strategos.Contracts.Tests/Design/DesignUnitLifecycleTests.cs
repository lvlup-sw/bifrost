// =============================================================================
// <copyright file="DesignUnitLifecycleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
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
    /// emitted Zod reads the same values, the nested predicates and literals of
    /// each guard included. The Node verifier also requires the exported
    /// TypeScript constant to equal the file and the table to keep the guard
    /// rules of <c>scripts/design-unit-lifecycle.mjs</c>.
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
            await Assert.That(verify.Output).Contains("1 document(s) keep their table rules");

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

            // The guards and the facts, one by one: the C# record holds each
            // guard as a typed predicate, and each nested predicate and literal
            // reads the same on the three sides.
            var sourceNode = JsonNode.Parse(source)!;
            var zodNode = JsonNode.Parse(zodTable)!;
            var sourceTransitions = sourceNode["transitions"]!.AsArray();
            await Assert.That(table!.Transitions.Count).IsEqualTo(sourceTransitions.Count);
            for (var i = 0; i < sourceTransitions.Count; i++)
            {
                var guard = table.Transitions[i].Guard;
                await Assert.That(guard is ActionPropertyComparisonPredicateV1 or ActionAllPredicateV1).IsTrue()
                    .Because($"transition {i}: the C# arm reads the guard as {guard?.GetType().Name ?? "null"}");
                var csharpGuard = JsonNode.Parse(JsonSerializer.Serialize(guard, ContractsJson.Options));
                var sourceGuard = sourceTransitions[i]!["guard"];
                var zodGuard = zodNode["transitions"]![i]!["guard"];
                await Assert.That(JsonNode.DeepEquals(sourceGuard, csharpGuard)).IsTrue()
                    .Because($"transition {i}: C# read the guard {sourceGuard!.ToJsonString()} as {csharpGuard!.ToJsonString()}");
                await Assert.That(JsonNode.DeepEquals(sourceGuard, zodGuard)).IsTrue()
                    .Because($"transition {i}: Zod read the guard {sourceGuard!.ToJsonString()} as {zodGuard?.ToJsonString()}");
            }

            var sourceFacts = sourceNode["facts"]!.AsArray();
            await Assert.That(table.Facts.Select(fact => fact.Name).ToArray())
                .IsEquivalentTo(sourceFacts.Select(fact => fact!["name"]!.GetValue<string>()).ToArray(), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(JsonNode.DeepEquals(sourceFacts, zodNode["facts"])).IsTrue()
                .Because($"Zod read the facts {sourceFacts.ToJsonString()} as {zodNode["facts"]?.ToJsonString()}");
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

    /// <summary>
    /// The README restates the table for the authors of a consumer: its fact
    /// table, its From / To / Trigger / Guard table, the initial and terminal
    /// states, and the event types that set no state. Each restatement must
    /// equal the source, and each meaning of a fact must equal the doc of
    /// <c>facts</c> in the JSON Schema, so a change to
    /// <c>Design/design-unit-lifecycle.json</c> that leaves the README as it was
    /// fails here. The guard column uses the wording of the design table: "is
    /// true", "is 0", "is 1 or more", joined by commas and a last "and".
    /// </summary>
    [Test]
    public async Task Readme_RestatesTheTable()
    {
        var source = JsonNode.Parse(await File.ReadAllTextAsync(SourcePath))!;
        var readme = await File.ReadAllTextAsync(Path.Combine(RepoLayout.ContractsProjectDir, "README.md"));

        var expected = source["transitions"]!.AsArray()
            .Select(transition => Transition(
                transition!["from"]?.GetValue<string>(),
                transition["to"]!.GetValue<string>(),
                transition["trigger"]!["eventType"]!.GetValue<string>(),
                Guard(transition["guard"]!)))
            .Order(StringComparer.Ordinal)
            .ToArray();

        var lines = readme.Split('\n').Select(line => line.TrimEnd('\r')).ToArray();
        var header = Array.FindIndex(lines, line => line.Trim() == "| From | To | Trigger event type | Guard |");
        await Assert.That(header).IsGreaterThanOrEqualTo(0).Because("the README has no From / To / Trigger / Guard table");
        var restated = new List<string>();
        foreach (var row in lines.Skip(header + 2).TakeWhile(line => line.StartsWith('|')))
        {
            var cells = Cells(row);
            await Assert.That(cells.Length).IsEqualTo(4).Because(row);
            var froms = cells[0] == "(none)"
                ? [null]
                : cells[0].Split(',').Select(name => (string?)Unquote(name)).ToArray();
            restated.AddRange(froms.Select(from => Transition(from, Unquote(cells[1]), Unquote(cells[2]), cells[3])));
        }

        await Assert.That(restated.Order(StringComparer.Ordinal).ToArray()).IsEquivalentTo(expected)
            .Because($"the README table must hold the transitions of the source: {string.Join("; ", expected)}");

        // The fact table: each fact of the source, in its order, with its kind,
        // and a meaning that the doc of `facts` gives in the same words.
        var schemaPath = Path.Combine(RepoLayout.ContractsProjectDir, "schemas", "json-schema", "DesignUnitLifecycleV1.json");
        var schema = JsonNode.Parse(await File.ReadAllTextAsync(schemaPath))!;
        var factsDoc = schema["properties"]!["facts"]!["description"]!.GetValue<string>();
        var factHeader = Array.FindIndex(lines, line => line.Trim() == "| Fact | Scalar kind | Meaning |");
        await Assert.That(factHeader).IsGreaterThanOrEqualTo(0).Because("the README has no Fact / Scalar kind / Meaning table");
        var restatedFacts = new List<string>();
        foreach (var row in lines.Skip(factHeader + 2).TakeWhile(line => line.StartsWith('|')))
        {
            var cells = Cells(row);
            await Assert.That(cells.Length).IsEqualTo(3).Because(row);
            restatedFacts.Add($"{Unquote(cells[0])}: {Unquote(cells[1])}");
            await Assert.That(factsDoc).Contains($"- {cells[0]}: {cells[2]}")
                .Because($"the doc of `facts` must give the meaning of {cells[0]} that the README gives");
        }

        var expectedFacts = source["facts"]!.AsArray()
            .Select(fact => $"{fact!["name"]!.GetValue<string>()}: {fact["scalarKind"]!.GetValue<string>()}")
            .ToArray();
        await Assert.That(restatedFacts).IsEquivalentTo(expectedFacts, TUnit.Assertions.Enums.CollectionOrdering.Matching)
            .Because($"the README fact table must hold the facts of the source: {string.Join("; ", expectedFacts)}");

        var text = Regex.Replace(readme, @"\s+", " ");
        var states = source["states"]!.AsArray();
        var initial = states.Where(state => state!["initial"]!.GetValue<bool>())
            .Select(state => $"`{state!["state"]!.GetValue<string>()}`").ToArray();
        var terminal = states.Where(state => state!["terminal"]!.GetValue<bool>())
            .Select(state => $"`{state!["state"]!.GetValue<string>()}`").ToArray();
        var initialSentence = $"{string.Join(" and ", initial)} is the initial state.";
        var terminalSentence = terminal.Length == 1
            ? $"{terminal[0]} is terminal."
            : $"{string.Join(", ", terminal[..^1])} and {terminal[^1]} are terminal.";
        await Assert.That(text).Contains(initialSentence);
        await Assert.That(text).Contains(terminalSentence);

        var triggers = source["transitions"]!.AsArray()
            .Select(transition => transition!["trigger"]!["eventType"]!.GetValue<string>())
            .ToHashSet(StringComparer.Ordinal);
        var claims = Regex.Matches(text, " set no state").Select(match =>
        {
            var start = text.LastIndexOf(". ", match.Index, StringComparison.Ordinal);
            return text[(start + 2)..match.Index];
        }).ToArray();
        await Assert.That(claims).IsNotEmpty().Because("the README names the event types that set no state");
        foreach (var claim in claims)
        {
            var named = Regex.Matches(claim, @"`([a-z]+(?:\.[a-z]+)+)`").Select(match => match.Groups[1].Value).ToArray();
            await Assert.That(named).IsNotEmpty().Because(claim);
            foreach (var eventType in named)
            {
                await Assert.That(triggers).DoesNotContain(eventType)
                    .Because($"the README says `{eventType}` sets no state, but a transition of the table names it");
            }
        }

        static string Unquote(string name) => name.Trim().Trim('`');

        static string[] Cells(string row) => row.Trim().Trim('|').Split('|').Select(cell => cell.Trim()).ToArray();

        static string Transition(string? from, string to, string eventType, string guard) =>
            $"{from ?? "(none)"} -> {to} on {eventType} when {guard}";

        // A guard in the wording of the design table. A kind or an operator
        // without a wording here fails the test, so the README is extended with it.
        static string Guard(JsonNode guard)
        {
            var comparisons = guard["kind"]!.GetValue<string>() switch
            {
                "property-comparison" => [guard],
                "all" => guard["predicates"]!.AsArray().Select(operand => operand!).ToArray(),
                var kind => throw new NotSupportedException($"the README has no wording for a `{kind}` guard"),
            };
            var phrases = comparisons.Select(comparison =>
            {
                var name = comparison["property"]!["name"]!.GetValue<string>();
                var value = comparison["value"]!;
                var literal = value["kind"]!.GetValue<string>() switch
                {
                    "boolean" => value["value"]!.GetValue<bool>() ? "true" : "false",
                    "integer" => value["value"]!.GetValue<string>(),
                    var kind => throw new NotSupportedException($"the README has no wording for a `{kind}` literal"),
                };
                var wording = comparison["operator"]!.GetValue<string>() switch
                {
                    "equal" => $"is {literal}",
                    "not-equal" => $"is not {literal}",
                    "greater-than-or-equal" => $"is {literal} or more",
                    "less-than-or-equal" => $"is {literal} or less",
                    "greater-than" => $"is more than {literal}",
                    "less-than" => $"is less than {literal}",
                    var op => throw new NotSupportedException($"the README has no wording for `{op}`"),
                };
                return $"`{name}` {wording}";
            }).ToArray();
            return phrases.Length == 1
                ? phrases[0]
                : $"{string.Join(", ", phrases[..^1])} and {phrases[^1]}";
        }
    }

    private static async Task<DesignUnitLifecycleV1> ReadTableAsync() =>
        JsonSerializer.Deserialize<DesignUnitLifecycleV1>(await File.ReadAllTextAsync(SourcePath), ContractsJson.Options)!;
}
