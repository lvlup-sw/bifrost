// =============================================================================
// <copyright file="DesignUnitLifecycleGuardTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Numerics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Design;

/// <summary>
/// The guards and the facts of the design unit lifecycle table, from the rule
/// "The lifecycle table picks each state" of "Design units in Remit"
/// (2026-12-04). Remit's fold derives the facts of a unit at a ledger row and
/// asks the table for the next state, so the table must be exact: each guard is
/// checked against the design table, for the predicate kinds it may use, and
/// for determinism over every combination of the facts.
/// </summary>
[Property("Category", "Design")]
public class DesignUnitLifecycleGuardTests
{
    /// <summary>The facts of the first table of the design, in its order, with their kinds.</summary>
    private static readonly (string Name, ActionPredicateScalarKindV1 Kind)[] DesignFacts =
    [
        ("unit.pinned", ActionPredicateScalarKindV1.Boolean),
        ("unit.textChanged", ActionPredicateScalarKindV1.Boolean),
        ("unit.namedInSupersedes", ActionPredicateScalarKindV1.Boolean),
        ("batch.reachedTasks", ActionPredicateScalarKindV1.Integer),
        ("tasks.count", ActionPredicateScalarKindV1.Integer),
        ("tasks.unresolved", ActionPredicateScalarKindV1.Integer),
        ("tasks.notSettled", ActionPredicateScalarKindV1.Integer),
    ];

    /// <summary>
    /// The second table of the design, one line per transition: "is true" is
    /// <c>= true</c>, "is 0" is <c>= 0</c>, "is 1 or more" is <c>&gt;= 1</c>, and
    /// the comparisons keep the order of the design. "No state" is
    /// <c>(none)</c>, and "a live state" is each of <c>approved</c>,
    /// <c>settled</c> and <c>unresolved</c>.
    /// </summary>
    private static readonly string[] DesignTransitions =
    [
        "(none) -> approved on workflow.prepared when unit.pinned = true",
        "approved -> revised on workflow.prepared when unit.textChanged = true and unit.namedInSupersedes = false",
        "settled -> revised on workflow.prepared when unit.textChanged = true and unit.namedInSupersedes = false",
        "unresolved -> revised on workflow.prepared when unit.textChanged = true and unit.namedInSupersedes = false",
        "approved -> superseded on workflow.prepared when unit.namedInSupersedes = true",
        "settled -> superseded on workflow.prepared when unit.namedInSupersedes = true",
        "unresolved -> superseded on workflow.prepared when unit.namedInSupersedes = true",
        "approved -> settled on execution.settled when batch.reachedTasks >= 1 and tasks.count >= 1 and tasks.notSettled = 0 and tasks.unresolved = 0",
        "unresolved -> settled on execution.settled when batch.reachedTasks >= 1 and tasks.count >= 1 and tasks.notSettled = 0 and tasks.unresolved = 0",
        "approved -> unresolved on execution.settled when batch.reachedTasks >= 1 and tasks.unresolved >= 1",
        "settled -> unresolved on execution.settled when batch.reachedTasks >= 1 and tasks.unresolved >= 1",
    ];

    /// <summary>The members that each object of a guard may hold.</summary>
    private static readonly IReadOnlyDictionary<string, string[]> GuardMembers = new Dictionary<string, string[]>(StringComparer.Ordinal)
    {
        ["all"] = ["kind", "predicates"],
        ["comparison"] = ["kind", "property", "operator", "value"],
        ["property"] = ["name", "scalarKind", "isNullable"],
        ["literal"] = ["kind", "value"],
    };

    /// <summary>An extra member at each place of a guard, with the message of the Node rules for it.</summary>
    private static readonly (string Name, Action<JsonNode> Change, string Message)[] ExtraMemberBreaks =
    [
        ("an expression text on a bare comparison guard",
            table => BareGuard(table)["expression"] = "unit.pinned == true",
            "the comparison: has members beyond kind, property, operator, value: expression"),
        ("an expression text on an all guard",
            table => AllGuard(table)["expression"] = "batch.reachedTasks >= 1",
            "the all: has members beyond kind, predicates: expression"),
        ("an extra member on a comparison inside an all",
            table => AllGuard(table)["predicates"]![0]!["note"] = "first",
            "the comparison: has members beyond kind, property, operator, value: note"),
        ("an extra member on a property",
            table => BareGuard(table)["property"]!["label"] = "pinned",
            "the property: has members beyond name, scalarKind, isNullable: label"),
        ("an enumTypeName on a property",
            table => BareGuard(table)["property"]!["enumTypeName"] = "Pin",
            "the property: has members beyond name, scalarKind, isNullable: enumTypeName"),
        ("an extra member on a literal",
            table => AllGuard(table)["predicates"]![0]!["value"]!["unit"] = "tasks",
            "the literal: has members beyond kind, value: unit"),
    ];

    private static string SourcePath => Path.Combine(
        RepoLayout.ContractsProjectDir, "Design", "design-unit-lifecycle.json");

    /// <summary>The facts are exactly the seven facts of the design, in its order, with their kinds.</summary>
    [Test]
    public async Task Facts_AreTheFactsOfTheDesign()
    {
        var table = await ReadTableAsync();
        var facts = table.Facts.Select(fact => $"{fact.Name}: {fact.ScalarKind}").ToArray();
        var expected = DesignFacts.Select(fact => $"{fact.Name}: {fact.Kind}").ToArray();

        await Assert.That(facts).IsEquivalentTo(expected, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    /// <summary>
    /// The table reuses <see cref="ActionPredicateScalarKindV1"/> for the kind of
    /// a fact, and the design allows only booleans and integers: "A guard uses
    /// only a conjunction and a comparison of one fact with a boolean or an
    /// integer." Each fact is listed once.
    /// </summary>
    [Test]
    public async Task Facts_AreBooleansOrIntegers_EachListedOnce()
    {
        var table = await ReadTableAsync();
        foreach (var fact in table.Facts)
        {
            await Assert.That(fact.ScalarKind is ActionPredicateScalarKindV1.Boolean or ActionPredicateScalarKindV1.Integer)
                .IsTrue().Because($"{fact.Name} is {fact.ScalarKind}");
        }

        var names = table.Facts.Select(fact => fact.Name).ToArray();
        await Assert.That(names.Distinct(StringComparer.Ordinal).Count()).IsEqualTo(names.Length);
    }

    /// <summary>
    /// Each guard is one <c>property-comparison</c>, or one <c>all</c> of two or
    /// more of them. Each comparison names a declared fact, with its declared
    /// scalar kind, <c>isNullable</c> false and no <c>enumTypeName</c>, and
    /// compares it with a literal of the same kind: a boolean with
    /// <c>equal</c> or <c>not-equal</c>, an integer as a canonical base-10
    /// string. Each fact of the table is read by some guard.
    /// </summary>
    [Test]
    public async Task Guards_UseOnlyAllAndComparisonsOfDeclaredFacts()
    {
        var table = await ReadTableAsync();
        var declared = table.Facts.ToDictionary(fact => fact.Name, fact => fact.ScalarKind, StringComparer.Ordinal);
        var read = new HashSet<string>(StringComparer.Ordinal);

        foreach (var transition in table.Transitions)
        {
            await ProcessTransitionAsync(declared, read, transition);
        }

        await Assert.That(read).IsEquivalentTo(declared.Keys).Because("each declared fact is read by a guard, and no other");

        static async ValueTask ProcessTransitionAsync(
            Dictionary<string, ActionPredicateScalarKindV1> declared,
            HashSet<string> read,
            DesignUnitLifecycleTransitionV1 transition)
        {
            var name = Name(transition);
            await Assert.That(transition.Guard).IsNotNull().Because(name);
            IReadOnlyList<ActionPredicateV1> comparisons = transition.Guard switch
            {
                ActionPropertyComparisonPredicateV1 single => [single],
                ActionAllPredicateV1 all => all.Predicates,
                _ => [],
            };
            await Assert.That(comparisons).IsNotEmpty()
                .Because($"{name}: the guard is a {transition.Guard.GetType().Name}, not a comparison or an all");
            if (transition.Guard is ActionAllPredicateV1)
            {
                await Assert.That(comparisons.Count).IsGreaterThanOrEqualTo(2)
                    .Because($"{name}: a guard with one comparison is the bare comparison, not an all of one");
            }

            foreach (var operand in comparisons)
            {
                await Assert.That(operand).IsTypeOf<ActionPropertyComparisonPredicateV1>()
                    .Because($"{name}: an operand of the all is a {operand.GetType().Name}");
                var comparison = (ActionPropertyComparisonPredicateV1)operand;
                var property = comparison.Property;
                var where = $"{name}: {property.Name}";
                await Assert.That(declared.ContainsKey(property.Name)).IsTrue().Because($"{where} is not a declared fact");
                await Assert.That(property.ScalarKind).IsEqualTo(declared.GetValueOrDefault(property.Name)).Because(where);
                await Assert.That(property.IsNullable).IsFalse().Because(where);
                await Assert.That(property.EnumTypeName).IsNull().Because(where);
                read.Add(property.Name);

                switch (comparison.Value)
                {
                    case ActionBooleanLiteralV1:
                        await Assert.That(property.ScalarKind).IsEqualTo(ActionPredicateScalarKindV1.Boolean).Because(where);
                        await Assert.That(comparison.Operator is ActionComparisonOperatorV1.Equal or ActionComparisonOperatorV1.NotEqual)
                            .IsTrue().Because($"{where}: a boolean is compared with {comparison.Operator}");
                        break;
                    case ActionIntegerLiteralV1 integer:
                        await Assert.That(property.ScalarKind).IsEqualTo(ActionPredicateScalarKindV1.Integer).Because(where);
                        await Assert.That(integer.Value).Matches("^(0|-?[1-9][0-9]*)$").Because(where);
                        break;
                    default:
                        Assert.Fail($"{where}: the literal is a {comparison.Value.GetType().Name}");
                        break;
                }
            }
        }
    }

    /// <summary>
    /// Each <c>all</c>, comparison, property and literal of a guard holds only
    /// its declared members, so a guard is the bare predicate with no
    /// <c>expression</c> text. The predicate models of the schema are open and
    /// the C# records drop a member that they do not know, so this test reads
    /// the raw JSON of the source. It also shows that the check sees an extra
    /// member at each place.
    /// </summary>
    [Test]
    public async Task Guards_HoldOnlyTheirDeclaredMembers()
    {
        var source = JsonNode.Parse(await File.ReadAllTextAsync(SourcePath))!;
        await Assert.That(ExtraGuardMembers(source)).IsEmpty();

        foreach (var (name, change, _) in ExtraMemberBreaks)
        {
            var broken = source.DeepClone();
            change(broken);
            await Assert.That(ExtraGuardMembers(broken)).IsNotEmpty().Because($"the check does not see {name}");
        }
    }

    /// <summary>
    /// The Node rules of <c>scripts/design-unit-lifecycle.mjs</c>, which
    /// <c>npm run check:design-units</c> applies to the source file and to the
    /// exported constant, accept the source and reject a break of each rule:
    /// an extra member at each place of a guard (an <c>expression</c> text in
    /// particular), a fact that no guard reads, a fact of another scalar kind,
    /// an <c>all</c> of one comparison, <c>kind</c> after another member, and a
    /// nullable property.
    /// </summary>
    [Test]
    public async Task NodeRules_RejectABreakOfEachRule()
    {
        var source = JsonNode.Parse(await File.ReadAllTextAsync(SourcePath))!;
        var directory = Directory.CreateTempSubdirectory("design-unit-lifecycle-rules-").FullName;
        try
        {
            var accepted = await RunNodeRulesAsync(source, Path.Combine(directory, "source.json"));
            await Assert.That(accepted.ExitCode).IsEqualTo(0).Because(accepted.Output);

            (string Name, Action<JsonNode> Change, string Message)[] otherBreaks =
            [
                ("a fact that no guard reads",
                    table => table["facts"]!.AsArray().Add(new JsonObject { ["name"] = "unit.unread", ["scalarKind"] = "boolean" }),
                    "fact unit.unread is read by no guard"),
                ("a decimal fact",
                    table => table["facts"]![0]!["scalarKind"] = "decimal",
                    "not boolean or integer"),
                ("an all of one comparison",
                    table =>
                    {
                        var predicates = AllGuard(table)["predicates"]!.AsArray();
                        predicates.RemoveRange(1, predicates.Count - 1);
                    },
                    "not an all of one"),
                ("`kind` after the other members of a comparison",
                    table =>
                    {
                        var guard = BareGuard(table);
                        var kind = guard["kind"]!.DeepClone();
                        guard.Remove("kind");
                        guard["kind"] = kind;
                    },
                    "`kind` is not the first member"),
                ("a nullable property",
                    table => BareGuard(table)["property"]!["isNullable"] = true,
                    "isNullable is not false"),
            ];

            var index = 0;
            foreach (var (name, change, message) in ExtraMemberBreaks.Concat(otherBreaks))
            {
                var broken = source.DeepClone();
                change(broken);
                var rejected = await RunNodeRulesAsync(broken, Path.Combine(directory, $"break-{index++}.json"));
                await Assert.That(rejected.ExitCode).IsEqualTo(1).Because($"the Node rules accept {name}: {rejected.Output}");
                await Assert.That(rejected.Output).Contains(message).Because(name);
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>The guard of the first transition whose guard is one bare comparison.</summary>
    private static JsonObject BareGuard(JsonNode table) => table["transitions"]!.AsArray()
        .Select(transition => transition!["guard"]!.AsObject())
        .First(guard => (string?)guard["kind"] == "property-comparison");

    /// <summary>The guard of the first transition whose guard is an <c>all</c>.</summary>
    private static JsonObject AllGuard(JsonNode table) => table["transitions"]!.AsArray()
        .Select(transition => transition!["guard"]!.AsObject())
        .First(guard => (string?)guard["kind"] == "all");

    /// <summary>Each member of an object of a guard beyond its declared ones, read from the raw JSON.</summary>
    private static List<string> ExtraGuardMembers(JsonNode table)
    {
        var extra = new List<string>();
        void Check(JsonObject value, string place, string where) =>
            extra.AddRange(value.Select(member => member.Key)
                .Where(key => !GuardMembers[place].Contains(key, StringComparer.Ordinal))
                .Select(key => $"{where}: the {place} has {key}"));

        void Comparison(JsonObject comparison, string where)
        {
            Check(comparison, "comparison", where);
            Check(comparison["property"]!.AsObject(), "property", where);
            Check(comparison["value"]!.AsObject(), "literal", where);
        }

        foreach (var (transition, index) in table["transitions"]!.AsArray().Select((transition, index) => (transition!, index)))
        {
            ProcessSelect(extra, transition, index);
        }

        return extra;

        void ProcessSelect(List<string>? extra, JsonNode transition, int index)
        {
            var guard = transition["guard"]!.AsObject();
            var where = $"transition {index}";
            if ((string?)guard["kind"] == "all")
            {
                Check(guard, "all", where);
                foreach (var operand in guard["predicates"]!.AsArray())
                {
                    Comparison(operand!.AsObject(), where);
                }
            }
            else
            {
                Comparison(guard, where);
            }
        }
    }

    private static async Task<CliResult> RunNodeRulesAsync(JsonNode table, string file)
    {
        await File.WriteAllTextAsync(file, table.ToJsonString());
        return await Cli.RunAsync("node", $"scripts/design-unit-lifecycle.mjs \"{file}\"", RepoLayout.ContractsProjectDir);
    }

    /// <summary>
    /// The published guards equal the second table of the design. The
    /// determinism test alone would pass with a wrong literal or operator; this
    /// one names each.
    /// </summary>
    [Test]
    public async Task Guards_EqualTheDesignTable()
    {
        var table = await ReadTableAsync();
        var published = table.Transitions.Select(transition => $"{Name(transition)} when {Render(transition.Guard)}").ToArray();

        await Assert.That(published).IsEquivalentTo(DesignTransitions)
            .Because($"the published table is: {string.Join("; ", published)}");
    }

    /// <summary>
    /// For each state before (and no state), each trigger event type and each
    /// combination of the facts, at most one transition holds. Each boolean
    /// fact takes true and false. Each integer fact takes 0, 1 and 2, and each
    /// integer literal of a guard with the integers just below and just above
    /// it, so the values cover each region that a comparison with those literals
    /// tells apart, and the result holds for every integer.
    /// </summary>
    [Test]
    public async Task Guards_AreDeterministic_ForEveryCombinationOfTheFacts()
    {
        var table = await ReadTableAsync();
        var assignments = Assignments(table).ToArray();
        var integers = table.Facts.Count(fact => fact.ScalarKind == ActionPredicateScalarKindV1.Integer);
        var booleans = table.Facts.Count - integers;
        await Assert.That(assignments.Length)
            .IsEqualTo((1 << booleans) * (int)Math.Pow(IntegerDomain(table).Count, integers));
        await Assert.That(IntegerDomain(table)).Contains(new BigInteger(0)).And.Contains(new BigInteger(1)).And.Contains(new BigInteger(2));

        var froms = new DesignUnitLifecycleStateV1?[] { null }
            .Concat(Enum.GetValues<DesignUnitLifecycleStateV1>().Select(state => (DesignUnitLifecycleStateV1?)state))
            .ToArray();
        var triggers = table.Transitions.Select(transition => transition.Trigger.EventType).Distinct(StringComparer.Ordinal).ToArray();
        var conflicts = new List<string>();
        foreach (var from in froms)
        {
            foreach (var trigger in triggers)
            {
                ProcessTrigger(table, assignments, conflicts, from, trigger);
            }
        }

        await Assert.That(conflicts).IsEmpty();

        static void ProcessTrigger(
            DesignUnitLifecycleV1 table,
            IReadOnlyDictionary<string, object>[] assignments,
            List<string> conflicts,
            DesignUnitLifecycleStateV1? from,
            string? trigger)
        {
            var candidates = table.Transitions
                .Where(transition => transition.From == from
                    && string.Equals(transition.Trigger.EventType, trigger, StringComparison.Ordinal))
                .ToArray();
            foreach (var facts in assignments)
            {
                var holding = candidates.Where(transition => LifecycleGuardEvaluator.Holds(transition.Guard, facts)).ToArray();
                if (holding.Length > 1)
                {
                    conflicts.Add($"{string.Join(" and ", holding.Select(Name))} at {Describe(facts)}");
                }
            }
        }
    }

    /// <summary>Each transition can occur: some combination of the facts makes its guard hold.</summary>
    [Test]
    public async Task EachTransition_HoldsForSomeCombinationOfTheFacts()
    {
        var table = await ReadTableAsync();
        var assignments = Assignments(table).ToArray();
        foreach (var transition in table.Transitions)
        {
            await Assert.That(assignments.Any(facts => LifecycleGuardEvaluator.Holds(transition.Guard, facts))).IsTrue()
                .Because($"no combination of the facts lets {Name(transition)} occur");
        }
    }

    /// <summary>
    /// A fact that is absent admits no transition: for each transition and each
    /// fact that its guard reads, a combination that makes the guard hold no
    /// longer does without that fact.
    /// </summary>
    [Test]
    public async Task AnAbsentFact_AdmitsNoTransition()
    {
        var table = await ReadTableAsync();
        var assignments = Assignments(table).ToArray();
        foreach (var transition in table.Transitions)
        {
            var holding = assignments.First(facts => LifecycleGuardEvaluator.Holds(transition.Guard, facts));
            foreach (var fact in FactsRead(transition.Guard))
            {
                var without = OmitFact(holding, fact);
                await Assert.That(LifecycleGuardEvaluator.Holds(transition.Guard, without)).IsFalse()
                    .Because($"{Name(transition)} holds without {fact}");
            }
        }

        static Dictionary<string, object> OmitFact(IReadOnlyDictionary<string, object> holding, string? fact)
        {
            var without = holding.Where(entry => entry.Key != fact).ToDictionary(entry => entry.Key, entry => entry.Value, StringComparer.Ordinal);

            return without;
        }
    }

    /// <summary>
    /// The rule of the design for a row that changes the text of a unit and
    /// also names it in <c>supersedes</c>: the unit is <c>superseded</c>.
    /// </summary>
    [Test]
    public async Task ARowThatChangesTheTextAndSupersedes_SetsSuperseded()
    {
        var table = await ReadTableAsync();
        var facts = Assignments(table).First(candidate =>
            candidate["unit.textChanged"] is true && candidate["unit.namedInSupersedes"] is true);
        foreach (var from in new[] { DesignUnitLifecycleStateV1.Approved, DesignUnitLifecycleStateV1.Settled, DesignUnitLifecycleStateV1.Unresolved })
        {
            var holding = table.Transitions
                .Where(transition => transition.From == from && transition.Trigger.EventType == "workflow.prepared"
                    && LifecycleGuardEvaluator.Holds(transition.Guard, facts))
                .Select(transition => transition.To)
                .ToArray();
            await Assert.That(holding).IsEquivalentTo(new[] { DesignUnitLifecycleStateV1.Superseded }).Because($"from {from}");
        }
    }

    /// <summary>
    /// The evaluator of these tests throws on a predicate kind, a literal kind
    /// or an operator that it does not know, and never reads one as true or as
    /// false.
    /// </summary>
    [Test]
    public async Task Evaluator_Throws_OnWhatItDoesNotKnow()
    {
        var facts = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            ["unit.pinned"] = true,
            ["tasks.count"] = new BigInteger(1),
        };
        var pinned = Comparison("unit.pinned", ActionPredicateScalarKindV1.Boolean, ActionComparisonOperatorV1.Equal, new ActionBooleanLiteralV1 { Value = true });
        await Assert.That(LifecycleGuardEvaluator.Holds(pinned, facts)).IsTrue();

        ActionPredicateV1[] unknown =
        [
            new ActionTruePredicateV1(),
            new ActionFalsePredicateV1(),
            new ActionAnyPredicateV1 { Predicates = [pinned] },
            new ActionNotPredicateV1 { Predicate = pinned },
            new ActionAllPredicateV1 { Predicates = [Comparison("unit.pinned", ActionPredicateScalarKindV1.Boolean, ActionComparisonOperatorV1.Equal, new ActionBooleanLiteralV1 { Value = false }), new ActionTruePredicateV1()] },
            Comparison("tasks.count", ActionPredicateScalarKindV1.Integer, (ActionComparisonOperatorV1)99, new ActionIntegerLiteralV1 { Value = "1" }),
            Comparison("absent.fact", ActionPredicateScalarKindV1.Integer, (ActionComparisonOperatorV1)99, new ActionIntegerLiteralV1 { Value = "1" }),
            Comparison("unit.pinned", ActionPredicateScalarKindV1.Boolean, ActionComparisonOperatorV1.GreaterThan, new ActionBooleanLiteralV1 { Value = true }),
            Comparison("tasks.count", ActionPredicateScalarKindV1.Decimal, ActionComparisonOperatorV1.Equal, new ActionDecimalLiteralV1 { Value = "1" }),
            Comparison("tasks.count", ActionPredicateScalarKindV1.Integer, ActionComparisonOperatorV1.Equal, new ActionIntegerLiteralV1 { Value = "01" }),
            Comparison("tasks.count", ActionPredicateScalarKindV1.Boolean, ActionComparisonOperatorV1.Equal, new ActionBooleanLiteralV1 { Value = true }),
        ];
        foreach (var (predicate, index) in unknown.Select((predicate, index) => (predicate, index)))
        {
            await Assert.That(() => LifecycleGuardEvaluator.Holds(predicate, facts)).ThrowsException()
                .Because($"predicate {index}, a {predicate.GetType().Name}, must not read as true or false");
        }
    }

    private static ActionPropertyComparisonPredicateV1 Comparison(
        string name, ActionPredicateScalarKindV1 kind, ActionComparisonOperatorV1 comparisonOperator, ActionLiteralV1 value) =>
        new()
        {
            Property = new ActionPropertyReferenceV1 { Name = name, ScalarKind = kind, IsNullable = false },
            Operator = comparisonOperator,
            Value = value,
        };

    /// <summary>The integers that each integer fact takes: 0, 1, 2, and each integer literal of a guard with its two neighbours.</summary>
    private static SortedSet<BigInteger> IntegerDomain(DesignUnitLifecycleV1 table)
    {
        var domain = new SortedSet<BigInteger> { 0, 1, 2 };
        foreach (var literal in table.Transitions.SelectMany(transition => Comparisons(transition.Guard))
            .Select(comparison => comparison.Value).OfType<ActionIntegerLiteralV1>())
        {
            var value = BigInteger.Parse(literal.Value, System.Globalization.CultureInfo.InvariantCulture);
            domain.UnionWith([value - 1, value, value + 1]);
        }

        return domain;
    }

    /// <summary>Every combination of the facts: each boolean true or false, each integer from <see cref="IntegerDomain"/>.</summary>
    private static IEnumerable<IReadOnlyDictionary<string, object>> Assignments(DesignUnitLifecycleV1 table)
    {
        var integers = IntegerDomain(table).Cast<object>().ToArray();
        IEnumerable<IReadOnlyDictionary<string, object>> partial =
            [new Dictionary<string, object>(StringComparer.Ordinal)];
        foreach (var fact in table.Facts)
        {
            object[] values = fact.ScalarKind switch
            {
                ActionPredicateScalarKindV1.Boolean => [false, true],
                ActionPredicateScalarKindV1.Integer => integers,
                _ => throw new NotSupportedException($"{fact.Name} is {fact.ScalarKind}"),
            };
            partial = ExtendAssignments(partial, fact.Name, values).ToArray();
        }

        return partial;
    }

    private static IEnumerable<IReadOnlyDictionary<string, object>> ExtendAssignments(
        IEnumerable<IReadOnlyDictionary<string, object>> assignments,
        string name,
        object[] values)
    {
        foreach (var assignment in assignments)
        {
            foreach (var value in values)
            {
                yield return new Dictionary<string, object>(assignment, StringComparer.Ordinal) { [name] = value };
            }
        }
    }

    private static IEnumerable<ActionPropertyComparisonPredicateV1> Comparisons(ActionPredicateV1 guard) => guard switch
    {
        ActionPropertyComparisonPredicateV1 comparison => [comparison],
        ActionAllPredicateV1 all => all.Predicates.SelectMany(Comparisons),
        _ => throw new NotSupportedException($"A lifecycle guard cannot use the predicate {guard.GetType().Name}."),
    };

    private static IEnumerable<string> FactsRead(ActionPredicateV1 guard) =>
        Comparisons(guard).Select(comparison => comparison.Property.Name).Distinct(StringComparer.Ordinal);

    /// <summary>A guard as readable comparisons, joined by "and", in the order of the guard.</summary>
    private static string Render(ActionPredicateV1 guard) =>
        string.Join(" and ", Comparisons(guard).Select(comparison =>
        {
            var symbol = comparison.Operator switch
            {
                ActionComparisonOperatorV1.Equal => "=",
                ActionComparisonOperatorV1.NotEqual => "!=",
                ActionComparisonOperatorV1.LessThan => "<",
                ActionComparisonOperatorV1.LessThanOrEqual => "<=",
                ActionComparisonOperatorV1.GreaterThan => ">",
                ActionComparisonOperatorV1.GreaterThanOrEqual => ">=",
                _ => throw new NotSupportedException($"operator {(int)comparison.Operator}"),
            };
            var literal = comparison.Value switch
            {
                ActionBooleanLiteralV1 boolean => boolean.Value ? "true" : "false",
                ActionIntegerLiteralV1 integer => integer.Value,
                _ => throw new NotSupportedException(comparison.Value.GetType().Name),
            };
            return $"{comparison.Property.Name} {symbol} {literal}";
        }));

    private static string Name(DesignUnitLifecycleTransitionV1 transition) =>
        $"{(transition.From is { } from ? Token(from) : "(none)")} -> {Token(transition.To)} on {transition.Trigger.EventType}";

    private static string Token(DesignUnitLifecycleStateV1 state) =>
        JsonSerializer.Serialize(state, ContractsJson.Options).Trim('"');

    private static string Describe(IReadOnlyDictionary<string, object> facts) =>
        string.Join(", ", facts.Select(entry => $"{entry.Key}={entry.Value.ToString()!.ToLowerInvariant()}"));

    private static async Task<DesignUnitLifecycleV1> ReadTableAsync() =>
        JsonSerializer.Deserialize<DesignUnitLifecycleV1>(await File.ReadAllTextAsync(SourcePath), ContractsJson.Options)!;
}
