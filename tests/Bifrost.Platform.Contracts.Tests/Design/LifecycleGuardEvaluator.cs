// =============================================================================
// <copyright file="LifecycleGuardEvaluator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Numerics;
using System.Text.RegularExpressions;
using Strategos.Contracts.Generated;

namespace Strategos.Contracts.Tests.Design;

/// <summary>
/// Evaluates a guard of the design unit lifecycle table over the facts of one
/// unit. It knows only the part of the action-predicate language that a guard
/// may use: <c>all</c>, and <c>property-comparison</c> of a boolean or an
/// integer fact with a literal of the same kind under the six comparison
/// operators. It throws on any other predicate kind, literal kind or operator,
/// and on a fact value of the wrong kind, so a guard it does not know never
/// reads as true or as false.
/// </summary>
/// <remarks>
/// <c>Strategos.Ontology</c> has an evaluator of the full language, but it is
/// internal, reads the runtime predicate model and not the contract records,
/// and the Contracts tests do not reference the ontology. This one stays in the
/// test project.
/// </remarks>
internal static partial class LifecycleGuardEvaluator
{
    /// <summary>
    /// True when the guard holds over <paramref name="facts"/>. A fact value is a
    /// <see cref="bool"/> or a <see cref="BigInteger"/>. A comparison of a fact
    /// that <paramref name="facts"/> does not hold does not hold, so an absent
    /// fact admits no transition.
    /// </summary>
    public static bool Holds(ActionPredicateV1 guard, IReadOnlyDictionary<string, object> facts)
    {
        ArgumentNullException.ThrowIfNull(guard);
        ArgumentNullException.ThrowIfNull(facts);
        return guard switch
        {
            // Each operand is evaluated, so an operand that the evaluator does
            // not know throws even after an operand that does not hold.
            ActionAllPredicateV1 all => all.Predicates.Select(operand => Holds(operand, facts)).ToArray().All(holds => holds),
            ActionPropertyComparisonPredicateV1 comparison => Compare(comparison, facts),
            _ => throw new NotSupportedException($"A lifecycle guard cannot use the predicate {guard.GetType().Name}."),
        };
    }

    private static bool Compare(ActionPropertyComparisonPredicateV1 comparison, IReadOnlyDictionary<string, object> facts)
    {
        // The literal and the operator are checked before the fact is looked
        // up, so an unknown one throws whether or not the fact is present.
        var name = comparison.Property.Name;
        Func<object, int> order;
        switch (comparison.Value)
        {
            case ActionBooleanLiteralV1 boolean:
                if (comparison.Operator is not (ActionComparisonOperatorV1.Equal or ActionComparisonOperatorV1.NotEqual))
                {
                    throw new NotSupportedException($"{name}: a boolean cannot be compared with {comparison.Operator}.");
                }

                // 0 when the fact equals the literal, 1 when it does not.
                order = fact => fact is bool value
                    ? (value == boolean.Value ? 0 : 1)
                    : throw new InvalidOperationException($"{name} is compared with a boolean, but its value is {fact.GetType().Name}.");
                break;
            case ActionIntegerLiteralV1 integer:
                var literal = ParseInteger(integer.Value);
                order = fact => fact is BigInteger value
                    ? value.CompareTo(literal)
                    : throw new InvalidOperationException($"{name} is compared with an integer, but its value is {fact.GetType().Name}.");
                break;
            default:
                throw new NotSupportedException($"{name}: a lifecycle guard cannot compare with the literal {comparison.Value.GetType().Name}.");
        }

        Func<int, bool> test = comparison.Operator switch
        {
            ActionComparisonOperatorV1.Equal => result => result == 0,
            ActionComparisonOperatorV1.NotEqual => result => result != 0,
            ActionComparisonOperatorV1.LessThan => result => result < 0,
            ActionComparisonOperatorV1.LessThanOrEqual => result => result <= 0,
            ActionComparisonOperatorV1.GreaterThan => result => result > 0,
            ActionComparisonOperatorV1.GreaterThanOrEqual => result => result >= 0,
            _ => throw new NotSupportedException($"{name}: a lifecycle guard cannot use the operator {(int)comparison.Operator}."),
        };

        return facts.TryGetValue(name, out var fact) && test(order(fact));
    }

    private static BigInteger ParseInteger(string value) =>
        CanonicalInteger().IsMatch(value)
            ? BigInteger.Parse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture)
            : throw new NotSupportedException($"'{value}' is not a canonical base-10 integer literal.");

    [GeneratedRegex("^(0|-?[1-9][0-9]*)$")]
    private static partial Regex CanonicalInteger();
}
