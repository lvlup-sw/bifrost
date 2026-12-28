using System.Globalization;
using System.Numerics;
using System.Text.Json;

using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Query;

namespace Bifrost.Ontology.MCP;

/// <summary>
/// MCP tool that validates a <see cref="DesignIntent"/> against the ontology
/// graph. Aggregates hard/soft constraint evaluations from
/// <see cref="IOntologyQuery.GetActionConstraintReport"/> for each proposed
/// action, the blast-radius estimate, structural pattern violations, and
/// (if <see cref="IOntologyCoverageProvider"/> is registered) a coverage
/// report into a single <see cref="ValidationVerdict"/>.
/// </summary>
public sealed class OntologyValidateTool
{
    // JSON numbers are unbounded on the wire, and big-integer parsing and
    // scale alignment grow with digit count. Longer caller numbers become
    // unknown facts rather than exact literals.
    private const int MaxNumberLiteralLength = 1_000;

    private readonly IOntologyQuery _query;
    private readonly IOntologyCoverageProvider? _coverage;

    /// <summary>
    /// Initializes a new instance of the <see cref="OntologyValidateTool"/> class.
    /// </summary>
    /// <param name="query">Ontology query surface used to evaluate the design intent.</param>
    /// <param name="coverage">
    /// Optional coverage provider; when null, the resulting verdict's
    /// <see cref="ValidationVerdict.Coverage"/> is also null.
    /// </param>
    public OntologyValidateTool(IOntologyQuery query, IOntologyCoverageProvider? coverage = null)
    {
        ArgumentNullException.ThrowIfNull(query);
        _query = query;
        _coverage = coverage;
    }

    /// <summary>
    /// Validates a <paramref name="intent"/> against the ontology graph and
    /// returns a verdict aggregating constraint violations, blast radius,
    /// pattern violations, and (if available) coverage.
    /// </summary>
    /// <param name="intent">The design intent to validate.</param>
    /// <returns>A <see cref="ValidationVerdict"/> describing the validation outcome.</returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="intent"/> is null.
    /// </exception>
    public ValidationVerdict Validate(DesignIntent intent)
    {
        ArgumentNullException.ThrowIfNull(intent);

        var (hard, soft) = CollectConstraintViolations(intent);
        var blastRadius = _query.EstimateBlastRadius(intent.AffectedNodes);
        var patternViolations = _query.DetectPatternViolations(intent.AffectedNodes, intent);
        var coverage = _coverage?.GetCoverage(intent);
        var passed = hard.Count == 0 && !HasNonWarningViolation(patternViolations);

        return new ValidationVerdict(
            Passed: passed,
            HardViolations: hard,
            SoftWarnings: soft,
            BlastRadius: blastRadius,
            PatternViolations: patternViolations,
            Coverage: coverage);
    }

    private static bool HasNonWarningViolation(IReadOnlyList<PatternViolation> patternViolations)
    {
        for (var i = 0; i < patternViolations.Count; i++)
        {
            if (patternViolations[i].Severity != ViolationSeverity.Warning)
            {
                return true;
            }
        }

        return false;
    }

    // Merge intent.KnownProperties with this action's Arguments so
    // preconditions that read argument values (e.g. "quantity > 0")
    // are evaluated. Both fields share the same key/value shape
    // expected by the constraint evaluator; action arguments win on
    // key collisions because they describe the *invocation* rather
    // than the prior subject state.
    //
    // Domain-qualified lookup so a graph with two same-named types in
    // different domains (e.g. trading.Order vs fulfillment.Order)
    // returns the constraint set for the actual subject's type.
    //
    // The query returns a report per registered action on the object type.
    // Narrow to the proposed action so we don't report constraints from
    // other unrelated actions on the same object type.
    //
    // Don't silently swallow unknown/misspelled actions — that
    // would let a typo produce Passed=true on what is actually
    // an invalid intent. Surface as a hard violation.
    private (IReadOnlyList<ConstraintEvaluation> Hard, IReadOnlyList<ConstraintEvaluation> Soft)
        CollectConstraintViolations(DesignIntent intent)
    {
        var hard = new List<ConstraintEvaluation>();
        var soft = new List<ConstraintEvaluation>();

        foreach (var action in intent.Actions)
        {
            var facts = MergeKnownPropsAndArgs(intent.KnownProperties, action.Arguments);
            var reports = _query.GetActionConstraintReport(action.Subject, facts);
            var report = FindActionReport(reports, action.ActionName);

            if (report is null)
            {
                hard.Add(BuildUnknownActionViolation(action));
                continue;
            }

            PartitionUnsatisfiedConstraints(report.Constraints, hard, soft);
        }

        return (hard, soft);
    }

    private static ActionConstraintReport? FindActionReport(
        IReadOnlyList<ActionConstraintReport> reports,
        string actionName)
    {
        for (var r = 0; r < reports.Count; r++)
        {
            if (string.Equals(reports[r].Action.Name, actionName, StringComparison.Ordinal))
            {
                return reports[r];
            }
        }

        return null;
    }

    private static void PartitionUnsatisfiedConstraints(
        IReadOnlyList<ConstraintEvaluation> evaluations,
        List<ConstraintEvaluation> hard,
        List<ConstraintEvaluation> soft)
    {
        foreach (var evaluation in evaluations)
        {
            if (evaluation.IsSatisfied)
            {
                continue;
            }

            if (evaluation.Strength == ConstraintStrength.Hard)
            {
                hard.Add(evaluation);
            }
            else
            {
                soft.Add(evaluation);
            }
        }
    }

    private static ConstraintEvaluation BuildUnknownActionViolation(ProposedAction action)
    {
        var synthetic = new ActionPrecondition(
            ActionPredicate.Custom(
                "bifrost.action-registered",
                [PredicateLiteral.String(action.ActionName)]),
            description:
                $"Action '{action.ActionName}' must be registered on " +
                $"'{action.Subject.Domain}.{action.Subject.ObjectTypeName}'.",
            ConstraintStrength.Hard);

        return new ConstraintEvaluation(
            Precondition: synthetic,
            TruthValue: PredicateTruthValue.Unsatisfied,
            Strength: ConstraintStrength.Hard,
            FailureReason:
                $"Action '{action.ActionName}' is not registered on " +
                $"'{action.Subject.Domain}.{action.Subject.ObjectTypeName}'.",
            ExpectedShape: null);
    }

    private static ActionFacts MergeKnownPropsAndArgs(
        IReadOnlyDictionary<string, object?>? knownProperties,
        IReadOnlyDictionary<string, object?>? actionArguments)
    {
        var knownCount = knownProperties?.Count ?? 0;
        var argCount = actionArguments?.Count ?? 0;
        if (knownCount == 0 && argCount == 0)
        {
            return ActionFacts.Empty;
        }

        var properties = new Dictionary<string, PredicateLiteral>(knownCount + argCount, StringComparer.Ordinal);
        AddFacts(properties, knownProperties);
        AddFacts(properties, actionArguments);
        return properties.Count == 0 ? ActionFacts.Empty : new ActionFacts(properties);
    }

    // An invocation argument still overrides a same-named known
    // property. Unsupported values therefore make that fact
    // unknown instead of leaking the earlier value through.
    private static void AddFacts(
        IDictionary<string, PredicateLiteral> destination,
        IReadOnlyDictionary<string, object?>? values)
    {
        if (values is null)
        {
            return;
        }

        foreach (var pair in values)
        {
            if (TryCreateLiteral(pair.Value, out var literal))
            {
                destination[pair.Key] = literal;
            }
            else
            {
                destination.Remove(pair.Key);
            }
        }
    }

    private static bool TryCreateLiteral(object? value, out PredicateLiteral literal)
    {
        switch (value)
        {
            case null:
                literal = PredicateLiteral.Null;
                return true;
            case PredicateLiteral typed:
                literal = typed;
                return true;
            case bool boolean:
                literal = PredicateLiteral.Boolean(boolean);
                return true;
            case int int32:
                literal = PredicateLiteral.Integer(new BigInteger(int32));
                return true;
            case long int64:
                literal = PredicateLiteral.Integer(new BigInteger(int64));
                return true;
            case uint uint32:
                literal = PredicateLiteral.Integer(new BigInteger(uint32));
                return true;
            case ulong uint64:
                literal = PredicateLiteral.Integer(new BigInteger(uint64));
                return true;
            case short int16:
                literal = PredicateLiteral.Integer(new BigInteger(int16));
                return true;
            case ushort uint16:
                literal = PredicateLiteral.Integer(new BigInteger(uint16));
                return true;
            case byte uint8:
                literal = PredicateLiteral.Integer(new BigInteger(uint8));
                return true;
            case sbyte int8:
                literal = PredicateLiteral.Integer(new BigInteger(int8));
                return true;
            case BigInteger integer:
                literal = PredicateLiteral.Integer(integer);
                return true;
            case decimal exactDecimal:
                literal = PredicateLiteral.Decimal(exactDecimal);
                return true;
            case PredicateDecimal exactDecimal:
                literal = PredicateLiteral.Decimal(exactDecimal);
                return true;
            case string text:
                literal = PredicateLiteral.String(text);
                return true;
            case Enum enumValue when Enum.GetName(enumValue.GetType(), enumValue) is { } memberName:
                literal = PredicateLiteral.Enum(enumValue.GetType().Name, memberName);
                return true;
            case JsonElement element:
                return TryCreateJsonLiteral(element, out literal);
            default:
                literal = null!;
                return false;
        }
    }

    private static bool TryCreateJsonLiteral(JsonElement value, out PredicateLiteral literal)
    {
        switch (value.ValueKind)
        {
            case JsonValueKind.Null:
                literal = PredicateLiteral.Null;
                return true;
            case JsonValueKind.True:
            case JsonValueKind.False:
                literal = PredicateLiteral.Boolean(value.GetBoolean());
                return true;
            case JsonValueKind.String:
                literal = PredicateLiteral.String(value.GetString()!);
                return true;
            case JsonValueKind.Number:
            {
                var text = value.GetRawText();
                if (text.Length > MaxNumberLiteralLength)
                {
                    break;
                }

                if (BigInteger.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var integer))
                {
                    literal = PredicateLiteral.Integer(integer);
                    return true;
                }

                if (PredicateDecimal.TryParse(text, out var exactDecimal))
                {
                    literal = PredicateLiteral.Decimal(exactDecimal);
                    return true;
                }

                break;
            }
        }

        literal = null!;
        return false;
    }
}
