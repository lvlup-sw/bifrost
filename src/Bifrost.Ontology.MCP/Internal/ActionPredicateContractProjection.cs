// =============================================================================
// <copyright file="ActionPredicateContractProjection.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

using Bifrost.Contracts.Generated;
using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.MCP.Internal;

/// <summary>
/// Projects the runtime predicate model onto the canonical generated
/// <c>Bifrost.Contracts.Generated</c> action-predicate wire contracts.
/// </summary>
internal static class ActionPredicateContractProjection
{
    internal static ActionRequirementV1 Requirement(ActionPrecondition requirement) =>
        new()
        {
            Predicate = Predicate(requirement.Predicate),
            Expression = requirement.Expression,
            Strength = requirement.Strength == ConstraintStrength.Hard
                ? ActionRequirementStrengthV1.Hard
                : ActionRequirementStrengthV1.Soft,
            Description = requirement.Description,
        };

    internal static ActionGuaranteeV1 Guarantee(ActionGuarantee guarantee) =>
        new()
        {
            Predicate = Predicate(guarantee.Predicate),
            Expression = guarantee.Expression,
            Description = guarantee.Description,
        };

    internal static ActionPredicateV1 Predicate(ActionPredicate predicate) => predicate switch
    {
        ConstantActionPredicate { Value: true } => new ActionTruePredicateV1(),
        ConstantActionPredicate => new ActionFalsePredicateV1(),
        PropertyComparisonPredicate comparison => new ActionPropertyComparisonPredicateV1
        {
            Property = Property(comparison.PropertyReference),
            Operator = Operator(comparison.Operator),
            Value = Literal(comparison.Value),
        },
        LinkExistsPredicate link => new ActionLinkExistsPredicateV1 { LinkName = link.LinkName },
        RelationHoldsPredicate relation => new ActionRelationHoldsPredicateV1
        {
            RelationName = relation.RelationName,
            LinkPath = relation.LinkPath,
        },
        AllPredicate all => new ActionAllPredicateV1
        {
            Predicates = all.Operands.Select(Predicate).ToArray(),
        },
        AnyPredicate any => new ActionAnyPredicateV1
        {
            Predicates = any.Operands.Select(Predicate).ToArray(),
        },
        NotPredicate not => new ActionNotPredicateV1 { Predicate = Predicate(not.Operand) },
        CustomPredicate custom => new ActionCustomPredicateV1
        {
            EvaluatorKey = custom.EvaluatorKey,
            Arguments = custom.Arguments.Select(Literal).ToArray(),
            ReadSet = custom.ReadSet.Select(Resource).ToArray(),
        },
        _ => throw new InvalidOperationException(
            $"Unknown action predicate runtime type '{predicate.GetType().FullName}'."),
    };

    internal static ImmutableArray<ActionAuthorizationRequirement> MandatoryRelations(
        IEnumerable<ActionPrecondition> requirements)
    {
        var relations = new SortedDictionary<string, ActionAuthorizationRequirement>(StringComparer.Ordinal);
        foreach (var requirement in requirements.Where(item => item.Strength == ConstraintStrength.Hard))
        {
            foreach (var pair in MandatoryRelations(requirement.Predicate))
            {
                relations[pair.Key] = pair.Value;
            }
        }

        return relations.Values.ToImmutableArray();
    }

    private static IReadOnlyDictionary<string, ActionAuthorizationRequirement> MandatoryRelations(
        ActionPredicate predicate) => predicate switch
    {
        RelationHoldsPredicate relation => new Dictionary<string, ActionAuthorizationRequirement>(StringComparer.Ordinal)
        {
            [relation.CanonicalToken] = new(relation.RelationName, relation.LinkPath),
        },
        AllPredicate all => UnionMandatoryRelations(all),
        AnyPredicate any => IntersectMandatoryRelations(any),
        _ => ImmutableDictionary<string, ActionAuthorizationRequirement>.Empty,
    };

    private static Dictionary<string, ActionAuthorizationRequirement> UnionMandatoryRelations(AllPredicate all)
    {
        var union = new Dictionary<string, ActionAuthorizationRequirement>(StringComparer.Ordinal);
        foreach (var operand in all.Operands)
        {
            foreach (var pair in MandatoryRelations(operand))
            {
                union[pair.Key] = pair.Value;
            }
        }

        return union;
    }

    private static IReadOnlyDictionary<string, ActionAuthorizationRequirement> IntersectMandatoryRelations(AnyPredicate any)
    {
        if (any.Operands.IsEmpty)
        {
            return ImmutableDictionary<string, ActionAuthorizationRequirement>.Empty;
        }

        var intersection = MandatoryRelations(any.Operands[0])
            .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);
        foreach (var operand in any.Operands.Skip(1))
        {
            RemoveMissingKeys(intersection, MandatoryRelations(operand));
        }

        return intersection;
    }

    private static void RemoveMissingKeys(
        Dictionary<string, ActionAuthorizationRequirement> intersection,
        IReadOnlyDictionary<string, ActionAuthorizationRequirement> branch)
    {
        List<string>? toRemove = null;
        foreach (var key in intersection.Keys)
        {
            if (!branch.ContainsKey(key))
            {
                (toRemove ??= new List<string>()).Add(key);
            }
        }

        if (toRemove is null)
        {
            return;
        }

        for (var i = 0; i < toRemove.Count; i++)
        {
            intersection.Remove(toRemove[i]);
        }
    }

    private static ActionPropertyReferenceV1 Property(PredicatePropertyReference property) =>
        new()
        {
            Name = property.Name,
            ScalarKind = ScalarKind(property.ScalarKind),
            IsNullable = property.IsNullable,
            EnumTypeName = property.EnumTypeName,
        };

    private static ActionPredicateScalarKindV1 ScalarKind(PredicateScalarKind kind) => kind switch
    {
        PredicateScalarKind.Boolean => ActionPredicateScalarKindV1.Boolean,
        PredicateScalarKind.Integer => ActionPredicateScalarKindV1.Integer,
        PredicateScalarKind.Decimal => ActionPredicateScalarKindV1.Decimal,
        PredicateScalarKind.String => ActionPredicateScalarKindV1.String,
        PredicateScalarKind.Enum => ActionPredicateScalarKindV1.Enum,
        PredicateScalarKind.Symbol => ActionPredicateScalarKindV1.Symbol,
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Unknown predicate scalar kind."),
    };

    private static ActionComparisonOperatorV1 Operator(PredicateComparisonOperator comparison) => comparison switch
    {
        PredicateComparisonOperator.Equal => ActionComparisonOperatorV1.Equal,
        PredicateComparisonOperator.NotEqual => ActionComparisonOperatorV1.NotEqual,
        PredicateComparisonOperator.LessThan => ActionComparisonOperatorV1.LessThan,
        PredicateComparisonOperator.LessThanOrEqual => ActionComparisonOperatorV1.LessThanOrEqual,
        PredicateComparisonOperator.GreaterThan => ActionComparisonOperatorV1.GreaterThan,
        PredicateComparisonOperator.GreaterThanOrEqual => ActionComparisonOperatorV1.GreaterThanOrEqual,
        _ => throw new ArgumentOutOfRangeException(nameof(comparison), comparison, "Unknown predicate comparison."),
    };

    private static ActionLiteralV1 Literal(PredicateLiteral literal) => literal.Kind switch
    {
        PredicateLiteralKind.Null => new ActionNullLiteralV1(),
        PredicateLiteralKind.Boolean => new ActionBooleanLiteralV1 { Value = literal.BooleanValue },
        PredicateLiteralKind.Integer => new ActionIntegerLiteralV1 { Value = literal.CanonicalValue },
        PredicateLiteralKind.Decimal => new ActionDecimalLiteralV1 { Value = literal.CanonicalValue },
        PredicateLiteralKind.String => new ActionStringLiteralV1 { Value = literal.CanonicalValue },
        PredicateLiteralKind.Enum => new ActionEnumLiteralV1 { TypeName = literal.TypeName!, MemberName = literal.EnumMemberName },
        PredicateLiteralKind.Symbol => new ActionSymbolLiteralV1 { Value = literal.CanonicalValue },
        _ => throw new ArgumentOutOfRangeException(nameof(literal), literal.Kind, "Unknown predicate literal kind."),
    };

    private static ActionResourceV1 Resource(ActionResource resource) => resource.Kind switch
    {
        ActionResourceKind.Property => new ActionPropertyResourceV1 { Name = resource.Name },
        ActionResourceKind.Link => new ActionLinkResourceV1 { Name = resource.Name },
        ActionResourceKind.Event => new ActionEventResourceV1 { Name = resource.Name },
        ActionResourceKind.External => new ActionExternalResourceV1 { Name = resource.Name },
        _ => throw new ArgumentOutOfRangeException(nameof(resource), resource.Kind, "Unknown action resource kind."),
    };
}
