// =============================================================================
// <copyright file="ClosedOutcomeRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI009 (U-19): a switch consumes a closed outcome through a fallback, which would hide
/// a case added later. A closed outcome is a type that carries
/// <c>[ClosedOutcome]</c> or that the scope file names.
/// </summary>
/// <remarks>
/// For a closed class or interface every catch-all arm (<c>_</c>, <c>default</c>,
/// <c>var x</c> or the type itself without a guard) is rejected: consumers call its
/// required <c>Match</c>. For a closed enum the compiler already requires an arm for
/// unnamed values, so one catch-all is allowed only when it throws and every named
/// member has its own arm. A switch statement over a closed enum that omits a member
/// falls through silently, so it is rejected as well.
/// </remarks>
internal static class ClosedOutcomeRule
{
    /// <summary>The metadata name of the closed outcome marker.</summary>
    public const string MarkerAttribute = "Bifrost.Conventions.ClosedOutcomeAttribute";

    /// <summary>Registers the rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var closed = new HashSet<string>(scope.ClosedOutcomes, StringComparer.Ordinal);
        foreach (var name in scope.ClosedOutcomes)
        {
            if (start.Compilation.GetTypesByMetadataName(name).IsEmpty && !BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names closed outcome '" + name + "', which does not resolve in this project");
            }
        }

        start.RegisterOperationAction(context => CheckExpression(context, closed, scope.EntryPoint, reporter), OperationKind.SwitchExpression);
        start.RegisterOperationAction(context => CheckStatement(context, closed, scope.EntryPoint, reporter), OperationKind.Switch);
    }

    private static bool BelongsToUnreferencedScopedProject(Compilation compilation, RuleScope scope, string metadataName) =>
        scope.Projects.Any(project =>
            !string.Equals(project, compilation.AssemblyName, StringComparison.Ordinal)
            && !compilation.ReferencedAssemblyNames.Any(reference => string.Equals(reference.Name, project, StringComparison.Ordinal))
            && metadataName.StartsWith(project + ".", StringComparison.Ordinal));

    private static void CheckExpression(OperationAnalysisContext context, HashSet<string> closed, string entryPoint, RuleReporter reporter)
    {
        var switchExpression = (ISwitchExpressionOperation)context.Operation;
        var outcome = ClosedType(switchExpression.Value.Type, closed);
        if (outcome is null)
        {
            return;
        }

        var covered = new HashSet<object>();
        foreach (var arm in switchExpression.Arms.Where(arm => IsUnguarded(arm.Guard)))
        {
            CollectConstants(arm.Pattern, covered);
        }

        foreach (var arm in switchExpression.Arms.Where(arm => IsUnguarded(arm.Guard) && IsCatchAll(arm.Pattern, outcome)))
        {
            var missing = Missing(outcome, covered);
            if (outcome.TypeKind == TypeKind.Enum && missing.Count == 0 && Unwrap(arm.Value) is IThrowOperation)
            {
                continue;
            }

            reporter.Report(context.ReportDiagnostic, BfiCatalog.ClosedOutcome, arm.Pattern.Syntax.GetLocation(), arm.Pattern.Syntax.ToString(), Describe(outcome, missing), entryPoint);
        }
    }

    private static void CheckStatement(OperationAnalysisContext context, HashSet<string> closed, string entryPoint, RuleReporter reporter)
    {
        var switchStatement = (ISwitchOperation)context.Operation;
        var outcome = ClosedType(switchStatement.Value.Type, closed);
        if (outcome is null)
        {
            return;
        }

        var covered = new HashSet<object>();
        var fallbacks = new List<(ICaseClauseOperation Clause, ISwitchCaseOperation Section)>();
        foreach (var section in switchStatement.Cases)
        {
            foreach (var clause in section.Clauses)
            {
                switch (clause)
                {
                    case IDefaultCaseClauseOperation:
                        fallbacks.Add((clause, section));
                        break;
                    case ISingleValueCaseClauseOperation { Value.ConstantValue: { HasValue: true, Value: { } value } }:
                        covered.Add(value);
                        break;
                    case IPatternCaseClauseOperation pattern when IsUnguarded(pattern.Guard) && IsCatchAll(pattern.Pattern, outcome):
                        fallbacks.Add((clause, section));
                        break;
                    case IPatternCaseClauseOperation pattern when IsUnguarded(pattern.Guard):
                        CollectConstants(pattern.Pattern, covered);
                        break;
                }
            }
        }

        var missing = Missing(outcome, covered);
        foreach (var (clause, section) in fallbacks)
        {
            if (outcome.TypeKind == TypeKind.Enum && missing.Count == 0 && section.Body.Length == 1 && Unwrap(section.Body[0]) is IThrowOperation)
            {
                continue;
            }

            reporter.Report(context.ReportDiagnostic, BfiCatalog.ClosedOutcome, clause.Syntax.GetLocation(), clause.Syntax.ToString(), Describe(outcome, missing), entryPoint);
        }

        if (fallbacks.Count == 0 && outcome.TypeKind == TypeKind.Enum && missing.Count > 0)
        {
            reporter.Report(context.ReportDiagnostic, BfiCatalog.ClosedOutcome, switchStatement.Syntax.GetLocation(), "switch without a case for each member", Describe(outcome, missing), entryPoint);
        }
    }

    private static bool IsUnguarded(IOperation? guard) =>
        guard is null || guard.ConstantValue is { HasValue: true, Value: true };

    private static INamedTypeSymbol? ClosedType(ITypeSymbol? type, HashSet<string> closed)
    {
        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable)
        {
            type = nullable.TypeArguments[0];
        }

        if (type is not INamedTypeSymbol named)
        {
            return null;
        }

        var definition = named.OriginalDefinition;
        return closed.Contains(TypeNames.FullName(definition)) || TypeNames.Attribute(definition, MarkerAttribute) is not null ? definition : null;
    }

    private static bool IsCatchAll(IPatternOperation pattern, INamedTypeSymbol outcome) => pattern switch
    {
        IDiscardPatternOperation => true,
        IDeclarationPatternOperation declaration => declaration.MatchesNull || SameType(declaration.MatchedType, outcome),
        ITypePatternOperation typePattern => SameType(typePattern.MatchedType, outcome),
        IRecursivePatternOperation recursive =>
            (recursive.MatchedType is null || SameType(recursive.MatchedType, outcome)) &&
            recursive.DeconstructionSubpatterns.Length == 0 &&
            recursive.PropertySubpatterns.Length == 0,
        IBinaryPatternOperation { OperatorKind: BinaryOperatorKind.Or } binary => IsCatchAll(binary.LeftPattern, outcome) || IsCatchAll(binary.RightPattern, outcome),
        _ => false,
    };

    private static bool SameType(ITypeSymbol? matched, INamedTypeSymbol outcome) =>
        matched is not null && SymbolEqualityComparer.Default.Equals(matched.OriginalDefinition, outcome);

    private static void CollectConstants(IPatternOperation pattern, HashSet<object> covered)
    {
        if (pattern is IConstantPatternOperation { Value.ConstantValue: { HasValue: true, Value: { } value } })
        {
            covered.Add(value);
        }
        else if (pattern is IBinaryPatternOperation { OperatorKind: BinaryOperatorKind.Or } binary)
        {
            CollectConstants(binary.LeftPattern, covered);
            CollectConstants(binary.RightPattern, covered);
        }
    }

    private static List<string> Missing(INamedTypeSymbol outcome, HashSet<object> covered) =>
        outcome.TypeKind != TypeKind.Enum
            ? new List<string>()
            : outcome.GetMembers().OfType<IFieldSymbol>()
                .Where(field => field.HasConstantValue && field.ConstantValue is not null && !covered.Contains(field.ConstantValue))
                .Select(field => field.Name)
                .ToList();

    private static string Describe(INamedTypeSymbol outcome, List<string> missing) =>
        "'" + outcome.ToDisplayString() + "'" + (missing.Count == 0 ? string.Empty : " (no arm for " + string.Join(", ", missing) + ")");

    private static IOperation Unwrap(IOperation operation)
    {
        while (true)
        {
            switch (operation)
            {
                case IConversionOperation conversion:
                    operation = conversion.Operand;
                    break;
                case IExpressionStatementOperation statement:
                    operation = statement.Operation;
                    break;
                default:
                    return operation;
            }
        }
    }
}
