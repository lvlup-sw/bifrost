// =============================================================================
// <copyright file="OutcomeAndTransitionShapeRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI015 (U-19): enforces closed-outcome and canonical-transition shape hygiene across Ring 1:
/// (1) types annotated <c>[CanonicalTransition]</c> may not declare optional <c>{ init; }</c>
/// routing/evidence properties or defaulted primary constructor parameters;
/// (2) multi-case store/planner/ingress outcome enums and sealed outcome hierarchies must carry
/// <c>[ClosedOutcome]</c> unless annotated <c>[OpenProtocolValue(Reason = "...")]</c>.
/// </summary>
internal static class OutcomeAndTransitionShapeRule
{
    private const string CanonicalTransitionAttribute = "Bifrost.Conventions.CanonicalTransitionAttribute";
    private const string OpenProtocolValueAttribute = "Bifrost.Conventions.OpenProtocolValueAttribute";

    /// <summary>Registers BFI015 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        _ = problems;
        var closedNames = new HashSet<string>(scope.ClosedOutcomes, StringComparer.Ordinal);
        start.RegisterSymbolAction(
            context => CheckType(context, (INamedTypeSymbol)context.Symbol, closedNames, scope.EntryPoint, reporter),
            SymbolKind.NamedType);
    }

    private static void CheckType(
        SymbolAnalysisContext context,
        INamedTypeSymbol type,
        HashSet<string> closedNames,
        string entryPoint,
        RuleReporter reporter)
    {
        if (TypeNames.Attribute(type, CanonicalTransitionAttribute) is not null)
        {
            CheckCanonicalTransition(context, type, entryPoint, reporter);
        }

        if (!IsOutcomeCandidate(type)
            || closedNames.Contains(TypeNames.FullName(type))
            || TypeNames.Attribute(type, ClosedOutcomeRule.MarkerAttribute) is not null
            || TypeNames.Attribute(type, OpenProtocolValueAttribute) is not null)
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.OutcomeAndTransitionShape,
            RoslynSymbols.SourceLocationOrNone(type),
            type.Name,
            "multi-case outcome type without [ClosedOutcome]",
            entryPoint);
    }

    private static void CheckCanonicalTransition(
        SymbolAnalysisContext context,
        INamedTypeSymbol type,
        string entryPoint,
        RuleReporter reporter)
    {
        var ctorParamNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var ctor in type.InstanceConstructors.Where(c => !c.IsImplicitlyDeclared && c.DeclaredAccessibility != Accessibility.Private))
        {
            foreach (var param in ctor.Parameters)
            {
                ctorParamNames.Add(param.Name);
                if (!param.HasExplicitDefaultValue)
                {
                    continue;
                }

                reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.OutcomeAndTransitionShape,
                    RoslynSymbols.SourceLocationOrNone(param),
                    param.Name + " = default",
                    type.Name + " ([CanonicalTransition])",
                    entryPoint);
            }
        }

        foreach (var prop in type.GetMembers().OfType<IPropertySymbol>())
        {
            if (prop.IsImplicitlyDeclared || prop.IsStatic)
            {
                continue;
            }

            if (string.Equals(prop.Name, "StagedJson", StringComparison.Ordinal)
                && prop.Type.SpecialType == SpecialType.System_String)
            {
                reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.OutcomeAndTransitionShape,
                    RoslynSymbols.SourceLocationOrNone(prop),
                    "string StagedJson",
                    type.Name + " ([CanonicalTransition])",
                    entryPoint);
                continue;
            }

            if (prop.SetMethod is null || !prop.SetMethod.IsInitOnly || prop.IsRequired || ctorParamNames.Contains(prop.Name))
            {
                continue;
            }

            var location = RoslynSymbols.SourceLocationOrNone(prop);
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.OutcomeAndTransitionShape,
                location,
                prop.Name + " { init; }",
                type.Name + " ([CanonicalTransition])",
                entryPoint);
        }
    }

    private static bool IsOutcomeCandidate(INamedTypeSymbol type)
    {
        if (type.DeclaredAccessibility == Accessibility.Private)
        {
            return false;
        }

        if (type.TypeKind != TypeKind.Enum && !(type.TypeKind == TypeKind.Class && type.IsAbstract))
        {
            return false;
        }

        var name = type.Name;
        return name.EndsWith("Outcome", StringComparison.Ordinal)
            || name.EndsWith("Result", StringComparison.Ordinal)
            || name.EndsWith("Disposition", StringComparison.Ordinal);
    }
}
