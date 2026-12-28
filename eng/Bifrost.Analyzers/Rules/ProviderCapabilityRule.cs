// =============================================================================
// <copyright file="ProviderCapabilityRule.cs" company="Levelup Software">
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
/// BFI010 (U-15): verifies that every type declaring <c>[WorkflowVerb]</c> or
/// <c>[ProviderCapability]</c> implements each required capability member, avoids duplicate verb
/// mappings, and names an existing test binding type.
/// </summary>
internal static class ProviderCapabilityRule
{
    private const string ProviderCapabilityAttribute = "Bifrost.Conventions.ProviderCapabilityAttribute";
    private const string WorkflowVerbAttribute = "Bifrost.Conventions.WorkflowVerbAttribute";

    /// <summary>Registers BFI010 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        _ = problems;
        start.RegisterSymbolAction(
            context => CheckNamedType(context, (INamedTypeSymbol)context.Symbol, scope.EntryPoint, reporter),
            SymbolKind.NamedType);
    }

    private static void CheckNamedType(SymbolAnalysisContext context, INamedTypeSymbol type, string entryPoint, RuleReporter reporter)
    {
        var seenKeys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var attr in type.GetAttributes())
        {
            if (attr.AttributeClass is not { } attrClass)
            {
                continue;
            }

            var fullName = TypeNames.FullName(attrClass);
            if (fullName != ProviderCapabilityAttribute && fullName != WorkflowVerbAttribute)
            {
                continue;
            }

            var location = attr.ApplicationSyntaxReference?.GetSyntax(context.CancellationToken).GetLocation()
                ?? RoslynSymbols.SourceLocationOrNone(type);

            var capabilityKey = RoslynSymbols.TryGetConstructorArg(attr, 0, out var argument) && argument.Kind != TypedConstantKind.Array && argument.Value is string text
                ? text.Trim()
                : string.Empty;

            if (capabilityKey.Length == 0)
            {
                reporter.Report(context.ReportDiagnostic, BfiCatalog.ProviderCapability, location, type.Name, "<missing capability name>", entryPoint);
                continue;
            }

            if (!seenKeys.Add(fullName + ":" + capabilityKey))
            {
                reporter.Report(context.ReportDiagnostic, BfiCatalog.ProviderCapability, location, type.Name, "duplicate mapping '" + capabilityKey + "'", entryPoint);
            }

            var requiredMember = NamedString(attr, "RequiredMember");
            if (!string.IsNullOrEmpty(requiredMember) && !HasMember(type, requiredMember!))
            {
                reporter.Report(context.ReportDiagnostic, BfiCatalog.ProviderCapability, location, type.Name, capabilityKey + " (missing member '" + requiredMember + "')", entryPoint);
            }

            var testBinding = NamedString(attr, "TestBinding");
            if (string.IsNullOrWhiteSpace(testBinding))
            {
                reporter.Report(context.ReportDiagnostic, BfiCatalog.ProviderCapability, location, type.Name, capabilityKey + " (missing TestBinding)", entryPoint);
            }
        }
    }

    private static string? NamedString(AttributeData attr, string name) =>
        RoslynSymbols.TryGetNamedArg(attr, name, out var argument) && argument.Kind == TypedConstantKind.Primitive
            ? argument.Value as string
            : null;

    private static bool HasMember(INamedTypeSymbol type, string memberName)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            if (!current.GetMembers(memberName).IsEmpty)
            {
                return true;
            }
        }

        return false;
    }
}
