// =============================================================================
// <copyright file="ContentCheckedReplayRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI016 (U-17): rejects replayable store entrypoints accepting bare <c>string</c> or <c>Guid</c>
/// idempotency/operation keys instead of <c>ContentCheckedOperation&lt;TDecision&gt;</c> or
/// <c>IdentityOnlyOperation</c>.
/// </summary>
internal static class ContentCheckedReplayRule
{
    private const string ReplayBoundaryAttribute = "Bifrost.Conventions.ReplayBoundaryAttribute";

    private static readonly ImmutableArray<string> ReplayKeyNames = ImmutableArray.Create(
        "operationKey",
        "idempotencyKey",
        "dedupKey",
        "requestKey",
        "replayKey");

    /// <summary>Registers BFI016 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var boundaries = new HashSet<string>(scope.Boundaries, StringComparer.Ordinal);
        foreach (var name in scope.Boundaries)
        {
            if (start.Compilation.GetTypesByMetadataName(name).IsEmpty
                && !TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names replay boundary '" + name + "', which does not resolve in this project");
            }
        }

        start.RegisterSymbolAction(
            context => CheckMethod(context, (IMethodSymbol)context.Symbol, boundaries, scope.EntryPoint, reporter),
            SymbolKind.Method);
    }

    private static void CheckMethod(
        SymbolAnalysisContext context,
        IMethodSymbol method,
        HashSet<string> boundaries,
        string entryPoint,
        RuleReporter reporter)
    {
        if (method.IsImplicitlyDeclared
            || method.DeclaredAccessibility == Accessibility.Private
            || method.MethodKind != MethodKind.Ordinary)
        {
            return;
        }

        var inBoundary = TypeNames.EnclosingIn(method, boundaries) is not null
            || TypeNames.Attribute(method, ReplayBoundaryAttribute) is not null
            || (method.ContainingType is { } containing && TypeNames.Attribute(containing, ReplayBoundaryAttribute) is not null);
        if (!inBoundary)
        {
            return;
        }

        foreach (var param in method.Parameters)
        {
            if (!IsBareReplayKey(param))
            {
                continue;
            }

            var location = param.Locations.FirstOrDefault() ?? Location.None;
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.ContentCheckedReplay,
                location,
                param.Type.ToDisplayString() + " " + param.Name,
                method.ToDisplayString(SymbolDisplayFormat.CSharpShortErrorMessageFormat),
                entryPoint);
        }
    }

    private static bool IsBareReplayKey(IParameterSymbol parameter)
    {
        var nameMatches = ReplayKeyNames.Any(k => string.Equals(parameter.Name, k, StringComparison.OrdinalIgnoreCase))
            || parameter.Name.EndsWith("OperationKey", StringComparison.OrdinalIgnoreCase)
            || parameter.Name.EndsWith("IdempotencyKey", StringComparison.OrdinalIgnoreCase);
        if (!nameMatches)
        {
            return false;
        }

        var type = parameter.Type;
        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable)
        {
            type = nullable.TypeArguments[0];
        }

        return type.SpecialType == SpecialType.System_String
            || (type is INamedTypeSymbol named && TypeNames.FullName(named) == "System.Guid");
    }
}
