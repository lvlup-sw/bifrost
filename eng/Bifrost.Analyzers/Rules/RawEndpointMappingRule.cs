// =============================================================================
// <copyright file="RawEndpointMappingRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI017 (U-10, U-15): bans raw <c>EndpointRouteBuilderExtensions.MapGet/MapPost/MapPut/MapDelete/MapMethods</c>
/// calls outside typed authenticated route builders (<c>MapPeerAuthenticatedPost</c>,
/// <c>MapWorkerAuthenticatedPost</c>, <c>MapOperatorRoute</c>, <c>MapExplicitlyPublicHealth</c>).
/// </summary>
internal static class RawEndpointMappingRule
{
    private static readonly ImmutableHashSet<string> BannedMethods = ImmutableHashSet.Create(
        StringComparer.Ordinal,
        "MapGet",
        "MapPost",
        "MapPut",
        "MapDelete",
        "MapMethods");

    private static readonly ImmutableHashSet<string> AllowedBuilderMethods = ImmutableHashSet.Create(
        StringComparer.Ordinal,
        "MapPeerAuthenticatedPost",
        "MapWorkerAuthenticatedPost",
        "MapOperatorRoute",
        "MapExplicitlyPublicHealth");

    /// <summary>Registers BFI017 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = problems;
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, owners, symbols, scope.EntryPoint, reporter),
            OperationKind.Invocation);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> owners,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        var method = invocation.TargetMethod;
        if (!BannedMethods.Contains(method.Name))
        {
            return;
        }

        if (!BfiSymbolCache.IsOriginal(method.ContainingType, symbols.EndpointRouteBuilderExtensions)
            && method.ContainingType.Name != "EndpointRouteBuilderExtensions")
        {
            return;
        }

        if (TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        if (context.ContainingSymbol is IMethodSymbol enclosingMethod && AllowedBuilderMethods.Contains(enclosingMethod.Name))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.RawEndpointMapping,
            invocation.Syntax.GetLocation(),
            "EndpointRouteBuilderExtensions." + method.Name,
            context.ContainingSymbol?.Name ?? "route mapping",
            entryPoint);
    }
}
