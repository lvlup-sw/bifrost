// =============================================================================
// <copyright file="BoundedWriterRule.cs" company="Levelup Software">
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
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI006 (U-14): capacity-consuming execution, direct lane dispatch, or bounded writer entry
/// without a pool-matched <c>SlotReservation</c> or <c>AllocatorAdmissionReceipt</c> outside its owner.
/// </summary>
internal static class BoundedWriterRule
{
    /// <summary>Registers BFI006 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        var receipts = new HashSet<string>(scope.Receipts, StringComparer.Ordinal);
        var restricted = ImmutableArray.CreateBuilder<SymbolPattern>();
        foreach (var text in scope.Symbols)
        {
            var resolved = SymbolPattern.Resolve(start.Compilation, text);
            if (resolved is null)
            {
                problems.Add("rule '" + scope.Id + "' names bounded-writer symbol '" + text + "', which does not resolve in this project");
            }
            else
            {
                restricted.Add(resolved);
            }
        }

        var patterns = restricted.ToImmutable();
        if (patterns.IsEmpty)
        {
            return;
        }

        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, owners, receipts, patterns, scope.EntryPoint, reporter),
            OperationKind.Invocation);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> owners,
        HashSet<string> receipts,
        ImmutableArray<SymbolPattern> patterns,
        string entryPoint,
        RuleReporter reporter)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        var matched = patterns.FirstOrDefault(p => p.Matches(invocation.TargetMethod));
        if (matched is null)
        {
            return;
        }

        if (receipts.Count > 0 && invocation.Arguments.Any(a => a.Parameter?.Type is INamedTypeSymbol named && receipts.Contains(TypeNames.FullName(named))))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BoundedWriter,
            invocation.Syntax.GetLocation(),
            matched.Text,
            context.ContainingSymbol?.ContainingType?.Name ?? "caller",
            entryPoint);
    }
}
