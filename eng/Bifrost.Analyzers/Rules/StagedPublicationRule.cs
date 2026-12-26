// =============================================================================
// <copyright file="StagedPublicationRule.cs" company="Levelup Software">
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
/// BFI003 (U-11): direct dispatch, gate activation, wake publication, or external acknowledgement
/// from a staging path without passing a committed post-commit receipt
/// (<c>CommitReceipt</c>, <c>CommittedMoveReceipt</c>, <c>AuthorizedEscrowCertificate</c>).
/// </summary>
internal static class StagedPublicationRule
{
    /// <summary>Registers BFI003 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var stagingTypes = new HashSet<string>(scope.StagingTypes, StringComparer.Ordinal);
        var receipts = new HashSet<string>(scope.Receipts, StringComparer.Ordinal);
        var publishers = ImmutableArray.CreateBuilder<SymbolPattern>();
        foreach (var text in scope.Symbols)
        {
            var resolved = SymbolPattern.Resolve(start.Compilation, text);
            if (resolved is null)
            {
                problems.Add("rule '" + scope.Id + "' names publisher symbol '" + text + "', which does not resolve in this project");
            }
            else
            {
                publishers.Add(resolved);
            }
        }

        foreach (var name in scope.StagingTypes)
        {
            if (start.Compilation.GetTypesByMetadataName(name).IsEmpty
                && !TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names staging type '" + name + "', which does not resolve in this project");
            }
        }

        var patterns = publishers.ToImmutable();
        if (patterns.IsEmpty)
        {
            return;
        }

        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, stagingTypes, receipts, patterns, scope.EntryPoint, reporter),
            OperationKind.Invocation);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> stagingTypes,
        HashSet<string> receipts,
        ImmutableArray<SymbolPattern> patterns,
        string entryPoint,
        RuleReporter reporter)
    {
        var matched = patterns.FirstOrDefault(p => p.Matches(invocation.TargetMethod));
        if (matched is null)
        {
            return;
        }

        if (stagingTypes.Count > 0 && TypeNames.EnclosingIn(context.ContainingSymbol, stagingTypes) is null)
        {
            return;
        }

        // Passing a committed receipt satisfies U-11 post-commit publication.
        if (receipts.Count > 0 && HasReceiptArgument(invocation, receipts))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.StagedPublication,
            invocation.Syntax.GetLocation(),
            matched.Text,
            context.ContainingSymbol?.ContainingType?.Name ?? "staging path",
            entryPoint);
    }

    private static bool HasReceiptArgument(IInvocationOperation invocation, HashSet<string> receipts)
    {
        foreach (var arg in invocation.Arguments)
        {
            if (arg.Parameter?.Type is INamedTypeSymbol named && receipts.Contains(TypeNames.FullName(named)))
            {
                return true;
            }
        }

        return false;
    }
}
