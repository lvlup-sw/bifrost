// =============================================================================
// <copyright file="EnlistedCommitRule.cs" company="Levelup Software">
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
/// BFI002 (U-11): an enlisted transaction participant commits, rolls back, extracts the raw
/// underlying transaction, or converts across authority boundaries (<c>CellTransaction</c> &lt;-&gt;
/// <c>DirectoryTransaction</c>).
/// </summary>
internal static class EnlistedCommitRule
{
    private static readonly ImmutableArray<string> DefaultForbiddenMembers = ImmutableArray.Create(
        "Commit",
        "CommitAsync",
        "Rollback",
        "RollbackAsync",
        "Transaction",
        "UnderlyingTransaction",
        "GetDbTransaction");

    /// <summary>Registers BFI002 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var participants = new HashSet<string>(scope.Participants, StringComparer.Ordinal);
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        var symbols = ImmutableArray.CreateBuilder<SymbolPattern>();
        foreach (var text in scope.Symbols)
        {
            var resolved = SymbolPattern.Resolve(start.Compilation, text);
            if (resolved is null)
            {
                problems.Add("rule '" + scope.Id + "' names symbol '" + text + "', which does not resolve in this project");
            }
            else
            {
                symbols.Add(resolved);
            }
        }

        foreach (var name in scope.Participants)
        {
            if (start.Compilation.GetTypesByMetadataName(name).IsEmpty
                && !TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names participant '" + name + "', which does not resolve in this project");
            }
        }

        var patterns = symbols.ToImmutable();
        start.RegisterOperationAction(
            context => CheckOperation(context, ((IInvocationOperation)context.Operation).TargetMethod, participants, owners, patterns, scope.EntryPoint, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => CheckOperation(context, ((IPropertyReferenceOperation)context.Operation).Property, participants, owners, patterns, scope.EntryPoint, reporter),
            OperationKind.PropertyReference);
    }

    private static void CheckOperation(
        OperationAnalysisContext context,
        ISymbol? used,
        HashSet<string> participants,
        HashSet<string> owners,
        ImmutableArray<SymbolPattern> patterns,
        string entryPoint,
        RuleReporter reporter)
    {
        if (used is null || TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        var inParticipant = participants.Count == 0 || TypeNames.EnclosingIn(context.ContainingSymbol, participants) is not null;
        if (!inParticipant)
        {
            return;
        }

        var matched = patterns.FirstOrDefault(p => p.Matches(used));
        if (matched is not null)
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.EnlistedCommit,
                context.Operation.Syntax.GetLocation(),
                matched.Text,
                context.ContainingSymbol?.ContainingType?.Name ?? "enlisted participant",
                entryPoint);
            return;
        }

        if (patterns.IsEmpty && DefaultForbiddenMembers.Contains(used.Name) && IsTransactionType(used.ContainingType))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.EnlistedCommit,
                context.Operation.Syntax.GetLocation(),
                used.ContainingType.Name + "." + used.Name,
                context.ContainingSymbol?.ContainingType?.Name ?? "enlisted participant",
                entryPoint);
        }
    }

    private static bool IsTransactionType(INamedTypeSymbol? type)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            var name = current.Name;
            if (name.IndexOf("Transaction", StringComparison.Ordinal) >= 0)
            {
                return true;
            }
        }

        return false;
    }
}
