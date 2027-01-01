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
/// without a pool-matched <c>SlotReservation</c>, <c>StepDispatchToken</c>, or
/// <c>AllocatorAdmissionReceipt</c> outside its owner.
/// </summary>
internal static class BoundedWriterRule
{
    private readonly struct BoundCheck(
        HashSet<string> owners,
        HashSet<string> receipts,
        ImmutableArray<SymbolPattern> patterns,
        string entryPoint)
    {
        public HashSet<string> Owners { get; } = owners;

        public HashSet<string> Receipts { get; } = receipts;

        public ImmutableArray<SymbolPattern> Patterns { get; } = patterns;

        public string EntryPoint { get; } = entryPoint;
    }

    /// <summary>Registers BFI006 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var checks = ImmutableArray.CreateBuilder<BoundCheck>();
        AddCheck(start.Compilation, scope.Id, scope.Owners, scope.Receipts, scope.Symbols, scope.EntryPoint, checks, problems);
        foreach (var restriction in scope.Restrictions)
        {
            AddCheck(start.Compilation, scope.Id, restriction.Owners, restriction.Receipts, restriction.Symbols, restriction.EntryPoint, checks, problems);
        }

        var compiled = checks.ToImmutable();
        if (compiled.IsEmpty)
        {
            return;
        }

        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, compiled, reporter),
            OperationKind.Invocation);
    }

    private static void AddCheck(
        Compilation compilation,
        string ruleId,
        ImmutableArray<string> ownerNames,
        ImmutableArray<string> receiptNames,
        ImmutableArray<string> symbolNames,
        string entryPoint,
        ImmutableArray<BoundCheck>.Builder checks,
        List<string> problems)
    {
        if (symbolNames.IsEmpty)
        {
            return;
        }

        var restricted = ImmutableArray.CreateBuilder<SymbolPattern>();
        foreach (var text in symbolNames)
        {
            var resolved = SymbolPattern.Resolve(compilation, text);
            if (resolved is null)
            {
                problems.Add("rule '" + ruleId + "' names bounded-writer symbol '" + text + "', which does not resolve in this project");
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

        checks.Add(new BoundCheck(
            new HashSet<string>(ownerNames, StringComparer.Ordinal),
            new HashSet<string>(receiptNames, StringComparer.Ordinal),
            patterns,
            entryPoint));
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        ImmutableArray<BoundCheck> checks,
        RuleReporter reporter)
    {
        foreach (var check in checks)
        {
            CheckSingleBound(context, invocation, check, reporter);
        }
    }

    private static void CheckSingleBound(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        BoundCheck check,
        RuleReporter reporter)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, check.Owners) is not null)
        {
            return;
        }

        var matched = check.Patterns.FirstOrDefault(p => p.Matches(invocation.TargetMethod));
        if (matched is null)
        {
            return;
        }

        if (check.Receipts.Count > 0 && invocation.Arguments.Any(a => a.Parameter?.Type is INamedTypeSymbol named && check.Receipts.Contains(TypeNames.FullName(named))))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BoundedWriter,
            invocation.Syntax.GetLocation(),
            matched.Text,
            context.ContainingSymbol?.ContainingType?.Name ?? "caller",
            check.EntryPoint);
    }
}
