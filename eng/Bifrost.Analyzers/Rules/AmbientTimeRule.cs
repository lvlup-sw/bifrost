// =============================================================================
// <copyright file="AmbientTimeRule.cs" company="Levelup Software">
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
/// BFI005 (U-16): designated deterministic code reads ambient time or entropy. The
/// deterministic types and the forbidden symbols (for example <c>System.DateTime.UtcNow</c>,
/// <c>System.Guid.NewGuid</c>, <c>System.Random</c>, <c>System.Diagnostics.Stopwatch</c>,
/// <c>System.TimeProvider.System</c> and <c>System.Environment.TickCount</c>) both come from
/// the scope file. A lambda, local function or nested type inside a designated type is
/// part of it, and a method group such as <c>Guid.NewGuid</c> passed as a delegate counts.
/// </summary>
internal static class AmbientTimeRule
{
    /// <summary>Registers the rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var deterministic = new HashSet<string>(scope.Deterministic, StringComparer.Ordinal);
        if (deterministic.Count == 0)
        {
            problems.Add("rule '" + scope.Id + "' is active but lists no deterministic types");
            return;
        }

        bool anyLocalDeterministic = false;
        foreach (var name in scope.Deterministic)
        {
            if (!start.Compilation.GetTypesByMetadataName(name).IsEmpty)
            {
                anyLocalDeterministic = true;
            }
            else if (!TypeNames.BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names deterministic type '" + name + "', which does not resolve in this project");
            }
        }

        if (scope.Symbols.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' is active but lists no ambient symbols");
            return;
        }

        var patternBuilder = ImmutableArray.CreateBuilder<SymbolPattern>(scope.Symbols.Length);
        foreach (var symbolText in scope.Symbols)
        {
            var resolved = SymbolPattern.Resolve(start.Compilation, symbolText);
            if (resolved is null)
            {
                problems.Add("rule '" + scope.Id + "' names ambient symbol '" + symbolText + "', which does not resolve in this project");
            }
            else
            {
                patternBuilder.Add(resolved);
            }
        }

        var patterns = patternBuilder.ToImmutable();
        if (!anyLocalDeterministic || patterns.IsEmpty)
        {
            return;
        }

        start.RegisterOperationAction(
            context => Check(context, ((IInvocationOperation)context.Operation).TargetMethod, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => Check(context, ((IMethodReferenceOperation)context.Operation).Method, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.MethodReference);
        start.RegisterOperationAction(
            context => Check(context, ((IObjectCreationOperation)context.Operation).Constructor, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.ObjectCreation);
        start.RegisterOperationAction(
            context => Check(context, ((IPropertyReferenceOperation)context.Operation).Property, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.PropertyReference);
        start.RegisterOperationAction(
            context => Check(context, ((IFieldReferenceOperation)context.Operation).Field, deterministic, patterns, scope.EntryPoint, reporter),
            OperationKind.FieldReference);
    }

    private static void Check(
        OperationAnalysisContext context,
        ISymbol? used,
        HashSet<string> deterministic,
        ImmutableArray<SymbolPattern> patterns,
        string entryPoint,
        RuleReporter reporter)
    {
        if (used is null)
        {
            return;
        }

        var pattern = patterns.FirstOrDefault(candidate => candidate.Matches(used));
        var owner = pattern is null ? null : TypeNames.EnclosingIn(context.ContainingSymbol, deterministic);
        if (pattern is null || owner is null)
        {
            return;
        }

        reporter.Report(context.ReportDiagnostic, BfiCatalog.AmbientTime, context.Operation.Syntax.GetLocation(), pattern.Text, TypeNames.FullName(owner), entryPoint);
    }
}
