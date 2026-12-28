// =============================================================================
// <copyright file="RawPersistenceRule.cs" company="Levelup Software">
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
/// BFI001 (U-10): a restricted persistence symbol is used outside its declared owner.
/// Like BF120 it inspects operations, so a call, a construction, a property read and a
/// method group converted to a delegate all count. The owners are exact types from the
/// scope file; code nested inside an owner is the owner, and nothing else is.
/// </summary>
internal static class RawPersistenceRule
{
    /// <summary>Registers the rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        if (scope.Restrictions.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' is active but lists no restrictions");
            return;
        }

        var builder = ImmutableArray.CreateBuilder<Resolved>(scope.Restrictions.Length);
        foreach (var restriction in scope.Restrictions)
        {
            builder.Add(ResolveRestriction(start.Compilation, restriction, scope, problems));
        }

        var restrictions = builder.ToImmutable();
        if (restrictions.All(restriction => restriction.Patterns.IsEmpty))
        {
            return;
        }

        start.RegisterOperationAction(
            context => Check(context, ((IInvocationOperation)context.Operation).TargetMethod, restrictions, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => Check(context, ((IMethodReferenceOperation)context.Operation).Method, restrictions, reporter),
            OperationKind.MethodReference);
        start.RegisterOperationAction(
            context => Check(context, ((IObjectCreationOperation)context.Operation).Constructor, restrictions, reporter),
            OperationKind.ObjectCreation);
        start.RegisterOperationAction(
            context => Check(context, ((IPropertyReferenceOperation)context.Operation).Property, restrictions, reporter),
            OperationKind.PropertyReference);
    }

    private static Resolved ResolveRestriction(Compilation compilation, Restriction restriction, RuleScope scope, List<string> problems)
    {
        if (restriction.Symbols.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' has a restriction that lists no symbols");
        }

        var patternBuilder = ImmutableArray.CreateBuilder<SymbolPattern>(restriction.Symbols.Length);
        foreach (var symbolText in restriction.Symbols)
        {
            var resolved = SymbolPattern.Resolve(compilation, symbolText);
            if (resolved is null)
            {
                problems.Add("rule '" + scope.Id + "' names restricted symbol '" + symbolText + "', which does not resolve in this project");
            }
            else
            {
                patternBuilder.Add(resolved);
            }
        }

        foreach (var owner in restriction.Owners)
        {
            if (compilation.GetTypesByMetadataName(owner).IsEmpty
                && !TypeNames.BelongsToUnreferencedScopedProject(compilation, scope, owner))
            {
                problems.Add("rule '" + scope.Id + "' names owner type '" + owner + "', which does not resolve in this project");
            }
        }

        return new Resolved(
            patternBuilder.ToImmutable(),
            new HashSet<string>(restriction.Owners, StringComparer.Ordinal),
            restriction.Owners.IsEmpty ? "no type" : string.Join(" or ", restriction.Owners),
            restriction.EntryPoint);
    }

    private static void Check(OperationAnalysisContext context, ISymbol? used, ImmutableArray<Resolved> restrictions, RuleReporter reporter)
    {
        if (used is null)
        {
            return;
        }

        foreach (var restriction in restrictions)
        {
            var pattern = restriction.Patterns.FirstOrDefault(candidate => candidate.Matches(used));
            if (pattern is null || TypeNames.EnclosingIn(context.ContainingSymbol, restriction.Owners) is not null)
            {
                continue;
            }

            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.RawPersistence,
                context.Operation.Syntax.GetLocation(),
                pattern.Text,
                restriction.OwnerText,
                restriction.EntryPoint);
            return;
        }
    }

    private sealed class Resolved
    {
        public Resolved(ImmutableArray<SymbolPattern> patterns, HashSet<string> owners, string ownerText, string entryPoint)
        {
            this.Patterns = patterns;
            this.Owners = owners;
            this.OwnerText = ownerText;
            this.EntryPoint = entryPoint;
        }

        public ImmutableArray<SymbolPattern> Patterns { get; }

        public HashSet<string> Owners { get; }

        public string OwnerText { get; }

        public string EntryPoint { get; }
    }
}
