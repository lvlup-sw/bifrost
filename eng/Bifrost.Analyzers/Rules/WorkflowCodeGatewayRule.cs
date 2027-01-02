// =============================================================================
// <copyright file="WorkflowCodeGatewayRule.cs" company="Levelup Software">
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
/// Enforces U-12 by rejecting direct calls or method references to workflow-code execution
/// entry points outside their declared canonical gateways. Symbols and owners belonging to
/// sibling scoped projects that the active compilation does not reference are skipped cleanly,
/// while unresolvable names in referenced projects report configuration errors.
/// </summary>
internal static class WorkflowCodeGatewayRule
{
    /// <summary>Registers the workflow-code gateway rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        RuleReporter reporter,
        List<string> problems)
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
        if (restrictions.All(static restriction => restriction.Patterns.IsEmpty))
        {
            return;
        }

        start.RegisterOperationAction(
            context => Check(context, ((IInvocationOperation)context.Operation).TargetMethod, restrictions, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => Check(context, ((IMethodReferenceOperation)context.Operation).Method, restrictions, reporter),
            OperationKind.MethodReference);
    }

    private static Resolved ResolveRestriction(
        Compilation compilation,
        Restriction restriction,
        RuleScope scope,
        List<string> problems)
    {
        if (restriction.Symbols.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' has a restriction that lists no symbols");
        }

        var patternBuilder = ImmutableArray.CreateBuilder<SymbolPattern>(restriction.Symbols.Length);
        foreach (var symbolText in restriction.Symbols)
        {
            ResolveSymbol(compilation, symbolText, scope, patternBuilder, problems);
        }

        foreach (var owner in restriction.Owners)
        {
            ValidateOwner(compilation, owner, scope, problems);
        }

        return new Resolved(
            patternBuilder.ToImmutable(),
            new HashSet<string>(restriction.Owners, StringComparer.Ordinal),
            restriction.Owners.IsEmpty ? "no type" : string.Join(" or ", restriction.Owners),
            restriction.EntryPoint);
    }

    private static void ResolveSymbol(
        Compilation compilation,
        string symbolText,
        RuleScope scope,
        ImmutableArray<SymbolPattern>.Builder patterns,
        List<string> problems)
    {
        var resolved = SymbolPattern.Resolve(compilation, symbolText);
        if (resolved is not null)
        {
            patterns.Add(resolved);
            return;
        }

        var dot = symbolText.LastIndexOf('.');
        var typeName = dot > 0 ? symbolText.Substring(0, dot) : symbolText;
        if (TypeNames.BelongsToUnreferencedOrOpaqueScopedProject(compilation, scope, typeName))
        {
            return;
        }

        problems.Add("rule '" + scope.Id + "' names restricted symbol '" + symbolText + "', which does not resolve in this project");
    }

    private static void ValidateOwner(
        Compilation compilation,
        string owner,
        RuleScope scope,
        List<string> problems)
    {
        if (!compilation.GetTypesByMetadataName(owner).IsEmpty
            || TypeNames.BelongsToUnreferencedOrOpaqueScopedProject(compilation, scope, owner))
        {
            return;
        }

        problems.Add("rule '" + scope.Id + "' names owner type '" + owner + "', which does not resolve in this project");
    }

    private static void Check(
        OperationAnalysisContext context,
        ISymbol? used,
        ImmutableArray<Resolved> restrictions,
        RuleReporter reporter)
    {
        if (used is null)
        {
            return;
        }

        if (IsClosedOutcomeThrow(context.ContainingSymbol, used))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.WorkflowCodeGateway,
                context.Operation.Syntax.GetLocation(),
                "WorkflowCodeFailure.Throw()",
                "closed workflow transition methods",
                "a closed review or failed outcome value (U-12)");
            return;
        }

        foreach (var restriction in restrictions)
        {
            var pattern = FindMatch(restriction.Patterns, used);
            if (pattern is null || TypeNames.EnclosingIn(context.ContainingSymbol, restriction.Owners) is not null)
            {
                continue;
            }

            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.WorkflowCodeGateway,
                context.Operation.Syntax.GetLocation(),
                pattern.Text,
                restriction.OwnerText,
                restriction.EntryPoint);
            return;
        }
    }

    private static bool IsClosedOutcomeThrow(ISymbol? containing, ISymbol used)
    {
        if (used is not IMethodSymbol target
            || target.Name != "Throw"
            || target.ContainingType is not { Name: "WorkflowCodeFailure" }
            || containing is not IMethodSymbol caller)
        {
            return false;
        }

        return IsClosedTransitionReturnType(UnwrapAsyncReturnType(caller.ReturnType));
    }

    private static ITypeSymbol UnwrapAsyncReturnType(ITypeSymbol type)
    {
        if (type is INamedTypeSymbol named
            && named.IsGenericType
            && named.TypeArguments.Length == 1
            && named.Name is "Task" or "ValueTask")
        {
            return named.TypeArguments[0];
        }

        return type;
    }

    private static bool IsClosedTransitionReturnType(ITypeSymbol type) =>
        type is INamedTypeSymbol named
        && named.Name is "EmbeddedKernelDecision" or "StepPlan" or "WorkflowCodeOutcome";

    private static SymbolPattern? FindMatch(ImmutableArray<SymbolPattern> patterns, ISymbol used)
    {
        foreach (var pattern in patterns)
        {
            if (pattern.Matches(used) || MatchesImplementedInterface(pattern, used))
            {
                return pattern;
            }
        }

        return null;
    }

    private static bool MatchesImplementedInterface(SymbolPattern pattern, ISymbol used)
    {
        if (used is not IMethodSymbol method || method.ContainingType is not { TypeKind: not TypeKind.Interface } containing)
        {
            return false;
        }

        foreach (var iface in containing.AllInterfaces)
        {
            if (MatchesInterfaceMember(pattern, containing, iface, method))
            {
                return true;
            }
        }

        return false;
    }

    private static bool MatchesInterfaceMember(
        SymbolPattern pattern,
        INamedTypeSymbol containing,
        INamedTypeSymbol iface,
        IMethodSymbol method)
    {
        foreach (var member in iface.GetMembers(method.Name))
        {
            var impl = containing.FindImplementationForInterfaceMember(member);
            if (SymbolEqualityComparer.Default.Equals(impl, method) && pattern.Matches(member))
            {
                return true;
            }
        }

        return false;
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
