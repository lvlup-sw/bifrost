// =============================================================================
// <copyright file="UniversalLifecycleAndRetryCeremonyRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI026 (U-21) requires a scope for paired teardown and a policy for retries. The acquisition side of
/// the same contract is checked by BFI011 in <see cref="ResourceOwnership"/>. Both cover all product assemblies.
/// </summary>
internal static class UniversalLifecycleAndRetryCeremonyRule
{
    private const string Primitive = "Bifrost.Conventions.ResourcePrimitiveAttribute";
    private const string GeneratorPrimitive = "Bifrost.Generators.Conventions.ResourcePrimitiveAttribute";
    private const string Policy = "Bifrost.Conventions.RetryPolicyAttribute";

    /// <summary>Gets the empty set of owner lists. Only the two marker attributes establish ownership.</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Gets the empty set of rule settings.</summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Registers BFI026 for one compilation.</summary>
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
        _ = symbols;
        if (!scope.Owners.IsEmpty || !scope.Symbols.IsEmpty || !scope.Restrictions.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' does not accept exemptions in the scope file");
        }

        start.RegisterSyntaxNodeAction(context => CheckFinally(context, reporter), SyntaxKind.FinallyClause);
        start.RegisterSyntaxNodeAction(context => CheckRetry(context, reporter), SyntaxKind.CatchClause);
    }

    private static void CheckFinally(SyntaxNodeAnalysisContext context, RuleReporter reporter)
    {
        var clause = (FinallyClauseSyntax)context.Node;
        var member = context.SemanticModel.GetEnclosingSymbol(clause.SpanStart, context.CancellationToken);
        if (IsDispose(member) || IsPrimitive(member?.ContainingType)
            || context.SemanticModel.GetOperation(clause.Block, context.CancellationToken) is not { } block
            || !HasTeardown(block))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.UniversalLifecycleAndRetryCeremony,
            clause.FinallyKeyword.GetLocation(),
            "try/finally resource teardown",
            ZeroArrowControlFlowRule.Place(clause),
            "using var with a [ResourcePrimitive] scope");
    }

    private static bool IsDispose(ISymbol? member)
    {
        if (member is not IMethodSymbol method)
        {
            return false;
        }

        if (method.Name is "Dispose" or "DisposeAsync")
        {
            return true;
        }

        foreach (var implemented in method.ExplicitInterfaceImplementations)
        {
            if (implemented.Name is "Dispose" or "DisposeAsync")
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Checks the marker, including its source-linked namespace in the schema and generator.</summary>
    /// <param name="owner">The containing type.</param>
    /// <returns>Whether the type owns paired setup and teardown.</returns>
    internal static bool IsPrimitive(INamedTypeSymbol? owner) =>
        owner is not null && (TypeNames.Attribute(owner, Primitive) is not null
            || TypeNames.Attribute(owner, GeneratorPrimitive) is not null
            || TypeNames.Attribute(owner, "Bifrost.Contracts.Conventions.ResourcePrimitiveAttribute") is not null
            || TypeNames.Attribute(owner, "Bifrost.Schema.Conventions.ResourcePrimitiveAttribute") is not null);

    /// <summary>
    /// A release need not be named Dispose. Removing a subscription, restoring state, draining asynchronous work
    /// or invoking a cleanup action all pair an effect with an earlier acquisition. A local declaration, a pure
    /// calculation or logging alone is not teardown. A nested callable owns its own effects.
    /// </summary>
    private static bool HasTeardown(IOperation operation)
    {
        if (operation is IAnonymousFunctionOperation or ILocalFunctionOperation)
        {
            return false;
        }

        if (operation is IEventAssignmentOperation { Adds: false }
            or IAssignmentOperation { Target: IMemberReferenceOperation or IArrayElementReferenceOperation or IParameterReferenceOperation }
            or IIncrementOrDecrementOperation { Target: IMemberReferenceOperation }
            or IAwaitOperation)
        {
            return true;
        }

        if (operation is IInvocationOperation call && IsRelease(call))
        {
            return true;
        }

        foreach (var child in operation.ChildOperations)
        {
            if (HasTeardown(child))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsRelease(IInvocationOperation call)
    {
        var method = call.TargetMethod;
        if (method.MethodKind == MethodKind.DelegateInvoke)
        {
            return true;
        }

        if (method.ContainingNamespace?.ToDisplayString() is "Microsoft.Extensions.Logging" or "System.Diagnostics")
        {
            return method.Name is "Dispose" or "Stop" or "Close";
        }

        return method.ReturnsVoid || method.Name is "Remove" or "TryRemove" or "TryComplete" or "TrySetResult"
            or "Exchange" or "CompareExchange" or "Decrement" or "Release" or "Unregister" or "DisposeAsync";
    }

    private static void CheckRetry(SyntaxNodeAnalysisContext context, RuleReporter reporter)
    {
        var clause = (CatchClauseSyntax)context.Node;
        if (clause.Parent is not TryStatementSyntax attempt || !IsInRetryLoop(attempt)
            || IsPolicy(context.SemanticModel.GetEnclosingSymbol(clause.SpanStart, context.CancellationToken))
            || IsPolicyFilter(context, clause.Filter)
            || !Retries(context, attempt, clause))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.UniversalLifecycleAndRetryCeremony,
            clause.CatchKeyword.GetLocation(),
            "loop with a catch that retries",
            ZeroArrowControlFlowRule.Place(clause),
            "a [RetryPolicy] driver");
    }

    private static bool IsInRetryLoop(TryStatementSyntax attempt)
    {
        for (var current = attempt.Parent; current is not null; current = current.Parent)
        {
            if (current is ForStatementSyntax or WhileStatementSyntax or DoStatementSyntax)
            {
                return true;
            }

            if (current is MemberDeclarationSyntax or AccessorDeclarationSyntax or CommonForEachStatementSyntax
                or AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax)
            {
                return false;
            }
        }

        return false;
    }

    private static bool IsPolicy(ISymbol? member) =>
        member is not null && (HasPolicy(member) || (member.ContainingType is { } owner && HasPolicy(owner)));

    private static bool HasPolicy(ISymbol symbol) =>
        TypeNames.Attribute(symbol, Policy) is not null
        || TypeNames.Attribute(symbol, "Bifrost.Schema.Conventions.RetryPolicyAttribute") is not null;

    private static bool IsPolicyFilter(SyntaxNodeAnalysisContext context, CatchFilterClauseSyntax? filter) =>
        filter is not null && IsGate(context.SemanticModel.GetOperation(filter.FilterExpression, context.CancellationToken));

    private static bool IsGate(IOperation? operation)
    {
        var condition = RoslynUnwrap.ImplicitConversions(operation);
        if (condition is IBinaryOperation { OperatorKind: BinaryOperatorKind.ConditionalAnd } both)
        {
            return IsGate(both.LeftOperand) || IsGate(both.RightOperand);
        }

        return condition is IInvocationOperation { TargetMethod: { Name: "ShouldRetry" } method } && IsPolicy(method);
    }

    /// <summary>
    /// A return or break on success followed by a fall-through catch retries implicitly. A continue out of the
    /// catch or a backoff before reaching its endpoint is also a retry. Exits of a nested loop are not exits
    /// of the catch, and a catch which always throws, returns or breaks cannot repeat the attempt.
    /// </summary>
    private static bool Retries(SyntaxNodeAnalysisContext context, TryStatementSyntax attempt, CatchClauseSyntax clause)
    {
        var flow = context.SemanticModel.AnalyzeControlFlow(clause.Block);
        if (flow is not { Succeeded: true })
        {
            return false;
        }

        foreach (var jump in flow.ExitPoints)
        {
            if (jump is ContinueStatementSyntax or GotoStatementSyntax)
            {
                return true;
            }
        }

        if (!flow.EndPointIsReachable)
        {
            return false;
        }

        return context.SemanticModel.AnalyzeControlFlow(attempt.Block) is { Succeeded: true, EndPointIsReachable: false }
            || HasBackoff(clause.Block);
    }

    private static bool HasBackoff(SyntaxNode node)
    {
        if (node is LocalFunctionStatementSyntax or AnonymousFunctionExpressionSyntax)
        {
            return false;
        }

        if (node is InvocationExpressionSyntax call && IsBackoff(call.Expression))
        {
            return true;
        }

        foreach (var child in node.ChildNodes())
        {
            if (HasBackoff(child))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsBackoff(ExpressionSyntax target) =>
        (target as MemberAccessExpressionSyntax)?.Name.Identifier.ValueText is "Delay" or "DelayAsync" or "DelayNextAsync" or "Sleep" or "Backoff" or "BackoffAsync"
        || (target as SimpleNameSyntax)?.Identifier.ValueText is "Delay" or "DelayAsync" or "DelayNextAsync" or "Sleep" or "Backoff" or "BackoffAsync";
}
