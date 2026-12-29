// =============================================================================
// <copyright file="UniversalLifecycleAndRetryCeremonyRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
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
            or IIncrementOrDecrementOperation { Target: IMemberReferenceOperation })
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

        return method.Name is "Remove" or "TryRemove" or "Complete" or "TryComplete" or "TrySetResult"
            or "Exchange" or "CompareExchange" or "Decrement" or "Release" or "Unregister" or "Unsubscribe"
            or "Dispose" or "DisposeAsync" or "Close" or "CloseAsync" or "Stop" or "StopAsync" or "Return"
            or "Cancel" or "CancelAsync" or "DrainAsync" or "WhenAll";
    }

    private static void CheckRetry(SyntaxNodeAnalysisContext context, RuleReporter reporter)
    {
        var clause = (CatchClauseSyntax)context.Node;
        if (clause.Parent is not TryStatementSyntax attempt || RetryLoop(attempt) is not { } loop
            || IsPolicy(context.SemanticModel.GetEnclosingSymbol(clause.SpanStart, context.CancellationToken))
            || IsPolicyFilter(context, clause.Filter)
            || !Retries(context, loop, attempt, clause))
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

    private static StatementSyntax? RetryLoop(TryStatementSyntax attempt)
    {
        for (var current = attempt.Parent; current is not null; current = current.Parent)
        {
            if (current is ForStatementSyntax or WhileStatementSyntax or DoStatementSyntax)
            {
                return (StatementSyntax)current;
            }

            if (current is MemberDeclarationSyntax or AccessorDeclarationSyntax or CommonForEachStatementSyntax
                or AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax)
            {
                return null;
            }
        }

        return null;
    }

    private static bool IsPolicy(ISymbol? member) =>
        member?.ContainingType is { } owner && HasPolicy(owner);

    private static bool HasPolicy(INamedTypeSymbol symbol) =>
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
    /// A catch that falls through also retries when the attempt can end the loop: with a conditional return or
    /// break while the loop backs off outside the attempt, or with a write to a Boolean flag of the loop condition.
    /// A loop that polls or drains has neither, so its logging catch isolates one pass and stays valid.
    /// </summary>
    private static bool Retries(
        SyntaxNodeAnalysisContext context, StatementSyntax loop, TryStatementSyntax attempt, CatchClauseSyntax clause)
    {
        var flow = context.SemanticModel.AnalyzeControlFlow(clause.Block);
        if (flow is not { Succeeded: true })
        {
            return false;
        }

        foreach (var jump in flow.ExitPoints)
        {
            if (JumpsBack(context, loop, attempt, jump))
            {
                return true;
            }
        }

        if (!flow.EndPointIsReachable || !CanRepeat(context, loop) || !ReachesEnd(context, loop, attempt, includeFirst: false))
        {
            return false;
        }

        return HasBackoff(clause.Block, attempt.Block)
            || EndsLoop(context, loop, attempt)
            || SetsLoopFlag(context, loop, attempt.Block);
    }

    private static bool CanRepeat(SyntaxNodeAnalysisContext context, StatementSyntax loop) =>
        LoopCondition(loop) is not { } condition
        || context.SemanticModel.GetConstantValue(condition, context.CancellationToken) is not { HasValue: true, Value: false };

    private static bool JumpsBack(SyntaxNodeAnalysisContext context, StatementSyntax loop, TryStatementSyntax attempt, SyntaxNode jump)
    {
        if (jump is ContinueStatementSyntax)
        {
            return CanRepeat(context, loop);
        }

        if (jump is not GotoStatementSyntax
            || context.SemanticModel.GetOperation(jump, context.CancellationToken) is not IBranchOperation branch
            || !RoslynSymbols.TryGetFirstSyntax<LabeledStatementSyntax>(branch.Target, context.CancellationToken, out var target)
            || !loop.Span.Contains(target.Span))
        {
            return false;
        }

        return target.SpanStart <= attempt.SpanStart || (CanRepeat(context, loop) && ReachesEnd(context, loop, target, includeFirst: true));
    }

    /// <summary>Check each enclosing block for an unconditional exit between the catch and the next pass.</summary>
    private static bool ReachesEnd(SyntaxNodeAnalysisContext context, StatementSyntax loop, StatementSyntax start, bool includeFirst)
    {
        for (SyntaxNode? node = start; node is not null && node != loop; node = node.Parent)
        {
            if (node is not StatementSyntax statement || node.Parent is not BlockSyntax block)
            {
                continue;
            }

            var statements = block.Statements;
            var next = statements.IndexOf(statement) + (includeFirst && node == start ? 0 : 1);
            if (next >= statements.Count)
            {
                continue;
            }

            var flow = context.SemanticModel.AnalyzeControlFlow(statements[next], statements[statements.Count - 1]);
            if (flow is { Succeeded: true, EndPointIsReachable: false })
            {
                return Continues(flow);
            }
        }

        return true;
    }

    private static bool Continues(ControlFlowAnalysis flow)
    {
        foreach (var jump in flow.ExitPoints)
        {
            if (jump is ContinueStatementSyntax)
            {
                return true;
            }
        }

        return false;
    }

    private static bool EndsLoop(SyntaxNodeAnalysisContext context, StatementSyntax loop, TryStatementSyntax attempt)
    {
        if (context.SemanticModel.AnalyzeControlFlow(attempt.Block) is not { Succeeded: true } flow)
        {
            return false;
        }

        if (!flow.EndPointIsReachable)
        {
            return true;
        }

        foreach (var jump in flow.ExitPoints)
        {
            if (jump is ReturnStatementSyntax or BreakStatementSyntax)
            {
                return HasBackoff(loop, attempt.Block);
            }
        }

        return false;
    }

    private static ExpressionSyntax? LoopCondition(StatementSyntax loop) =>
        loop switch
        {
            WhileStatementSyntax repeat => repeat.Condition,
            DoStatementSyntax repeat => repeat.Condition,
            ForStatementSyntax repeat => repeat.Condition,
            _ => null,
        };

    private static bool SetsLoopFlag(SyntaxNodeAnalysisContext context, StatementSyntax loop, BlockSyntax attempt)
    {
        var condition = LoopCondition(loop);
        if (condition is null)
        {
            return false;
        }

        foreach (var name in condition.DescendantNodesAndSelf())
        {
            if (name is IdentifierNameSyntax
                && context.SemanticModel.GetSymbolInfo(name, context.CancellationToken).Symbol is { } flag
                && IsBoolean(flag) && Assigns(context, attempt, flag))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsBoolean(ISymbol symbol) => symbol switch
    {
        ILocalSymbol local => local.Type.SpecialType == SpecialType.System_Boolean,
        IParameterSymbol parameter => parameter.Type.SpecialType == SpecialType.System_Boolean,
        IFieldSymbol field => field.Type.SpecialType == SpecialType.System_Boolean,
        IPropertySymbol property => property.Type.SpecialType == SpecialType.System_Boolean,
        _ => false,
    };

    private static bool Assigns(SyntaxNodeAnalysisContext context, SyntaxNode node, ISymbol flag)
    {
        if (node is LocalFunctionStatementSyntax or AnonymousFunctionExpressionSyntax)
        {
            return false;
        }

        if (AssignedTarget(node) is { } target && Names(context, target, flag))
        {
            return true;
        }

        foreach (var child in node.ChildNodes())
        {
            if (Assigns(context, child, flag))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The left side of an assignment, or the variable that a call receives with out or ref.</summary>
    private static ExpressionSyntax? AssignedTarget(SyntaxNode node) => node switch
    {
        AssignmentExpressionSyntax assignment => assignment.Left,
        ArgumentSyntax argument when argument.RefKindKeyword.IsKind(SyntaxKind.OutKeyword)
            || argument.RefKindKeyword.IsKind(SyntaxKind.RefKeyword) => argument.Expression,
        _ => null,
    };

    /// <summary>A deconstruction assigns each element of its tuple.</summary>
    private static bool Names(SyntaxNodeAnalysisContext context, ExpressionSyntax target, ISymbol flag)
    {
        if (target is not TupleExpressionSyntax tuple)
        {
            return SymbolEqualityComparer.Default.Equals(
                context.SemanticModel.GetSymbolInfo(target, context.CancellationToken).Symbol, flag);
        }

        foreach (var element in tuple.Arguments)
        {
            if (Names(context, element.Expression, flag))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>A wait inside the attempt does not run after its fault, so only a wait outside it is a backoff.</summary>
    private static bool HasBackoff(SyntaxNode node, BlockSyntax attempt)
    {
        if (node == attempt || node is LocalFunctionStatementSyntax or AnonymousFunctionExpressionSyntax)
        {
            return false;
        }

        if (node is InvocationExpressionSyntax call && IsBackoff(call.Expression))
        {
            return true;
        }

        foreach (var child in node.ChildNodes())
        {
            if (HasBackoff(child, attempt))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// A wait names its delay, as in Task.Delay, Thread.Sleep and a helper such as DelayReconnectAsync. A longer name
    /// that starts with Backoff often reschedules one stored item, so that word counts only on its own.
    /// </summary>
    private static bool IsBackoff(ExpressionSyntax target)
    {
        var name = target switch
        {
            MemberAccessExpressionSyntax access => access.Name,
            MemberBindingExpressionSyntax binding => binding.Name,
            _ => target as SimpleNameSyntax,
        };
        return name?.Identifier.ValueText is { } text
            && (text is "Backoff" or "BackoffAsync"
                || StartsWith(text, "Delay") || StartsWith(text, "TryDelay") || StartsWith(text, "Sleep"));
    }

    private static bool StartsWith(string text, string prefix) => text.StartsWith(prefix, StringComparison.Ordinal);
}
