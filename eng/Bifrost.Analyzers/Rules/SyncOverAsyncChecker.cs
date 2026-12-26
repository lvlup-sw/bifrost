// =============================================================================
// <copyright file="SyncOverAsyncChecker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Shared AST-dominance-aware sync-over-async detector used by <c>BFI008</c> (Rings 1 and 3)
/// and <c>BFI013</c> (Ring 2). Rejects blocking task/value-task waits across all methods,
/// local functions, anonymous lambdas, synchronous event handlers (such as
/// <c>Transaction.TransactionCompleted</c>, which VSTHRD002 misses), and
/// <c>Task.Run(...).GetAwaiter().GetResult()</c> wrappers, permitting <c>.Result</c> /
/// <c>.GetAwaiter().GetResult()</c> strictly when AST-dominated by an <c>IsCompleted</c> or
/// <c>IsCompletedSuccessfully</c> check on the same unmodified receiver symbol.
/// </summary>
internal static class SyncOverAsyncChecker
{
    private const string PermittedAlternative =
        "async/await propagation, or check receiver.IsCompleted / receiver.IsCompletedSuccessfully on the same receiver before reading the completed result";

    /// <summary>Registers sync-over-async checks reporting under <paramref name="rule"/>.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="rule">The diagnostic rule (BFI008 or BFI013).</param>
    /// <param name="reporter">The rule reporter.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        BfiSymbolCache symbols,
        BfiRule rule,
        RuleReporter reporter)
    {
        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, symbols, rule, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => CheckPropertyReference(context, (IPropertyReferenceOperation)context.Operation, symbols, rule, reporter),
            OperationKind.PropertyReference);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        BfiSymbolCache symbols,
        BfiRule rule,
        RuleReporter reporter)
    {
        var method = invocation.TargetMethod;
        var containing = method.ContainingType;

        if (method.Name == "GetResult" && IsAwaiterType(containing, symbols))
        {
            var receiver = UnwrapAwaitableReceiver(invocation.Instance);
            if (receiver is not null && IsDominatedByCompletionCheck(invocation.Syntax, receiver, context.Operation.SemanticModel!))
            {
                return;
            }

            reporter.Report(
                context.ReportDiagnostic,
                rule,
                invocation.Syntax.GetLocation(),
                containing.Name + ".GetResult()",
                DescribePlace(context.ContainingSymbol),
                PermittedAlternative);
            return;
        }

        if ((method.Name == "Wait" || method.Name == "WaitAll" || method.Name == "WaitAny")
            && (BfiSymbolCache.IsOriginal(containing, symbols.Task)
                || BfiSymbolCache.IsOriginal(containing, symbols.TaskOfT)))
        {
            reporter.Report(
                context.ReportDiagnostic,
                rule,
                invocation.Syntax.GetLocation(),
                containing.Name + "." + method.Name + "()",
                DescribePlace(context.ContainingSymbol),
                PermittedAlternative);
        }
    }

    private static void CheckPropertyReference(
        OperationAnalysisContext context,
        IPropertyReferenceOperation propertyRef,
        BfiSymbolCache symbols,
        BfiRule rule,
        RuleReporter reporter)
    {
        if (propertyRef.Property.Name != "Result")
        {
            return;
        }

        var containing = propertyRef.Property.ContainingType;
        if (!BfiSymbolCache.IsOriginal(containing, symbols.TaskOfT)
            && !BfiSymbolCache.IsOriginal(containing, symbols.ValueTaskOfT))
        {
            return;
        }

        var receiver = ExtractReceiverSymbol(propertyRef.Instance);
        if (receiver is not null && IsDominatedByCompletionCheck(propertyRef.Syntax, receiver, context.Operation.SemanticModel!))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            rule,
            propertyRef.Syntax.GetLocation(),
            containing.Name + ".Result",
            DescribePlace(context.ContainingSymbol),
            PermittedAlternative);
    }

    private static bool IsAwaiterType(INamedTypeSymbol? type, BfiSymbolCache symbols) =>
        BfiSymbolCache.IsOriginal(type, symbols.TaskAwaiter)
        || BfiSymbolCache.IsOriginal(type, symbols.TaskAwaiterOfT)
        || BfiSymbolCache.IsOriginal(type, symbols.ConfiguredTaskAwaiter)
        || BfiSymbolCache.IsOriginal(type, symbols.ConfiguredTaskAwaiterOfT)
        || BfiSymbolCache.IsOriginal(type, symbols.ValueTaskAwaiter)
        || BfiSymbolCache.IsOriginal(type, symbols.ValueTaskAwaiterOfT)
        || BfiSymbolCache.IsOriginal(type, symbols.ConfiguredValueTaskAwaiter)
        || BfiSymbolCache.IsOriginal(type, symbols.ConfiguredValueTaskAwaiterOfT);

    private static ISymbol? UnwrapAwaitableReceiver(IOperation? instance)
    {
        // Expects receiver.GetAwaiter().GetResult() or receiver.ConfigureAwait(false).GetAwaiter().GetResult().
        if (instance is IInvocationOperation { TargetMethod.Name: "GetAwaiter" } getAwaiter)
        {
            var awaitable = getAwaiter.Instance;
            if (awaitable is IInvocationOperation { TargetMethod.Name: "ConfigureAwait" } configureAwait)
            {
                awaitable = configureAwait.Instance;
            }

            return ExtractReceiverSymbol(awaitable);
        }

        return null;
    }

    private static ISymbol? ExtractReceiverSymbol(IOperation? operation)
    {
        while (operation is IConversionOperation conversion)
        {
            operation = conversion.Operand;
        }

        return operation switch
        {
            ILocalReferenceOperation local => local.Local,
            IParameterReferenceOperation parameter => parameter.Parameter,
            IFieldReferenceOperation field => field.Field,
            IPropertyReferenceOperation property => property.Property,
            _ => null,
        };
    }

    private static bool IsDominatedByCompletionCheck(SyntaxNode usage, ISymbol receiver, SemanticModel model)
    {
        for (var current = usage; current is not null; current = current.Parent)
        {
            // Never cross lambda or local-function boundaries when checking syntactic dominance.
            if (current is AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax)
            {
                return false;
            }

            if (current is ConditionalExpressionSyntax conditional
                && conditional.WhenTrue.Span.Contains(usage.Span)
                && IsPositiveCompletionGuard(conditional.Condition, receiver, model))
            {
                return true;
            }

            if (current is BinaryExpressionSyntax { RawKind: (int)SyntaxKind.LogicalAndExpression } logicalAnd
                && logicalAnd.Right.Span.Contains(usage.Span)
                && IsPositiveCompletionGuard(logicalAnd.Left, receiver, model))
            {
                return true;
            }

            if (current is IfStatementSyntax ifStatement)
            {
                if (ifStatement.Statement.Span.Contains(usage.Span)
                    && IsPositiveCompletionGuard(ifStatement.Condition, receiver, model)
                    && !IsReassignedBetween(ifStatement.Statement, usage, receiver, model))
                {
                    return true;
                }

                if (ifStatement.Else is { Statement: { } elseBody }
                    && elseBody.Span.Contains(usage.Span)
                    && IsNegatedCompletionGuard(ifStatement.Condition, receiver, model)
                    && !IsReassignedBetween(elseBody, usage, receiver, model))
                {
                    return true;
                }
            }

            if (current is BlockSyntax block)
            {
                var statements = block.Statements;
                var usageIndex = -1;
                for (var i = 0; i < statements.Count; i++)
                {
                    if (statements[i].Span.Contains(usage.Span))
                    {
                        usageIndex = i;
                        break;
                    }
                }

                for (var i = usageIndex - 1; i >= 0; i--)
                {
                    if (AssignsSymbol(statements[i], receiver, model))
                    {
                        break;
                    }

                    if (statements[i] is IfStatementSyntax guardIf
                        && guardIf.Else is null
                        && AlwaysExits(guardIf.Statement)
                        && IsNegatedCompletionGuard(guardIf.Condition, receiver, model))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static bool IsPositiveCompletionGuard(ExpressionSyntax condition, ISymbol receiver, SemanticModel model)
    {
        condition = UnwrapParens(condition);
        if (condition is BinaryExpressionSyntax { RawKind: (int)SyntaxKind.LogicalAndExpression } and)
        {
            return IsPositiveCompletionGuard(and.Left, receiver, model)
                || IsPositiveCompletionGuard(and.Right, receiver, model);
        }

        return IsDirectCompletionPropertyCheck(condition, receiver, model);
    }

    private static bool IsNegatedCompletionGuard(ExpressionSyntax condition, ISymbol receiver, SemanticModel model)
    {
        condition = UnwrapParens(condition);
        if (condition is PrefixUnaryExpressionSyntax { RawKind: (int)SyntaxKind.LogicalNotExpression } notExpr)
        {
            return IsDirectCompletionPropertyCheck(UnwrapParens(notExpr.Operand), receiver, model);
        }

        if (condition is BinaryExpressionSyntax { RawKind: (int)SyntaxKind.LogicalOrExpression } or)
        {
            return IsNegatedCompletionGuard(or.Left, receiver, model)
                || IsNegatedCompletionGuard(or.Right, receiver, model);
        }

        return false;
    }

    private static bool IsDirectCompletionPropertyCheck(ExpressionSyntax expr, ISymbol receiver, SemanticModel model)
    {
        if (expr is not MemberAccessExpressionSyntax memberAccess)
        {
            return false;
        }

        var propName = memberAccess.Name.Identifier.ValueText;
        if (propName != "IsCompleted" && propName != "IsCompletedSuccessfully")
        {
            return false;
        }

        var targetSymbol = model.GetSymbolInfo(memberAccess.Expression).Symbol;
        return targetSymbol is not null && SymbolEqualityComparer.Default.Equals(targetSymbol, receiver);
    }

    private static bool AlwaysExits(StatementSyntax statement) => statement switch
    {
        ReturnStatementSyntax => true,
        ThrowStatementSyntax => true,
        ContinueStatementSyntax => true,
        BreakStatementSyntax => true,
        BlockSyntax block when block.Statements.Count > 0 => AlwaysExits(block.Statements[block.Statements.Count - 1]),
        _ => false,
    };

    private static bool IsReassignedBetween(SyntaxNode scope, SyntaxNode usage, ISymbol receiver, SemanticModel model)
    {
        foreach (var node in scope.DescendantNodes())
        {
            if (node.SpanStart >= usage.SpanStart)
            {
                break;
            }

            if (node is AssignmentExpressionSyntax assignment
                && SymbolEqualityComparer.Default.Equals(model.GetSymbolInfo(assignment.Left).Symbol, receiver))
            {
                return true;
            }
        }

        return false;
    }

    private static bool AssignsSymbol(StatementSyntax statement, ISymbol receiver, SemanticModel model)
    {
        foreach (var node in statement.DescendantNodes())
        {
            if (node is AssignmentExpressionSyntax assignment
                && SymbolEqualityComparer.Default.Equals(model.GetSymbolInfo(assignment.Left).Symbol, receiver))
            {
                return true;
            }
        }

        return false;
    }

    private static ExpressionSyntax UnwrapParens(ExpressionSyntax expr)
    {
        while (expr is ParenthesizedExpressionSyntax parens)
        {
            expr = parens.Expression;
        }

        return expr;
    }

    private static string DescribePlace(ISymbol? symbol) =>
        symbol?.ToDisplayString(SymbolDisplayFormat.CSharpShortErrorMessageFormat) ?? "this compilation";
}
