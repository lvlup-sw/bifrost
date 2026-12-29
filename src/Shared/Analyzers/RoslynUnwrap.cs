// =============================================================================
// <copyright file="RoslynUnwrap.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Shared;

/// <summary>
/// Canonical Roslyn syntax and <see cref="IOperation"/> wrapper-stripping helpers shared across
/// <c>Bifrost.Generators</c>, <c>Bifrost.Ontology.Generators</c>, and <c>eng/Bifrost.Analyzers</c> (BFI025).
/// </summary>
internal static class RoslynUnwrap
{
    /// <summary>Strips enclosing <see cref="ParenthesizedExpressionSyntax"/> wrappers.</summary>
    /// <param name="expression">The expression syntax node.</param>
    /// <returns>The innermost non-parenthesized expression, or <see langword="null"/>.</returns>
    public static ExpressionSyntax? Parens(ExpressionSyntax? expression)
    {
        var current = expression;
        while (current is ParenthesizedExpressionSyntax parenthesized)
        {
            current = parenthesized.Expression;
        }

        return current;
    }

    /// <summary>Walks outward through enclosing <see cref="ParenthesizedExpressionSyntax"/> wrappers only.</summary>
    /// <param name="node">The starting syntax node.</param>
    /// <returns>The outermost parenthesized form of <paramref name="node"/>, or the node itself.</returns>
    public static SyntaxNode OutwardParens(SyntaxNode node)
    {
        var current = node;
        while (current.Parent is ParenthesizedExpressionSyntax parenthesized)
        {
            current = parenthesized;
        }

        return current;
    }

    /// <summary>
    /// Strips transparent syntax wrappers (<c>(x)</c>, <c>x!</c>, <c>(T)x</c>, <c>checked(x)</c>, <c>unchecked(x)</c>).
    /// </summary>
    /// <param name="expression">The expression syntax node.</param>
    /// <param name="semanticModel">When receiver identity matters, supply the model to preserve user-defined casts.</param>
    /// <param name="cancellationToken">Cancellation for conversion binding.</param>
    /// <returns>The unwrapped inner expression, or <see langword="null"/>.</returns>
    public static ExpressionSyntax? TransparentSyntax(
        ExpressionSyntax? expression,
        SemanticModel? semanticModel = null,
        CancellationToken cancellationToken = default)
    {
        var current = expression;
        while (current is not null)
        {
            var next = StepTransparentChild(current, semanticModel, cancellationToken);
            if (ReferenceEquals(next, current))
            {
                return current;
            }

            current = next;
        }

        return null;
    }

    /// <summary>
    /// Strips parentheses and checked contexts around a scalar expression. Preserves explicit casts for callers
    /// that must decide whether the conversion retains the representation of a property or expression literal.
    /// </summary>
    /// <param name="expression">The expression to inspect.</param>
    /// <param name="cast">The next explicit cast to validate, if any.</param>
    /// <returns>The first expression requiring semantic inspection.</returns>
    public static ExpressionSyntax ScalarExpression(ExpressionSyntax expression, out CastExpressionSyntax? cast)
    {
        var current = Parens(expression) ?? expression;
        while (current is CheckedExpressionSyntax context)
        {
            current = Parens(context.Expression) ?? context.Expression;
        }

        cast = current as CastExpressionSyntax;
        return current;
    }

    /// <summary>Removes only implicit conversions that do not call a user-defined operator.</summary>
    /// <param name="operation">The catalog expression to inspect.</param>
    /// <returns>The original value beneath implicit built-in conversions.</returns>
    public static IOperation ImplicitBuiltInConversions(IOperation operation)
    {
        while (operation is IConversionOperation { IsImplicit: true, OperatorMethod: null } conversion)
        {
            operation = conversion.Operand;
        }

        return operation;
    }

    /// <summary>Strips non-constant built-in conversions without discarding constant folding or user-defined operators.</summary>
    /// <param name="operation">The operation to inspect.</param>
    /// <returns>The operation that the interpreter must evaluate.</returns>
    public static IOperation BuiltInConversions(IOperation operation)
    {
        while (operation is IConversionOperation { OperatorMethod: null, ConstantValue.HasValue: false } conversion)
        {
            operation = conversion.Operand;
        }

        return operation;
    }

    /// <summary>
    /// Walks outward through transparent parent expressions (<c>(x)</c>, <c>x!</c>, <c>(T)x</c>, <c>checked(x)</c>)
    /// to locate the effective consuming parent syntax node.
    /// </summary>
    /// <param name="node">The starting syntax node.</param>
    /// <returns>The outermost transparent wrapper whose <see cref="SyntaxNode.Parent"/> is the consuming context.</returns>
    public static SyntaxNode OutwardTransparentRoot(SyntaxNode node)
    {
        var current = node;
        while (current.Parent is { } parent && IsTransparentWrapperOf(parent, current))
        {
            current = parent;
        }

        return current;
    }

    /// <summary>Strips enclosing <see cref="IParenthesizedOperation"/> and implicit <see cref="IConversionOperation"/> wrappers.</summary>
    /// <param name="operation">The operation to unwrap.</param>
    /// <returns>The innermost operation beneath implicit conversions and parentheses.</returns>
    public static IOperation? ImplicitConversions(IOperation? operation)
    {
        var current = operation;
        while (current is not null)
        {
            if (current is IParenthesizedOperation parenthesized)
            {
                current = parenthesized.Operand;
                continue;
            }

            if (current is IConversionOperation { IsImplicit: true } conversion)
            {
                current = conversion.Operand;
                continue;
            }

            return current;
        }

        return null;
    }

    /// <summary>Strips all enclosing <see cref="IParenthesizedOperation"/> and <see cref="IConversionOperation"/> wrappers (implicit or explicit).</summary>
    /// <param name="operation">The operation to unwrap.</param>
    /// <returns>The innermost underlying operation.</returns>
    public static IOperation? AllConversions(IOperation? operation)
    {
        var current = operation;
        while (current is not null)
        {
            if (current is IParenthesizedOperation parenthesized)
            {
                current = parenthesized.Operand;
                continue;
            }

            if (current is IConversionOperation conversion)
            {
                current = conversion.Operand;
                continue;
            }

            return current;
        }

        return null;
    }

    /// <summary>Walks outward past parenthesized and implicit-conversion parent operations.</summary>
    /// <param name="operation">The starting operation.</param>
    /// <param name="includeExplicitConversions">Whether to follow explicit conversions as well.</param>
    /// <param name="includeUserDefined">Whether to follow a conversion that calls a user-defined operator.</param>
    /// <returns>The first non-transparent ancestor operation, or <see langword="null"/>.</returns>
    public static IOperation? FirstConsumingParent(
        IOperation? operation, bool includeExplicitConversions = false, bool includeUserDefined = true)
    {
        var current = operation?.Parent;
        while (current is IParenthesizedOperation
            || (current is IConversionOperation conversion && (conversion.IsImplicit || includeExplicitConversions)
                && (includeUserDefined || conversion.OperatorMethod is null)))
        {
            current = current.Parent;
        }

        return current;
    }

    private static ExpressionSyntax StepTransparentChild(
        ExpressionSyntax expression,
        SemanticModel? semanticModel,
        CancellationToken cancellationToken) =>
        expression switch
        {
            ParenthesizedExpressionSyntax p => p.Expression,
            PostfixUnaryExpressionSyntax u when u.IsKind(SyntaxKind.SuppressNullableWarningExpression) => u.Operand,
            CastExpressionSyntax c when semanticModel is null ||
                semanticModel.GetOperation(c, cancellationToken) is IConversionOperation { OperatorMethod: null, Conversion.IsUserDefined: false }
                => c.Expression,
            CheckedExpressionSyntax ch => ch.Expression,
            _ => expression,
        };

    private static bool IsTransparentWrapperOf(SyntaxNode parent, SyntaxNode child) =>
        parent switch
        {
            ParenthesizedExpressionSyntax p => ReferenceEquals(p.Expression, child),
            PostfixUnaryExpressionSyntax u when u.IsKind(SyntaxKind.SuppressNullableWarningExpression) => ReferenceEquals(u.Operand, child),
            CastExpressionSyntax c => ReferenceEquals(c.Expression, child),
            CheckedExpressionSyntax ch => ReferenceEquals(ch.Expression, child),
            _ => false,
        };
}
