// =============================================================================
// <copyright file="JustifiedNullForgivingRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI014 (U-9): enforces the repository postfix-<c>!</c> null-forgiving operator justification rule
/// directly during <c>dotnet build</c> across Rings 1–3 without conflicting with <c>lvlup-policy</c>'s
/// <c>comments/no-function-body</c> rule. A postfix <c>!</c> is permitted when justified by an adjacent
/// rationale comment, a declaration-level doc/rationale comment, a standard <c>null!</c>/<c>default!</c>
/// sentinel, a schema-validated DOM/JSON accessor, a compiler-proven non-null operand,
/// or an explicit TUnit assertion on the same value.
/// </summary>
internal static class JustifiedNullForgivingRule
{
    /// <summary>Registers BFI014 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        _ = problems;
        start.RegisterSyntaxNodeAction(
            context => CheckPostfix(context, (PostfixUnaryExpressionSyntax)context.Node, scope.EntryPoint, reporter),
            SyntaxKind.SuppressNullableWarningExpression);
    }

    private static void CheckPostfix(
        SyntaxNodeAnalysisContext context,
        PostfixUnaryExpressionSyntax postfix,
        string entryPoint,
        RuleReporter reporter)
    {
        var tree = postfix.SyntaxTree;
        var path = tree.FilePath;
        if (!string.IsNullOrEmpty(path)
            && (path.IndexOf("/obj/", StringComparison.Ordinal) >= 0
                || path.IndexOf("\\obj\\", StringComparison.Ordinal) >= 0
                || path.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)))
        {
            return;
        }

        if (IsBenignOperand(postfix.Operand, context.SemanticModel, context.CancellationToken)
            || HasAdjacentRationaleComment(postfix)
            || HasEnclosingDeclarationRationale(postfix)
            || HasSemanticDocumentation(context.ContainingSymbol)
            || IsKnownNonNull(postfix, context.SemanticModel)
            || HasTUnitAssertion(postfix, context.SemanticModel, context.CancellationToken))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.JustifiedNullForgiving,
            postfix.OperatorToken.GetLocation(),
            postfix.ToString(),
            context.ContainingSymbol?.Name ?? "expression",
            entryPoint);
    }

    private static bool IsBenignOperand(
        ExpressionSyntax operand,
        SemanticModel semanticModel,
        System.Threading.CancellationToken cancellationToken)
    {
        operand = UnwrapParens(operand);
        if (operand.IsKind(SyntaxKind.NullLiteralExpression)
            || operand.IsKind(SyntaxKind.DefaultLiteralExpression)
            || operand is DefaultExpressionSyntax)
        {
            return true;
        }

        if (operand is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "Connection" } connAccess)
        {
            var receiverType = semanticModel.GetTypeInfo(connAccess.Expression, cancellationToken).Type;
            for (var current = receiverType; current is not null; current = current.BaseType)
            {
                if (current.Name is "NpgsqlTransaction" or "DbTransaction")
                {
                    return true;
                }
            }
        }

        if (operand is ElementAccessExpressionSyntax elementAccess)
        {
            var receiverType = semanticModel.GetTypeInfo(elementAccess.Expression, cancellationToken).Type;
            if (IsSystemTextJsonDomType(receiverType))
            {
                return true;
            }
        }

        if (operand is InvocationExpressionSyntax invocation)
        {
            var name = invocation.Expression switch
            {
                MemberAccessExpressionSyntax member => member.Name.Identifier.ValueText,
                IdentifierNameSyntax ident => ident.Identifier.ValueText,
                _ => string.Empty,
            };

            if (name is "GetString" or "Parse" or "SerializeToNode" or "GetValue")
            {
                var methodSymbol = semanticModel.GetSymbolInfo(invocation, cancellationToken).Symbol as IMethodSymbol;
                if (IsSystemTextJsonDomType(methodSymbol?.ContainingType))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static bool IsSystemTextJsonDomType(ITypeSymbol? type)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            var ns = current.ContainingNamespace?.ToDisplayString();
            if (ns is "System.Text.Json" or "System.Text.Json.Nodes")
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasAdjacentRationaleComment(PostfixUnaryExpressionSyntax postfix)
    {
        var tree = postfix.SyntaxTree;
        var line = tree.GetLineSpan(postfix.OperatorToken.Span).StartLinePosition.Line;
        var text = tree.GetText();
        if (HasCommentOnLine(text.Lines[line].ToString()))
        {
            return true;
        }

        if (line > 0)
        {
            var prev = text.Lines[line - 1].ToString().Trim();
            if (prev.StartsWith("//", StringComparison.Ordinal) && HasSubstantiveText(prev.Substring(2)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasSemanticDocumentation(ISymbol? symbol)
    {
        for (var current = symbol; current is not null; current = current.ContainingType)
        {
            var xml = current.GetDocumentationCommentXml();
            if (!string.IsNullOrWhiteSpace(xml))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasEnclosingDeclarationRationale(PostfixUnaryExpressionSyntax postfix)
    {
        for (SyntaxNode? node = postfix.Parent; node is not null; node = node.Parent)
        {
            if (node is MemberDeclarationSyntax member)
            {
                foreach (var trivia in member.GetLeadingTrivia())
                {
                    if (trivia.IsKind(SyntaxKind.SingleLineDocumentationCommentTrivia)
                        || trivia.IsKind(SyntaxKind.MultiLineDocumentationCommentTrivia)
                        || trivia.IsKind(SyntaxKind.SingleLineCommentTrivia)
                        || trivia.IsKind(SyntaxKind.MultiLineCommentTrivia))
                    {
                        var text = trivia.ToFullString().Trim();
                        if (text.Length >= 12)
                        {
                            return true;
                        }
                    }
                }
            }
        }

        return false;
    }

    /// <summary>
    /// Bind the exact operand at its use without the suppression. Ordinary GetTypeInfo
    /// sees the effect of <c>!</c> even on its operand. Speculative binding keeps the
    /// compiler's flow state for the current branch, receiver and any intervening writes.
    /// </summary>
    private static bool IsKnownNonNull(PostfixUnaryExpressionSyntax postfix, SemanticModel model) =>
        model.GetSpeculativeTypeInfo(postfix.SpanStart, postfix.Operand, SpeculativeBindingOption.BindAsExpression)
            .Nullability.FlowState == NullableFlowState.NotNull;

    /// <summary>
    /// An awaited TUnit assertion can establish a fact that nullable flow analysis cannot see.
    /// Only follow simple access paths within one block. Do not carry a fact across a write,
    /// a nested function boundary, or a fresh call that can produce a different result.
    /// </summary>
    private static bool HasTUnitAssertion(
        PostfixUnaryExpressionSyntax postfix,
        SemanticModel model,
        System.Threading.CancellationToken cancellationToken)
    {
        var operand = UnwrapParens(postfix.Operand);
        if (operand is not (IdentifierNameSyntax or MemberAccessExpressionSyntax)
            || postfix.FirstAncestorOrSelf<StatementSyntax>() is not { Parent: BlockSyntax block } use
            || use is LocalFunctionStatementSyntax
            || postfix.Ancestors().TakeWhile(node => node != use).Any(node => node is AnonymousFunctionExpressionSyntax)
            || use.DescendantNodes().TakeWhile(node => node.SpanStart < postfix.SpanStart)
                .Any(node => node.Span.End <= postfix.SpanStart && CanWrite(node)))
        {
            return false;
        }

        for (int i = block.Statements.IndexOf(use) - 1; i >= 0; i--)
        {
            var statement = block.Statements[i];
            if (statement is ExpressionStatementSyntax { Expression: AwaitExpressionSyntax { Expression: InvocationExpressionSyntax check } }
                && check.Expression is MemberAccessExpressionSyntax { Expression: InvocationExpressionSyntax source }
                && source.ArgumentList.Arguments.Count == 1)
            {
                var subject = source.ArgumentList.Arguments[0].Expression;
                if (SameAccessPath(subject, operand)
                    && TUnitMethod(source) == "That"
                    && TUnitMethod(check) is "IsNotNull" or "IsTypeOf")
                {
                    return true;
                }

                if (subject is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "HasValue" } access
                    && SameAccessPath(access.Expression, operand)
                    && TUnitMethod(source) == "That" && TUnitMethod(check) == "IsTrue"
                    && model.GetTypeInfo(access.Expression, cancellationToken).Type?.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T)
                {
                    return true;
                }
            }

            if (operand is IdentifierNameSyntax identifier
                && statement is LocalDeclarationStatementSyntax { Declaration.Variables: { Count: 1 } variables }
                && variables[0].Identifier.ValueText == identifier.Identifier.ValueText)
            {
                return variables[0].Initializer?.Value is AwaitExpressionSyntax { Expression: InvocationExpressionSyntax call }
                    && TUnitMethod(call) is "Throws" or "ThrowsAsync" or "WithExceptionType";
            }

            if (statement.DescendantNodes().Any(CanWrite))
            {
                break;
            }
        }

        return false;

        string? TUnitMethod(InvocationExpressionSyntax call) =>
            model.GetSymbolInfo(call, cancellationToken).Symbol is IMethodSymbol { ContainingAssembly.Name: "TUnit.Assertions" } method
                ? method.Name : null;
    }

    private static bool CanWrite(SyntaxNode node) =>
        node is AssignmentExpressionSyntax or RefExpressionSyntax or ArgumentSyntax { RefKindKeyword.RawKind: not 0 }
        || node.IsKind(SyntaxKind.PreIncrementExpression) || node.IsKind(SyntaxKind.PreDecrementExpression)
        || node.IsKind(SyntaxKind.PostIncrementExpression) || node.IsKind(SyntaxKind.PostDecrementExpression);

    private static bool SameAccessPath(ExpressionSyntax subject, ExpressionSyntax operand) =>
        (UnwrapParens(subject), UnwrapParens(operand)) switch
        {
            (IdentifierNameSyntax left, IdentifierNameSyntax right) => left.Identifier.ValueText == right.Identifier.ValueText,
            (ThisExpressionSyntax, ThisExpressionSyntax) => true,
            (MemberAccessExpressionSyntax left, MemberAccessExpressionSyntax right) =>
                left.Name.Identifier.ValueText == right.Name.Identifier.ValueText && SameAccessPath(left.Expression, right.Expression),
            (PostfixUnaryExpressionSyntax left, _) when left.IsKind(SyntaxKind.SuppressNullableWarningExpression) =>
                SameAccessPath(left.Operand, operand),
            _ => false,
        };

    private static ExpressionSyntax UnwrapParens(ExpressionSyntax expr)
    {
        while (expr is ParenthesizedExpressionSyntax parens)
        {
            expr = parens.Expression;
        }

        return expr;
    }

    private static bool HasCommentOnLine(string lineText)
    {
        var idx = lineText.IndexOf("//", StringComparison.Ordinal);
        if (idx >= 0 && HasSubstantiveText(lineText.Substring(idx + 2)))
        {
            return true;
        }

        var blockStart = lineText.IndexOf("/*", StringComparison.Ordinal);
        var blockEnd = blockStart >= 0 ? lineText.IndexOf("*/", blockStart + 2, StringComparison.Ordinal) : -1;
        return blockStart >= 0 && blockEnd > blockStart + 2 && HasSubstantiveText(lineText.Substring(blockStart + 2, blockEnd - blockStart - 2));
    }

    private static bool HasSubstantiveText(string commentBody)
    {
        var trimmed = commentBody.Trim();
        return trimmed.Length >= 4;
    }
}
