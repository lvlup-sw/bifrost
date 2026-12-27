// =============================================================================
// <copyright file="JustifiedNullForgivingRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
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
/// sentinel, a discriminated branch (<c>if</c>/<c>switch</c>/ternary), a schema-validated DOM/JSON
/// accessor, or a dominating non-null guard in the enclosing block.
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

        if (IsBenignOperand(postfix.Operand, postfix, context.SemanticModel, context.CancellationToken)
            || HasAdjacentRationaleComment(postfix)
            || HasEnclosingDeclarationRationale(postfix)
            || HasSemanticDocumentation(context.ContainingSymbol)
            || HasStructuralOrGuardJustification(postfix))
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
        PostfixUnaryExpressionSyntax postfix,
        SemanticModel semanticModel,
        System.Threading.CancellationToken cancellationToken)
    {
        _ = postfix;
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

            if (name == "GetMethod" && invocation.ArgumentList.ToString().IndexOf("nameof(", StringComparison.Ordinal) >= 0)
            {
                return true;
            }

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

    private static bool HasStructuralOrGuardJustification(PostfixUnaryExpressionSyntax postfix)
    {
        var operand = UnwrapParens(postfix.Operand);
        var targetToken = ExtractTargetToken(operand);
        if (string.IsNullOrEmpty(targetToken))
        {
            return false;
        }

        for (SyntaxNode? node = postfix.Parent; node is not null; node = node.Parent)
        {
            if (node is IfStatementSyntax ifStmt
                && (ifStmt.Statement.Span.Contains(postfix.Span)
                    || (ifStmt.Else is { } elseClause && elseClause.Span.Contains(postfix.Span)))
                && ReferencesOperand(ifStmt.Condition.ToString(), targetToken))
            {
                return true;
            }

            if (node is ConditionalExpressionSyntax conditional
                && (conditional.WhenTrue.Span.Contains(postfix.Span) || conditional.WhenFalse.Span.Contains(postfix.Span))
                && ReferencesOperand(conditional.Condition.ToString(), targetToken))
            {
                return true;
            }

            if (node is SwitchSectionSyntax switchSection
                && switchSection.Parent is SwitchStatementSyntax switchStmt
                && (ReferencesOperand(switchStmt.Expression.ToString(), targetToken)
                    || ReferencesOperand(switchSection.Labels.ToString(), targetToken)))
            {
                return true;
            }

            if (node is SwitchExpressionArmSyntax switchArm
                && switchArm.Parent is SwitchExpressionSyntax switchExpr
                && (ReferencesOperand(switchExpr.GoverningExpression.ToString(), targetToken)
                    || ReferencesOperand(switchArm.Pattern.ToString(), targetToken)
                    || (switchArm.WhenClause is { } whenClause && ReferencesOperand(whenClause.ToString(), targetToken))))
            {
                return true;
            }

            if (node is BinaryExpressionSyntax binary
                && (binary.IsKind(SyntaxKind.LogicalAndExpression) || binary.IsKind(SyntaxKind.LogicalOrExpression))
                && binary.Right.Span.Contains(postfix.Span)
                && ReferencesOperand(binary.Left.ToString(), targetToken)
                && ContainsGuardToken(binary.Left.ToString()))
            {
                return true;
            }

            if (node is BlockSyntax block)
            {
                foreach (var statement in block.Statements)
                {
                    if (statement.SpanStart >= postfix.SpanStart)
                    {
                        break;
                    }

                    if (statement.Span.Contains(postfix.Span))
                    {
                        break;
                    }

                    var stmtText = statement.ToString();
                    if (ReferencesOperand(stmtText, targetToken) && ContainsGuardToken(stmtText))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static string ExtractTargetToken(ExpressionSyntax operand) => operand switch
    {
        IdentifierNameSyntax ident => ident.Identifier.ValueText,
        MemberAccessExpressionSyntax member => member.Name.Identifier.ValueText,
        ElementAccessExpressionSyntax elem => ExtractTargetToken(UnwrapParens(elem.Expression)),
        _ => operand.ToString().Trim(),
    };

    private static bool ReferencesOperand(string text, string targetToken)
    {
        if (string.IsNullOrEmpty(targetToken))
        {
            return false;
        }

        var index = 0;
        while ((index = text.IndexOf(targetToken, index, StringComparison.Ordinal)) >= 0)
        {
            var leftOk = index == 0 || !IsIdentifierChar(text[index - 1]);
            var end = index + targetToken.Length;
            var rightOk = end >= text.Length || !IsIdentifierChar(text[end]);
            if (leftOk && rightOk)
            {
                return true;
            }

            index = end;
        }

        return false;
    }

    private static bool IsIdentifierChar(char c) => char.IsLetterOrDigit(c) || c == '_';

    private static ExpressionSyntax UnwrapParens(ExpressionSyntax expr)
    {
        while (expr is ParenthesizedExpressionSyntax parens)
        {
            expr = parens.Expression;
        }

        return expr;
    }

    private static bool ContainsGuardToken(string text) =>
        text.IndexOf("null", StringComparison.Ordinal) >= 0
        || text.IndexOf("IsNullOrEmpty", StringComparison.Ordinal) >= 0
        || text.IndexOf("IsNullOrWhiteSpace", StringComparison.Ordinal) >= 0
        || text.IndexOf("ReferenceEquals", StringComparison.Ordinal) >= 0
        || text.IndexOf("IsNotNull", StringComparison.Ordinal) >= 0
        || text.IndexOf("ThrowIfNull", StringComparison.Ordinal) >= 0
        || text.IndexOf("HasValue", StringComparison.Ordinal) >= 0
        || text.IndexOf("TryGet", StringComparison.Ordinal) >= 0
        || text.IndexOf("TryParse", StringComparison.Ordinal) >= 0
        || text.IndexOf("Single(", StringComparison.Ordinal) >= 0
        || text.IndexOf("First(", StringComparison.Ordinal) >= 0
        || text.IndexOf("Assert.", StringComparison.Ordinal) >= 0
        || text.IndexOf("Require(", StringComparison.Ordinal) >= 0;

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
