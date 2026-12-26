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
/// directly during <c>dotnet build</c> across Rings 1–3. A postfix <c>!</c> is permitted only when
/// accompanied by a non-trivial rationale comment on the same line or immediately preceding line.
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
        if (string.IsNullOrEmpty(path)
            || path.IndexOf("/obj/", StringComparison.Ordinal) >= 0
            || path.IndexOf("\\obj\\", StringComparison.Ordinal) >= 0
            || path.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        if (HasAdjacentRationaleComment(postfix))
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
