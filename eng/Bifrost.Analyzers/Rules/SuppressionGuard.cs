// =============================================================================
// <copyright file="SuppressionGuard.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Finds source suppressions of BFI ids. The compiler honors <c>#pragma warning disable</c>
/// and <c>[SuppressMessage]</c> even for a diagnostic that is not configurable, so a class
/// could exempt itself. The guard reports each one as <c>BFI000</c> without a source
/// location, which a suppression scoped to the offending code cannot reach. The only way to
/// turn a rule off is a recorded exception in <c>eng/conventions/exceptions.json</c>.
/// </summary>
internal static class SuppressionGuard
{
    /// <summary>Registers the guard for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="found">Receives one description for each suppression.</param>
    public static void Register(CompilationStartAnalysisContext start, ConcurrentQueue<string> found) =>
        start.RegisterSyntaxTreeAction(context => Scan(context, found));

    private static void Scan(SyntaxTreeAnalysisContext context, ConcurrentQueue<string> found)
    {
        var root = context.Tree.GetRoot(context.CancellationToken);
        var line = (SyntaxNodeOrToken node) => context.Tree.GetLineSpan(node.Span, context.CancellationToken).StartLinePosition.Line + 1;
        bool isCompilerSynthesizedTree = !System.IO.Path.IsPathRooted(context.Tree.FilePath)
            || context.Tree.FilePath.Contains("/obj/", System.StringComparison.Ordinal)
            || context.Tree.FilePath.Contains("\\obj\\", System.StringComparison.Ordinal);
        foreach (var pragma in root.DescendantTrivia(descendIntoTrivia: true)
            .Select(trivia => trivia.GetStructure())
            .OfType<PragmaWarningDirectiveTriviaSyntax>()
            .Where(pragma => pragma.DisableOrRestoreKeyword.IsKind(SyntaxKind.DisableKeyword)))
        {
            if (pragma.ErrorCodes.Count == 0 && !isCompilerSynthesizedTree)
            {
                found.Enqueue(context.Tree.FilePath + "(" + line(pragma) + ") disables all warnings, including BFI rules, with #pragma");
            }

            foreach (var id in pragma.ErrorCodes.Select(code => code.ToString().Trim()).Where(IsBfi))
            {
                found.Enqueue(context.Tree.FilePath + "(" + line(pragma) + ") disables " + id + " with #pragma");
            }
        }

        foreach (var attribute in root.DescendantNodes().OfType<AttributeSyntax>())
        {
            var name = attribute.Name.ToString();
            if (!name.EndsWith("SuppressMessage", System.StringComparison.Ordinal) && !name.EndsWith("SuppressMessageAttribute", System.StringComparison.Ordinal))
            {
                continue;
            }

            var checkId = attribute.ArgumentList?.Arguments.Skip(1).FirstOrDefault()?.Expression as LiteralExpressionSyntax;
            var text = checkId?.Token.ValueText ?? string.Empty;
            var id = text.Split(':')[0].Trim();
            if (IsBfi(id))
            {
                found.Enqueue(context.Tree.FilePath + "(" + line(attribute) + ") suppresses " + id + " with [" + name + "]");
            }
        }
    }

    private static bool IsBfi(string id) => BfiCatalog.Find(id) is not null;
}
