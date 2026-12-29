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
/// location, which a suppression scoped to the offending code cannot reach. A using alias of
/// the attribute hides its name from this scan, so the alias itself is reported. The only way to
/// turn a rule off is a recorded exception in <c>eng/conventions/exceptions.json</c>.
/// </summary>
internal static class SuppressionGuard
{
    /// <summary>Registers the guard for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="found">Receives one description for each suppression.</param>
    /// <param name="blockVsthrdSuppressions">Whether to also reject VSTHRD002 and VSTHRD103 suppressions.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        ConcurrentQueue<string> found,
        bool blockVsthrdSuppressions = false) =>
        start.RegisterSyntaxTreeAction(context => Scan(context, start.Compilation, found, blockVsthrdSuppressions));

    private static void Scan(
        SyntaxTreeAnalysisContext context,
        Compilation compilation,
        ConcurrentQueue<string> found,
        bool blockVsthrdSuppressions)
    {
        var root = context.Tree.GetRoot(context.CancellationToken);
        var line = (SyntaxNodeOrToken node) => context.Tree.GetLineSpan(node.Span, context.CancellationToken).StartLinePosition.Line + 1;
        bool isCompilerSynthesizedTree = !System.IO.Path.IsPathRooted(context.Tree.FilePath)
            || context.Tree.FilePath.IndexOf("/obj/", System.StringComparison.Ordinal) >= 0
            || context.Tree.FilePath.IndexOf("\\obj\\", System.StringComparison.Ordinal) >= 0;
        foreach (var pragma in root.DescendantTrivia(descendIntoTrivia: true)
            .Select(trivia => trivia.GetStructure())
            .OfType<PragmaWarningDirectiveTriviaSyntax>()
            .Where(pragma => pragma.DisableOrRestoreKeyword.IsKind(SyntaxKind.DisableKeyword)))
        {
            if (pragma.ErrorCodes.Count == 0 && !isCompilerSynthesizedTree)
            {
                found.Enqueue(context.Tree.FilePath + "(" + line(pragma) + ") disables all warnings, including BFI rules, with #pragma");
            }

            foreach (var id in pragma.ErrorCodes.Select(code => code.ToString().Trim()).Where(code => IsProtected(code, blockVsthrdSuppressions)))
            {
                found.Enqueue(context.Tree.FilePath + "(" + line(pragma) + ") disables " + id + " with #pragma");
            }
        }

        ScanAliases(root, context, compilation, found);
        SemanticModel? model = null;
        foreach (var attribute in root.DescendantNodes().OfType<AttributeSyntax>())
        {
            var name = attribute.Name.ToString();
            if (!name.EndsWith("SuppressMessage", System.StringComparison.Ordinal) && !name.EndsWith("SuppressMessageAttribute", System.StringComparison.Ordinal))
            {
                continue;
            }

            var argumentList = attribute.ArgumentList;
            if (argumentList is null)
            {
                continue;
            }

            var checkIdArgument = argumentList.Arguments
                .FirstOrDefault(arg => string.Equals(arg.NameColon?.Name.Identifier.ValueText, "checkId", System.StringComparison.Ordinal))
                ?? argumentList.Arguments
                    .Where(arg => arg.NameColon is null && arg.NameEquals is null)
                    .Skip(1)
                    .FirstOrDefault();
            if (checkIdArgument is null)
            {
                continue;
            }

            string text;
            if (checkIdArgument.Expression is LiteralExpressionSyntax literal)
            {
                text = literal.Token.ValueText;
            }
            else
            {
                model ??= compilation.GetSemanticModel(context.Tree);
                var constant = model.GetConstantValue(checkIdArgument.Expression, context.CancellationToken);
                text = constant.HasValue && constant.Value is string value ? value : string.Empty;
            }

            var id = text.Split(':')[0].Trim();
            if (IsProtected(id, blockVsthrdSuppressions))
            {
                found.Enqueue(context.Tree.FilePath + "(" + line(attribute) + ") suppresses " + id + " with [" + name + "]");
            }
        }
    }

    private static void ScanAliases(
        SyntaxNode root,
        SyntaxTreeAnalysisContext context,
        Compilation compilation,
        ConcurrentQueue<string> found)
    {
        foreach (var directive in root.DescendantNodes(node => node is CompilationUnitSyntax or BaseNamespaceDeclarationSyntax)
            .OfType<UsingDirectiveSyntax>())
        {
            if (directive.Alias is not { Name: { } alias } || !IsSuppressionType(directive, context, compilation))
            {
                continue;
            }

            var line = context.Tree.GetLineSpan(directive.Span, context.CancellationToken).StartLinePosition.Line + 1;
            found.Enqueue(context.Tree.FilePath + "(" + line + ") hides [SuppressMessage] behind the using alias " + alias);
        }
    }

    private static bool IsSuppressionType(UsingDirectiveSyntax directive, SyntaxTreeAnalysisContext context, Compilation compilation) =>
        compilation.GetSemanticModel(context.Tree).GetTypeInfo(directive.NamespaceOrType, context.CancellationToken).Type is INamedTypeSymbol type
        && TypeNames.FullName(type) is "System.Diagnostics.CodeAnalysis.SuppressMessageAttribute"
            or "System.Diagnostics.CodeAnalysis.UnconditionalSuppressMessageAttribute";

    private static bool IsProtected(string id, bool blockVsthrdSuppressions) =>
        BfiCatalog.Find(id) is not null
        || (blockVsthrdSuppressions
            && (string.Equals(id, "VSTHRD002", System.StringComparison.Ordinal)
                || string.Equals(id, "VSTHRD103", System.StringComparison.Ordinal)));
}
