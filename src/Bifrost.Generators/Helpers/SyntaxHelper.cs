// -----------------------------------------------------------------------
// <copyright file="SyntaxHelper.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Generators.Helpers;

/// <summary>
/// Provides helper methods for common Roslyn syntax operations.
/// </summary>
internal static class SyntaxHelper
{
    /// <summary>
    /// Removes syntax wrappers that do not change the fluent receiver represented by an expression.
    /// </summary>
    /// <param name="expression">The expression to unwrap.</param>
    /// <returns>The innermost non-transparent expression.</returns>
    public static ExpressionSyntax StripTransparent(ExpressionSyntax expression) =>
        RoslynUnwrap.TransparentSyntax(expression) ?? expression;
}
