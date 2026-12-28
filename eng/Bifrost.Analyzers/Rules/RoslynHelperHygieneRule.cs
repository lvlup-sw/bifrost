// =============================================================================
// <copyright file="RoslynHelperHygieneRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI025 (U-21): keeps Roslyn plumbing in <c>RoslynUnwrap</c> and <c>RoslynSymbols</c>. It rejects
/// <c>symbol.Locations[0]</c>, an inline unwrap of <c>SpecialType.System_Nullable_T</c>, a raw loop that strips
/// <c>ParenthesizedExpressionSyntax</c> or <c>IConversionOperation</c> wrappers, and an unchecked index into
/// <c>AttributeData.ConstructorArguments</c>, each outside the declared owners.
/// </summary>
/// <remarks>
/// The rule is registered and has no checks yet, and <c>scopes.json</c> activates it for no project.
/// <see cref="Register"/> registers one action that does nothing, because the analyzer build (RS1012) rejects a
/// compilation start method that registers none; the first real check replaces it.
/// </remarks>
internal static class RoslynHelperHygieneRule
{
    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>
    /// Gets the names of the values that the rule reads from the <c>settings</c> object of its scope with
    /// <see cref="RuleScope.Setting"/>. The scope file may carry no other setting name for this rule.
    /// </summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Registers BFI025 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems, which the analyzer reports as the configuration diagnostic.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        start.RegisterSyntaxTreeAction(static _ => { });
        _ = scope;
        _ = symbols;
        _ = reporter;
        _ = problems;
    }
}
