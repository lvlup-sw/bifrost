// =============================================================================
// <copyright file="ZeroArrowControlFlowRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI019 (U-21): keeps every callable on a line of sight. It rejects (1) control flow deeper than two levels in one
/// callable root, where a non-guard <c>if</c> body, an <c>else</c> block, a loop, a <c>switch</c> statement,
/// <c>try</c>, <c>catch</c>, <c>finally</c>, <c>lock</c>, a braced <c>using</c>, a lambda or non-static local function
/// inside a nested block, a higher-order LINQ call that takes a lambda, a nested conditional expression and a
/// <c>switch</c> expression inside a <c>switch</c> arm each add one level, and a guard clause, a <c>using</c>
/// declaration, an <c>else if</c> chain and a single <c>switch</c> expression add none; (2) an <c>else</c> after a
/// body that cannot reach its end; (3) an <c>if</c> whose only statement is another <c>if</c>, both without
/// <c>else</c>; (4) an <c>if</c> without <c>else</c> at the tail of a callable or loop body that holds two or more
/// statements or nested control flow; and (5) in the hot-path assemblies, a lambda or non-static local function that
/// captures a local or a parameter.
/// </summary>
/// <remarks>
/// The rule is registered and has no checks yet, and <c>scopes.json</c> activates it for no project.
/// <see cref="Register"/> registers one action that does nothing, because the analyzer build (RS1012) rejects a
/// compilation start method that registers none; the first real check replaces it.
/// </remarks>
internal static class ZeroArrowControlFlowRule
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

    /// <summary>Registers BFI019 for one compilation.</summary>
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
