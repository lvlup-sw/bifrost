// =============================================================================
// <copyright file="CancellationAndDeadlineScopeRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI023 (U-21): keeps timeouts and linked cancellation in <c>DeadlineScope</c>. It rejects
/// <c>CancellationTokenSource.CreateLinkedTokenSource</c>, <c>CancelAfter</c> and
/// <c>new CancellationTokenSource(TimeSpan)</c> outside <c>DeadlineScope</c> and <c>TrackedLoopOwner</c>; a read of the
/// token of a <c>DeadlineScope</c> that no <c>catch (OperationCanceledException)</c> block with a call of
/// <c>Translate</c> covers; and an unfiltered <c>catch (OperationCanceledException) { throw; }</c> in a method that
/// also translates <c>catch (Exception)</c> or calls <c>TrySetCanceled</c>.
/// </summary>
/// <remarks>
/// The rule is registered and has no checks yet, and <c>scopes.json</c> activates it for no project.
/// <see cref="Register"/> registers one action that does nothing, because the analyzer build (RS1012) rejects a
/// compilation start method that registers none; the first real check replaces it.
/// </remarks>
internal static class CancellationAndDeadlineScopeRule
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

    /// <summary>Registers BFI023 for one compilation.</summary>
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
