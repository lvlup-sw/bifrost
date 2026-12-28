// =============================================================================
// <copyright file="BoundedBufferAndArrayPoolRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI021 (U-21): keeps pooled and unbounded buffers in the shared buffer owners. It rejects a raw
/// <c>ArrayPool&lt;T&gt;.Shared.Rent</c> or <c>Return</c>, a custom <c>IBufferWriter&lt;byte&gt;</c> implementation, a
/// <c>Stream.ReadAsync</c> loop that doubles its buffer without a bound, a raw <c>PipeReader</c> newline-framing loop,
/// <c>SHA256.HashData</c> or <c>SHA256.Create</c> over a UTF-8 text conversion, and a wrapper of
/// <c>TensorPrimitives.CosineSimilarity</c>, each outside the declared owners. The span and buffer namespaces
/// themselves (<c>System.Buffers</c>, <c>Span&lt;T&gt;</c>, <c>MemoryMarshal</c>, <c>BitOperations</c>,
/// <c>System.IO.Pipelines</c>) stay free to use.
/// </summary>
/// <remarks>
/// The rule is registered and has no checks yet, and <c>scopes.json</c> activates it for no project.
/// <see cref="Register"/> registers one action that does nothing, because the analyzer build (RS1012) rejects a
/// compilation start method that registers none; the first real check replaces it.
/// </remarks>
internal static class BoundedBufferAndArrayPoolRule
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

    /// <summary>Registers BFI021 for one compilation.</summary>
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
