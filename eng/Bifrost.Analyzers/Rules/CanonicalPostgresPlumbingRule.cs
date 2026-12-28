// =============================================================================
// <copyright file="CanonicalPostgresPlumbingRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI020 (U-21): keeps Npgsql plumbing in its canonical owners. It rejects a retry loop over
/// <c>PostgresException</c> or <c>NpgsqlException</c> outside <c>PostgresTransientRetry</c> and <c>FencedCommit</c>;
/// a direct <c>NpgsqlTransaction.CommitAsync</c> outside <c>FencedCommit</c> and the declared transaction owners;
/// <c>NpgsqlDataSourceBuilder</c> and <c>NpgsqlDataSource.Create</c> outside <c>BifrostNpgsqlDataSourceDefaults</c>;
/// <c>new NpgsqlCommandBuilder()</c>; <c>NpgsqlDbType.Array</c>, <c>IsDBNullAsync</c> and raw <c>IsDBNull</c> outside
/// <c>PgParamBuilder</c> and <c>PgRowReader</c>; every <c>NpgsqlParameterCollection.AddWithValue</c>; and a
/// non-constant interpolated command text with a hole whose type is not <c>QuotedPgIdentifier</c> or
/// <c>QualifiedPgObject</c>.
/// </summary>
/// <remarks>
/// The rule is registered and has no checks yet, and <c>scopes.json</c> activates it for no project.
/// <see cref="Register"/> registers one action that does nothing, because the analyzer build (RS1012) rejects a
/// compilation start method that registers none; the first real check replaces it.
/// </remarks>
internal static class CanonicalPostgresPlumbingRule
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

    /// <summary>Registers BFI020 for one compilation.</summary>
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
