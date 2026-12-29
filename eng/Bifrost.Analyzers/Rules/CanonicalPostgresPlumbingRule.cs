// =============================================================================
// <copyright file="CanonicalPostgresPlumbingRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI020 (U-21): keeps Npgsql plumbing in its canonical owners, the source-shared types of
/// <c>src/Shared/Postgres</c>. The rule is active for every project that references Npgsql, tests and benchmarks
/// included, and it does nothing in a compilation that does not see Npgsql.
/// </summary>
/// <remarks>
/// <para>The rule reports eight bans under its own id. Each owner list is a list of the scope file.</para>
/// <list type="number">
/// <item><description>
/// A retry loop over a Postgres fault, outside <see cref="RetryOwners"/> (<c>PostgresTransientRetry</c>,
/// <c>FencedCommit</c>). <see cref="CanonicalPostgresPlumbingRetryLoop"/> defines the loop. A catch whose filter
/// calls a method of <see cref="RetryGates"/> (<c>PostgresTransientRetry.ShouldRetry</c>) is valid in every type.
/// </description></item>
/// <item><description>
/// A call or a method group of <c>Commit</c> or <c>CommitAsync</c> on <c>NpgsqlTransaction</c>, outside
/// <see cref="CommitOwners"/> (<c>FencedCommit</c>, and each transaction owner that the scope file declares).
/// </description></item>
/// <item><description>
/// <c>new NpgsqlDataSourceBuilder</c>, its <c>Build</c> and <c>BuildMultiHost</c>, and the static
/// <c>NpgsqlDataSource.Create</c>, outside <see cref="DataSourceOwners"/> (<c>BifrostNpgsqlDataSourceDefaults</c>).
/// </description></item>
/// <item><description><c>new NpgsqlCommandBuilder</c>, in every type.</description></item>
/// <item><description>
/// A read of <c>NpgsqlDbType.Array</c>, a cast of a constant number that carries its flag, or construction of
/// an array parameter outside <see cref="ArrayOwners"/> (<c>PgParamBuilder</c>). A prepared statement may
/// still look up an array type or reuse an existing typed parameter.
/// </description></item>
/// <item><description>
/// <c>IsDBNull</c> and <c>IsDBNullAsync</c> of <c>DbDataReader</c>, outside <see cref="NullCheckOwners"/>
/// (<c>PgRowReader</c>).
/// </description></item>
/// <item><description><c>NpgsqlParameterCollection.AddWithValue</c>, in every type.</description></item>
/// <item><description>
/// A command text with a part that is neither a constant nor of a type in <see cref="IdentifierTypes"/>
/// (<c>QuotedPgIdentifier</c>, <c>QualifiedPgObject</c>), in every type. The texts are the string arguments of a
/// construction of <c>NpgsqlCommand</c> or <c>NpgsqlBatchCommand</c> and of a call that returns one, and the value
/// assigned to <c>CommandText</c>. <see cref="CanonicalPostgresPlumbingCommandText"/> defines the parts.
/// </description></item>
/// </list>
/// <para>
/// The rule also carries the two tightenings that the plan pairs with it, and reports each under the id of the
/// rule that it tightens. As BFI011: <c>new NpgsqlConnection</c> and <c>OpenConnection</c>,
/// <c>OpenConnectionAsync</c> and <c>CreateConnection</c> of <c>NpgsqlDataSource</c>, outside
/// <see cref="ConnectionOwners"/> (<c>WorkflowConnectionScope</c>). As BFI001: the <c>Notification</c> event and
/// <c>Wait</c> and <c>WaitAsync</c> of <c>NpgsqlConnection</c>, outside <see cref="NotificationOwners"/>
/// (<c>PostgresNotificationSession</c>). They are active where BFI020 is active, whatever the scope of BFI011 and
/// BFI001 says, because the closed world of this rule is wider than theirs.
/// </para>
/// <para>Decisions where the plan left a choice. Each takes the strict reading.</para>
/// <list type="bullet">
/// <item><description>
/// An owner is matched by its full metadata name and never by its assembly. The owners are compiled into several
/// assemblies, and <c>Bifrost.Schema</c> compiles them into <c>Bifrost.Schema.Postgres</c>, so the scope file names
/// both namespaces. A type nested in an owner is the owner. No attribute, file path or class name grants anything,
/// and the top-level <c>owners</c>, <c>symbols</c> and <c>restrictions</c> of the shared schema are rejected, so a
/// name written there cannot be mistaken for an exemption.
/// </description></item>
/// <item><description>
/// The ADO.NET base of an Npgsql member is the same member. <c>DbTransaction.Commit</c>,
/// <c>IDbTransaction.Commit</c>, <c>DbDataSource.OpenConnectionAsync</c>, <c>IDataRecord.IsDBNull</c>,
/// <c>DbCommand.CommandText</c> and <c>catch (DbException)</c> are restricted like their Npgsql forms, because a
/// receiver typed as the base would otherwise be the bypass.
/// </description></item>
/// <item><description>
/// The retry loop is any loop kind, and any Postgres fault, not only a deadlock or a serialization failure. A loop
/// that swallows a unique violation for one item and goes on to the next has the same shape and fails too; the
/// catch belongs in a method that the loop calls.
/// </description></item>
/// <item><description>
/// The data source ban covers the construction of the builder and its <c>Build</c>, and not the other members of
/// the builder. <c>BifrostNpgsqlDataSourceDefaults.CreatePooled</c> hands the builder to a caller's callback, which
/// must be able to configure it (<c>UseVector</c>, <c>UseLoggerFactory</c>).
/// </description></item>
/// <item><description>
/// <c>NpgsqlDbType.Array</c> and <c>IsDBNull</c> have separate owners. The plan names <c>PgParamBuilder</c> and
/// <c>PgRowReader</c> together; neither needs what the other owns.
/// </description></item>
/// <item><description>
/// The diagnostics name the exact owner of the broken ban, not the <c>entryPoint</c> of the scope file, which is the
/// summary of all of them.
/// </description></item>
/// </list>
/// </remarks>
internal static class CanonicalPostgresPlumbingRule
{
    /// <summary>The list of the types that may hold a retry loop over a Postgres fault.</summary>
    public const string RetryOwners = "retryOwners";

    /// <summary>The list of the methods, each <c>Namespace.Type.Method</c>, whose call in a catch filter makes a retry loop valid.</summary>
    public const string RetryGates = "retryGates";

    /// <summary>The list of the types that may commit an <c>NpgsqlTransaction</c>.</summary>
    public const string CommitOwners = "commitOwners";

    /// <summary>The list of the types that may build an <c>NpgsqlDataSource</c>.</summary>
    public const string DataSourceOwners = "dataSourceOwners";

    /// <summary>The types that may set <c>NpgsqlDbType.Array</c> and construct array parameters.</summary>
    public const string ArrayOwners = "arrayOwners";

    /// <summary>The list of the types that may call <c>IsDBNull</c> and <c>IsDBNullAsync</c>.</summary>
    public const string NullCheckOwners = "nullCheckOwners";

    /// <summary>The list of the types that a part of a command text may have.</summary>
    public const string IdentifierTypes = "identifierTypes";

    /// <summary>The list of the types that may open or construct an <c>NpgsqlConnection</c> (reported as BFI011).</summary>
    public const string ConnectionOwners = "connectionOwners";

    /// <summary>The list of the types that may use the notification event and wait of a connection (reported as BFI001).</summary>
    public const string NotificationOwners = "notificationOwners";

    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(
        RetryOwners,
        RetryGates,
        CommitOwners,
        DataSourceOwners,
        ArrayOwners,
        NullCheckOwners,
        IdentifierTypes,
        ConnectionOwners,
        NotificationOwners);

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
        if (!scope.Owners.IsEmpty || !scope.Symbols.IsEmpty || !scope.Restrictions.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' reads its owners from 'lists'; it takes no 'owners', 'symbols' or 'restrictions'");
        }

        foreach (var gate in scope.List(RetryGates))
        {
            if (gate.LastIndexOf('.') <= 0)
            {
                problems.Add("rule '" + scope.Id + "' names retry gate '" + gate + "', which is not a 'Namespace.Type.Method'");
            }
        }

        var resolved = CanonicalPostgresPlumbingSymbols.Resolve(symbols);
        if (resolved is null)
        {
            return;
        }

        var checker = new CanonicalPostgresPlumbingChecker(scope, resolved, reporter);
        start.RegisterOperationAction(checker.CheckInvocation, OperationKind.Invocation);
        start.RegisterOperationAction(checker.CheckMethodReference, OperationKind.MethodReference);
        start.RegisterOperationAction(checker.CheckCreation, OperationKind.ObjectCreation);
        start.RegisterOperationAction(checker.CheckAssignment, OperationKind.SimpleAssignment, OperationKind.CompoundAssignment);
        start.RegisterOperationAction(checker.CheckFieldReference, OperationKind.FieldReference);
        start.RegisterOperationAction(checker.CheckEventReference, OperationKind.EventReference);
        start.RegisterOperationAction(checker.CheckCast, OperationKind.Conversion);
        start.RegisterSyntaxNodeAction(checker.CheckCatch, SyntaxKind.CatchClause);
    }
}
