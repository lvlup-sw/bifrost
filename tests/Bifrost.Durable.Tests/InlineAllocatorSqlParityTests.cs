// =============================================================================
// <copyright file="InlineAllocatorSqlParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Text.RegularExpressions;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The fused workflow path runs three allocator statements inline, as prepared statements, instead of calling their
/// <c>LANGUAGE sql</c> functions, which PostgreSQL re-plans on every call. This test keeps each inline copy equal to
/// the installed function body, with the function's parameters replaced by positional casts, so a migration that
/// changes a function cannot leave the inline copy behind.
/// </summary>
public sealed partial class InlineAllocatorSqlParityTests
{
    private const string DatabaseVariable = "BIFROST_ALLOCATION_TEST_CONN";

    /// <summary>Verifies each inline statement against the installed function body.</summary>
    /// <remarks>PostgreSQL lists argument names before result names. The type list contains only inputs.</remarks>
    /// <param name="function">The allocator function.</param>
    /// <param name="constant">The private constant that holds its inline copy.</param>
    [Test]
    [SkipIfNoDatabase]
    [Arguments("complete_lease_batch_fast", "CompleteLeaseBatchSql")]
    [Arguments("try_record_and_lease_direct_batch_fast", "TryRecordAndLeaseDirectBatchSql")]
    [Arguments("handoff_freed_slots_batch_fast", "HandOffFreedSlotsBatchSql")]
    public async Task InlineStatementMatchesInstalledFunctionBody(string function, string constant)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(DatabaseVariable)!);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        await using (var transaction = await connectionScope.Connection.BeginTransactionAsync())
        {
            await new PostgresAllocator().InitializeAsync(transaction);
            await FencedCommit.CommitOnceAsync(transaction);
        }

        await using var command = dataSource.CreateCommand(
            """
            SELECT p.prosrc, p.proargnames, array(SELECT format_type(t, NULL) FROM unnest(p.proargtypes) AS t)
            FROM pg_proc AS p
            JOIN pg_namespace AS n ON n.oid = p.pronamespace
            WHERE n.nspname = 'bifrost_allocation' AND p.proname = $1
            """);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = function });
        await using var reader = await command.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        string body = reader.GetString(0);
        string[] names = reader.GetFieldValue<string[]>(1);
        string[] types = reader.GetFieldValue<string[]>(2);
        await Assert.That(await reader.ReadAsync()).IsFalse();

        for (int i = 0; i < types.Length; i++)
        {
            string cast = ShortType(types[i]);
            body = Regex.Replace(body, $@"\b{names[i]}\b", $"${i + 1}::{cast}", RegexOptions.CultureInvariant);
        }

        string inline = (string)typeof(PostgresAllocator)
            .GetField(constant, BindingFlags.NonPublic | BindingFlags.Static)!
            .GetValue(null)!;

        await Assert.That(Normalize(inline)).IsEqualTo(Normalize(body));
    }

    private static string ShortType(string formatted) => formatted switch
    {
        "integer" => "int",
        "integer[]" => "int[]",
        "timestamp with time zone[]" => "timestamptz[]",
        _ => formatted,
    };

    /// <summary>Strips SQL line comments outside single-quoted literals before collapsing whitespace.</summary>
    private static string Normalize(string sql)
    {
        string stripped = SqlLiteralOrLineComment().Replace(
            sql,
            static match => match.Groups[1].Success ? "\n" : match.Value);
        return Whitespace().Replace(stripped, " ").Trim().TrimEnd(';').Trim();
    }

    [GeneratedRegex(@"'(?:''|[^'])*'|(--[^\r\n]*)", RegexOptions.CultureInvariant)]
    private static partial Regex SqlLiteralOrLineComment();

    [GeneratedRegex(@"\s+", RegexOptions.CultureInvariant)]
    private static partial Regex Whitespace();

    internal sealed class SkipIfNoDatabaseAttribute()
        : SkipAttribute($"Set {DatabaseVariable} to a disposable PostgreSQL database")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(DatabaseVariable)));
    }
}
