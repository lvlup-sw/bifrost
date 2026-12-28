// =============================================================================
// <copyright file="RunGatedFixtureWrite.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// The tables whose rows a run row gates, in the order in which a fixture may write them. This is the lock order of the
/// kernel after the run row, so the queue row is last.
/// </summary>
internal enum RunGatedTable
{
    /// <summary>The table <c>bifrost_server.workflow_timer</c>.</summary>
    Timer,

    /// <summary>The table <c>bifrost_server.workflow_approval</c>.</summary>
    Approval,

    /// <summary>The table <c>bifrost_server.workflow_signal_cursor</c>.</summary>
    SignalCursor,

    /// <summary>The table <c>bifrost_server.workflow_child_link</c>.</summary>
    ChildLink,

    /// <summary>The table <c>bifrost_server.workflow_child_wait</c>.</summary>
    ChildWait,

    /// <summary>The table <c>bifrost_server.workflow_join_barrier</c>.</summary>
    JoinBarrier,

    /// <summary>The table <c>bifrost_server.workflow_queue</c>.</summary>
    Queue,
}

/// <summary>One statement that writes one run-gated table, for <see cref="RunGatedFixtureWrite.RunAsync"/>.</summary>
/// <param name="Table">The table that the statement writes.</param>
/// <param name="Sql">
/// One statement. It starts with <c>UPDATE</c>, the name of its table with the schema, and an alias. It joins
/// <see cref="RunGatedFixtureWrite.Held"/>, and its <c>WHERE</c> starts with the run key of the target row:
/// <c>(t.tenant, t.workflow_name, t.workflow_version, t.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)</c>.
/// The columns of a child table have the prefix <c>parent_</c>. Only <c>AND</c> conditions may follow, and an <c>OR</c>
/// among them stands in parentheses. It may read <c>@tenant</c>, and <c>@past</c>, which is one time for all
/// statements: one second before the clock of the database when the runs were held.
/// </param>
/// <param name="Bind">Binds the named parameters of the caller. It is null when the statement has none.</param>
internal readonly record struct RunGatedStatement(RunGatedTable Table, string Sql, Action<PgParamBuilder>? Bind = null);

/// <summary>
/// Writes the wait rows and the queue rows of runs from a test, with the locks that the kernel takes and in its order.
/// </summary>
/// <remarks>
/// <para>
/// A host can run while a fixture writes. The kernel holds the run row before it touches a timer, approval, signal
/// cursor, child link, child wait or join barrier row of the run, and it takes the queue row last. A fixture that
/// writes these rows without the run row, or the queue row first, can deadlock with the kernel.
/// </para>
/// <para>
/// So one transaction locks the generation rows of the tenant (shared), then the run rows in key order with
/// <c>FOR NO KEY UPDATE</c>. Only then does it write, one table for each statement, and only rows of the runs it holds.
/// There is no retry: a deadlock here is a new defect of the lock order, and the test must fail on it.
/// </para>
/// <para>
/// The transaction waits for each session that holds one of the run rows. Do not call it while the test holds one.
/// </para>
/// </remarks>
internal static partial class RunGatedFixtureWrite
{
    /// <summary>
    /// The runs that the transaction holds, as a row source for the <c>FROM</c> clause of a statement. A run that
    /// started after the locks is not in it, so a statement that matches its target with the run key of <c>held</c>
    /// writes no row of a run that is not held.
    /// </summary>
    public const string Held = "jsonb_to_recordset(@held) AS held(workflow_name text, workflow_version integer, scope text)";

    private const string TimerDue =
        $"""
        UPDATE bifrost_server.workflow_timer AS t SET due_at = @past
        FROM {Held}
        WHERE (t.tenant, t.workflow_name, t.workflow_version, t.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
          AND t.status = 'Pending' AND (@visit::uuid IS NULL OR t.timer_id = @visit)
        """;

    private const string ApprovalDue =
        $"""
        UPDATE bifrost_server.workflow_approval AS a SET timeout_at = @past
        FROM {Held}
        WHERE (a.tenant, a.workflow_name, a.workflow_version, a.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
          AND a.status = 'Pending' AND (@visit::uuid IS NULL OR a.approval_id = @visit)
        """;

    private const string SignalCursorDue =
        $"""
        UPDATE bifrost_server.workflow_signal_cursor AS c SET timeout_at = @past
        FROM {Held}
        WHERE (c.tenant, c.workflow_name, c.workflow_version, c.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
          AND c.status = 'Pending' AND (@visit::uuid IS NULL OR c.cursor_id = @visit)
        """;

    /// <summary>
    /// The queue rows of the waits that the three statements before it made due. A wait row has the time <c>@past</c>
    /// only when this transaction wrote it, so a queue row with no open wait of its kind and id is not counted.
    /// </summary>
    private const string QueueDue =
        $"""
        UPDATE bifrost_server.workflow_queue AS q SET not_before = @past, pool = COALESCE(@pool, q.pool)
        FROM {Held}
        WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
          AND (@visit::uuid IS NULL OR q.invocation_id = @visit)
          AND (q.queue_kind, q.invocation_id) IN (
              SELECT 2, t.timer_id FROM bifrost_server.workflow_timer AS t WHERE t.tenant = @tenant AND t.status = 'Pending' AND t.due_at = @past
              UNION ALL
              SELECT 4, c.cursor_id FROM bifrost_server.workflow_signal_cursor AS c WHERE c.tenant = @tenant AND c.status = 'Pending' AND c.timeout_at = @past
              UNION ALL
              SELECT 5, a.approval_id FROM bifrost_server.workflow_approval AS a WHERE a.tenant = @tenant AND a.status = 'Pending' AND a.timeout_at = @past)
        """;

    private static readonly string[] TableNames =
    [
        "bifrost_server.workflow_timer",
        "bifrost_server.workflow_approval",
        "bifrost_server.workflow_signal_cursor",
        "bifrost_server.workflow_child_link",
        "bifrost_server.workflow_child_wait",
        "bifrost_server.workflow_join_barrier",
        "bifrost_server.workflow_queue",
    ];

    /// <summary>
    /// Makes each open timer, approval deadline and signal deadline of the held runs due, with their queue rows, in one
    /// commit.
    /// </summary>
    /// <param name="connection">An open connection with no transaction.</param>
    /// <param name="tenant">The tenant of the runs.</param>
    /// <param name="scope">The scope of the runs, or null for each run of the tenant.</param>
    /// <param name="pool">The pool to which the queue rows move, or null when they stay in their pool.</param>
    /// <param name="visit">The id of one timer, approval or signal cursor, or null for each open wait of the runs.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The number of queue rows that became due. Each is the row of an open wait that became due with it.</returns>
    public static Task<int> MakeWaitsDueAsync(
        NpgsqlConnection connection,
        string tenant,
        string? scope = null,
        string? pool = null,
        Guid? visit = null,
        CancellationToken cancellationToken = default)
    {
        Action<PgParamBuilder> ofVisit = bind => bind.Uuid("visit", visit);
        return RunAsync(
            connection,
            tenant,
            scope,
            [
                new(RunGatedTable.Timer, TimerDue, ofVisit),
                new(RunGatedTable.Approval, ApprovalDue, ofVisit),
                new(RunGatedTable.SignalCursor, SignalCursorDue, ofVisit),
                new(RunGatedTable.Queue, QueueDue, bind => bind.Uuid("visit", visit).Text("pool", pool)),
            ],
            cancellationToken);
    }

    /// <summary>Holds the runs, then runs the statements in their order and commits them as one set.</summary>
    /// <param name="connection">An open connection with no transaction.</param>
    /// <param name="tenant">The tenant of the runs. A statement reads it as <c>@tenant</c>.</param>
    /// <param name="scope">The scope of the runs, or null for each run of the tenant.</param>
    /// <param name="writes">The statements, with their tables in the order of <see cref="RunGatedTable"/>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The number of rows that the last statement wrote.</returns>
    /// <exception cref="ArgumentException">
    /// A statement comes after one of a later table, does not start with <c>UPDATE</c> and its table, holds a second
    /// statement, or does not match the run key of its target with <see cref="Held"/>. The check runs before the
    /// transaction starts, so a wrong list fails each run.
    /// </exception>
    public static async Task<int> RunAsync(
        NpgsqlConnection connection,
        string tenant,
        string? scope,
        IReadOnlyList<RunGatedStatement> writes,
        CancellationToken cancellationToken = default)
    {
        RefuseUngatedWrites(writes);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await HoldGenerationsAsync(transaction, tenant, cancellationToken);
        var (held, past) = await HoldRunsAsync(transaction, tenant, scope, cancellationToken);
        int written = 0;
        foreach (var write in writes)
        {
            written = await WriteAsync(transaction, write, tenant, held, past, cancellationToken);
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return written;
    }

    private static void RefuseUngatedWrites(IReadOnlyList<RunGatedStatement> writes)
    {
        var last = RunGatedTable.Timer;
        foreach (var write in writes)
        {
            string target = $"UPDATE {TableNames[(int)write.Table]} ";
            if (write.Table < last || !IsOneGatedWrite(write.Sql, target))
            {
                throw new ArgumentException(
                    $"A statement of {write.Table} must not come after one of {last}. It must be one statement that starts with \"{target}\" and an alias, joins RunGatedFixtureWrite.Held, and matches the run key of the alias with held first in its WHERE.",
                    nameof(writes));
            }

            last = write.Table;
        }
    }

    /// <summary>
    /// Returns true when the text is one statement that writes its own table, and only rows of the held runs. PostgreSQL
    /// allows a second write in an <c>UPDATE</c> only before it, in a <c>WITH</c> clause, or after a semicolon.
    /// </summary>
    private static bool IsOneGatedWrite(string sql, string target) =>
        sql.StartsWith(target, StringComparison.Ordinal) && !sql.Contains(';', StringComparison.Ordinal) && sql.Contains(Held, StringComparison.Ordinal) && OnlyHeldRowsRegex().IsMatch(sql);

    /// <summary>
    /// Matches an <c>UPDATE</c> whose <c>WHERE</c> starts with the whole run key of its own alias against <c>held</c>. A
    /// join alone is not enough: with a filter on the tenant only, PostgreSQL also writes the rows of a run that is not
    /// held. The rest of the text is <c>AND</c> conditions, with no <c>OR</c> outside parentheses, because that would
    /// write rows without the key.
    /// </summary>
    [GeneratedRegex(
        """
        \AUPDATE\s\S+\sAS\s(?<row>\w+)\s+SET\s.+?
        \sFROM\sjsonb_to_recordset\(@held\)\sAS\sheld\([^()]*\)(?:(?!\bWHERE\b).)*
        \bWHERE\s+
        \(\k<row>\.(?<parent>(?:parent_)?)tenant,\s*\k<row>\.\k<parent>workflow_name,\s*\k<row>\.\k<parent>workflow_version,\s*\k<row>\.\k<parent>scope\)
        \s*=\s*
        \(@tenant,\s*held\.workflow_name,\s*held\.workflow_version,\s*held\.scope\)
        (?:\s+AND\b(?:\((?<open>)|\)(?<-open>)|(?(open)|(?!\bOR\b))[^()])*(?(open)(?!)))?
        \s*\z
        """,
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.IgnorePatternWhitespace | RegexOptions.Singleline)]
    private static partial Regex OnlyHeldRowsRegex();

    /// <summary>
    /// Takes the first lock of the kernel order, on each generation row of the tenant. The wait paths of the kernel take
    /// the same shared lock, so they do not wait for it. An operator verb or a new generation of a scope takes the row
    /// exclusively, so it waits until this transaction ends. That keeps it from a delete of a queue row while this
    /// transaction holds the run.
    /// </summary>
    private static async Task HoldGenerationsAsync(NpgsqlTransaction transaction, string tenant, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT 1 FROM bifrost_allocation.generation AS g
            WHERE g.tenant = @tenant
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE
            """,
            transaction.Connection,
            transaction);
        PgParamBuilder.For(command.Parameters).Text("tenant", tenant);
        _ = await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Takes the run rows in the key order and with the lock strength of <c>apply_wait_inputs_v1</c>. The statement ends
    /// before a write starts. It returns the keys of the rows it holds, and one sample of the clock less one second. The
    /// sample is read after the last lock, because the aggregate reads each row first.
    /// </summary>
    private static async Task<(string Held, DateTimeOffset Past)> HoldRunsAsync(
        NpgsqlTransaction transaction,
        string tenant,
        string? scope,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            WITH held AS MATERIALIZED (
                SELECT wr.workflow_name, wr.workflow_version, wr.scope
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = @tenant AND (@scope::text IS NULL OR wr.scope = @scope)
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                FOR NO KEY UPDATE)
            SELECT COALESCE(jsonb_agg(held), '[]'::jsonb)::text, clock_timestamp() - interval '1 second' FROM held
            """,
            transaction.Connection,
            transaction);
        PgParamBuilder.For(command.Parameters).Text("tenant", tenant).Text("scope", scope);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        _ = await reader.ReadAsync(cancellationToken);
        var row = PgRowReader.Over(reader);
        return (row.String(0), row.DateTimeOffset(1));
    }

    private static async Task<int> WriteAsync(
        NpgsqlTransaction transaction,
        RunGatedStatement write,
        string tenant,
        string held,
        DateTimeOffset past,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(write.Sql, transaction.Connection, transaction);
        var bind = PgParamBuilder.For(command.Parameters).Text("tenant", tenant).Jsonb("held", held).TimestampTz("past", past);
        write.Bind?.Invoke(bind);
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
