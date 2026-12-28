using System.Diagnostics;
using System.Transactions;

using Bifrost.Postgres;
using Bifrost.Transport;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.EntityFrameworkCore;

/// <summary>One live database wait edge, with no statement text, payloads or relation names.</summary>
public sealed record ProducerBlocker(int WaitingPid, string? WaitingTransaction, int BlockingPid, string? BlockingTransaction,
    string ResourceClass);

public sealed partial class ProducerStore
{
    /// <summary>Samples waits for specified producer backend IDs. Use a monitoring pool with independent headroom.</summary>
    public static async Task<IReadOnlyList<ProducerBlocker>> ObserveBlockersAsync(NpgsqlDataSource monitor,
        IReadOnlyCollection<int> backendIds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(monitor);
        ArgumentNullException.ThrowIfNull(backendIds);
        await using var command = monitor.CreateCommand("""
            SELECT DISTINCT w.pid,w.backend_xid::text,b.pid,b.backend_xid::text,l.locktype
            FROM pg_stat_activity w
            JOIN pg_locks l ON l.pid=w.pid AND NOT l.granted
            CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) blocker(pid)
            JOIN pg_stat_activity b ON b.pid=blocker.pid AND w.datid=b.datid
            WHERE w.datname=current_database() AND w.pid=ANY($1)
            ORDER BY 1,3,5
            """);
        using var ids = PooledUnnestColumn<int>.Rent(backendIds.Count);
        int index = 0;
        foreach (int pid in backendIds)
        {
            ids[index++] = pid;
        }

        PgParamBuilder.For(command.Parameters).Array(NpgsqlDbType.Integer, ids);
        var rows = new List<ProducerBlocker>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new(reader.GetInt32(0), PgRowReader.Over(reader).StringOrNull(1),
                reader.GetInt32(2), PgRowReader.Over(reader).StringOrNull(3), reader.GetString(4)));
        }

        return rows;
    }

    /// <summary>Retries the complete database-only command after a serialization failure or deadlock.
    /// Reconcile any uncertain outcome using the same command ID.</summary>
    public Task<bool> ExecuteSerializableAsync(string authenticatedTenant, Guid commandId, int maxAttempts,
        Func<ProducerSession, Task> write, CancellationToken cancellationToken = default) =>
        this.ExecuteAttemptsAsync(authenticatedTenant, commandId, maxAttempts, write, System.Data.IsolationLevel.Serializable, cancellationToken);

    // A confirmation failure can never turn a committed attempt into a retry.
    private async Task<bool> ExecuteAttemptsAsync(string authenticatedTenant, Guid commandId, int maxAttempts,
        Func<ProducerSession, Task> write, System.Data.IsolationLevel isolation, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(write);
        ArgumentOutOfRangeException.ThrowIfEqual(commandId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxAttempts);
        if (authenticatedTenant != this.tenant) throw new UnauthorizedAccessException();
        if (InsideScopedWrite.Value || Transaction.Current is not null)
            throw new InvalidOperationException("The outer owner must retry the whole transaction.");

        using var operation = ProducerAdmission.Trace.StartActivity("producer.transaction");
        var retry = PostgresTransientRetry.Start(maxAttempts);
        while (true)
        {
            using var span = ProducerAdmission.Trace.StartActivity("producer.attempt");
            span?.SetTag("db.attempt", retry.Attempt);
            ProducerSession session;
            bool inserted;
            ScopedPgTransaction? active = null;
            try
            {
                await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
                var connection = connectionScope.Connection;
                await using var attempt = await connectionScope.BeginRepeatableAttemptAsync(isolation, cancellationToken);
                active = attempt;
                var transaction = attempt.Transaction;
                await RecordPostgresAttemptAsync(span, connection, transaction, cancellationToken);
                session = new ProducerSession(this.tenant, commandId, this.owner, connection, transaction);
                inserted = await session.StageAsync(write, cancellationToken);
                await FencedCommit.CommitAsync(attempt, cancellationToken);
            }
            catch (Exception error) when (error.GetBaseException() is PostgresException pg &&
                IsRetryableConflict(pg, isolation) && retry.ShouldRetry(pg, active))
            {
                RecordFailure(span, error);
                span?.SetTag("db.outcome", "retry");
                var window = Math.Min(retry.Attempt, 100) * 10;
                await retry.DelayNextAsync(RetryTiming.Milliseconds(1, window + 1), cancellationToken);
                continue;
            }
            catch (Exception error) when (error.GetBaseException() is PostgresException pg &&
                IsRetryableConflict(pg, isolation))
            {
                RecordFailure(span, error);
                span?.SetTag("db.outcome", "exhausted");
                operation?.SetStatus(ActivityStatusCode.Error, "exhausted");
                throw;
            }

            span?.SetTag("db.outcome", inserted ? "committed" : "duplicate");
            await session.ConfirmAsync();
            return inserted;
        }
    }

    private static bool IsRetryableConflict(PostgresException error, System.Data.IsolationLevel isolation) =>
        PostgresTransientRetry.IsDefiniteServerRollbackSqlState(error.SqlState) &&
        (isolation == System.Data.IsolationLevel.Serializable || error.SqlState == PostgresErrorCodes.DeadlockDetected);

    private static async ValueTask RecordPostgresAttemptAsync(
        Activity? span, NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        if (span is not { IsAllDataRequested: true })
        {
            return;
        }

        await using var read = new NpgsqlCommand("SELECT pg_current_xact_id()::xid::text", connection, transaction);
        span.SetTag("db.postgresql.backend_pid", connection.ProcessID);
        span.SetTag("db.postgresql.transaction", (string?)await read.ExecuteScalarAsync(cancellationToken));
    }
}
