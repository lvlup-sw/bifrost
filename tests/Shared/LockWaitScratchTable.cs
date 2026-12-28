using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// A small scratch table with one lease row, for the self-tests of <see cref="LockWaitHarness"/>.
/// Each instance has its own schema, which <see cref="DisposeAsync"/> drops.
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
internal sealed class LockWaitScratchTable : IAsyncDisposable
{
    private readonly QuotedPgIdentifier schema;

    private LockWaitScratchTable(string connectionString, QuotedPgIdentifier schema, DateTimeOffset leaseExpiry)
    {
        this.ConnectionString = connectionString;
        this.schema = schema;
        this.LeaseExpiry = leaseExpiry;
    }

    /// <summary>Gets the connection string of the database that holds the table.</summary>
    public string ConnectionString { get; }

    /// <summary>Gets the instant at which the lease of the row ends, in database time.</summary>
    public DateTimeOffset LeaseExpiry { get; }

    /// <summary>Gets the SQL that takes the row lock, which a holder session runs.</summary>
    public string LockRowSql => $"SELECT 1 FROM {this.schema}.lease WHERE id = 1 FOR UPDATE";

    /// <summary>Gets the SQL that reads the lease expiry of the row, which a holder session can run under its lock.</summary>
    public string LeaseExpirySql => $"SELECT expires_at FROM {this.schema}.lease WHERE id = 1";

    /// <summary>Gets the SQL that takes the row lock and returns the write count, which a follower session runs.</summary>
    public string LockRowAndReadWritesSql => $"SELECT writes FROM {this.schema}.lease WHERE id = 1 FOR UPDATE";

    /// <summary>Gets the SQL that makes the lease live for one more hour, as a renewal by the holder does.</summary>
    public string RenewSql => $"UPDATE {this.schema}.lease SET expires_at = clock_timestamp() + interval '1 hour' WHERE id = 1";

    /// <summary>Creates the table and its lease row. The lease ends <paramref name="lease"/> after database time now.</summary>
    /// <param name="connectionString">The connection string of a disposable database.</param>
    /// <param name="lease">How long the lease lasts.</param>
    /// <returns>The scratch table.</returns>
    public static async Task<LockWaitScratchTable> CreateAsync(string connectionString, TimeSpan lease)
    {
        var schema = PgIdentifier.Quote("lockwait_" + Guid.NewGuid().ToString("N"));
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        var connection = connectionScope.Connection;
        await using NpgsqlCommand command = new(
            $"CREATE SCHEMA {schema}; " +
            $"CREATE TABLE {schema}.lease (id int PRIMARY KEY, owner text NOT NULL, expires_at timestamptz NOT NULL, writes int NOT NULL DEFAULT 0); " +
            $"INSERT INTO {schema}.lease (id, owner, expires_at) VALUES (1, 'first', clock_timestamp() + make_interval(secs => @seconds)) " +
            "RETURNING expires_at",
            connection);
        PgParamBuilder.For(command.Parameters).Double("seconds", lease.TotalSeconds);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return new LockWaitScratchTable(connectionString, schema, reader.GetFieldValue<DateTimeOffset>(0));
    }

    /// <summary>
    /// A write that follows the ownership protocol: it locks the row, then samples <c>clock_timestamp()</c> once,
    /// then decides. An expired lease writes nothing.
    /// </summary>
    /// <param name="cancellationToken">The token that cancels the write.</param>
    /// <returns><c>Written</c> or <c>Stale</c>.</returns>
    public async Task<string> WriteLockingFirstAsync(CancellationToken cancellationToken)
    {
        await using var connectionScope = await this.OpenAsync(cancellationToken);
        var connection = connectionScope.Connection;
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (NpgsqlCommand @lock = new($"SELECT 1 FROM {this.schema}.lease WHERE id = 1 FOR UPDATE", connection, transaction))
        {
            await @lock.ExecuteNonQueryAsync(cancellationToken);
        }

        await using NpgsqlCommand decide = new(
            $"UPDATE {this.schema}.lease SET writes = writes + 1 WHERE id = 1 AND expires_at > clock_timestamp()",
            connection,
            transaction);
        int rows = await decide.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return rows == 1 ? "Written" : "Stale";
    }

    /// <summary>Queues a competing lock request before the write, as a supervisor renewing a busy lease does.</summary>
    /// <param name="cancellationToken">The token that cancels the write and the competing session.</param>
    /// <returns>The outcome of the write after the competing session releases the row.</returns>
    public async Task<string> WriteBehindAnotherWaiterAsync(CancellationToken cancellationToken)
    {
        await using var firstScope = await this.OpenAsync(cancellationToken);
        var first = firstScope.Connection;
        await using var observerScope = await this.OpenAsync(cancellationToken);
        var observer = observerScope.Connection;
        await using NpgsqlCommand takeLock = new(this.LockRowAndReadWritesSql, first);
        await using NpgsqlCommand blocked = new("SELECT cardinality(pg_blocking_pids(@pid)) > 0", observer);
        PgParamBuilder.For(blocked.Parameters).Int("pid", first.ProcessID);
        Task<int> waiting = takeLock.ExecuteNonQueryAsync(cancellationToken);
        while (await blocked.ExecuteScalarAsync(cancellationToken) is not true)
        {
            if (waiting.IsCompleted)
            {
                await waiting;
                throw new LockWaitHarnessException("The competing session did not wait for the holder.");
            }

            await Task.Delay(10, cancellationToken);
        }

        Task<string> write = this.WriteLockingFirstAsync(cancellationToken);
        await Task.WhenAll(waiting, write);
        return await write;
    }

    /// <summary>
    /// A broken write, kept as a control: it checks the lease before it waits for the lock, so it writes
    /// after the lease expired during the wait.
    /// </summary>
    /// <param name="cancellationToken">The token that cancels the write.</param>
    /// <returns><c>Written</c> or <c>Stale</c>.</returns>
    public async Task<string> WriteDecidingBeforeTheLockAsync(CancellationToken cancellationToken)
    {
        await using var connectionScope = await this.OpenAsync(cancellationToken);
        var connection = connectionScope.Connection;
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using NpgsqlCommand check = new($"SELECT expires_at > clock_timestamp() FROM {this.schema}.lease WHERE id = 1", connection, transaction);
        bool live = (bool)(await check.ExecuteScalarAsync(cancellationToken))!;
        if (!live)
        {
            return "Stale";
        }

        await using NpgsqlCommand write = new($"UPDATE {this.schema}.lease SET writes = writes + 1 WHERE id = 1", connection, transaction);
        await write.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return "Written";
    }

    /// <summary>A write that never touches the locked row, so it never blocks.</summary>
    /// <param name="cancellationToken">The token that cancels the write.</param>
    /// <returns><c>Written</c>.</returns>
    public async Task<string> WriteWithoutLockingAsync(CancellationToken cancellationToken)
    {
        await using var connectionScope = await this.OpenAsync(cancellationToken);
        var connection = connectionScope.Connection;
        await using NpgsqlCommand command = new("SELECT 1", connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
        return "Written";
    }

    /// <summary>A write that waits on the server for a long time without waiting for a lock, until it is cancelled.</summary>
    /// <param name="cancellationToken">The token that cancels the write.</param>
    /// <returns><c>Written</c>, when the sleep ends.</returns>
    public async Task<string> WriteSleepingAsync(CancellationToken cancellationToken)
    {
        await using var connectionScope = await this.OpenAsync(cancellationToken);
        var connection = connectionScope.Connection;
        await using NpgsqlCommand command = new("SELECT pg_sleep(120)", connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
        return "Written";
    }

    /// <summary>Reads how many writes the table has stored.</summary>
    /// <returns>The write count.</returns>
    public async Task<int> WritesAsync()
    {
        await using var connectionScope = await this.OpenAsync(CancellationToken.None);
        var connection = connectionScope.Connection;
        await using NpgsqlCommand command = new($"SELECT writes FROM {this.schema}.lease WHERE id = 1", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await using var connectionScope = await this.OpenAsync(CancellationToken.None);
        var connection = connectionScope.Connection;
        await using NpgsqlCommand command = new($"DROP SCHEMA {this.schema} CASCADE", connection);
        await command.ExecuteNonQueryAsync();
    }

    private ValueTask<WorkflowConnectionScope> OpenAsync(CancellationToken cancellationToken)
    {
        int commandTimeoutSeconds = Math.Max(180, (int)Math.Ceiling(TestTiming.Deadline(TimeSpan.FromSeconds(60)).TotalSeconds));
        NpgsqlConnectionStringBuilder builder = new(this.ConnectionString) { Pooling = false };
        builder.CommandTimeout = Math.Max(builder.CommandTimeout, commandTimeoutSeconds);
        return WorkflowConnectionScope.OpenDedicatedAsync(builder.ConnectionString, cancellationToken);
    }
}
