using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Tests.Shared;

/// <summary>
/// A session that waits for the same row lock as the write under test, behind that write.
/// </summary>
/// <remarks>
/// A host continues to work after its write: when a lease is stale, the next owner claims the row at once. A case
/// that reads the row only then cannot tell a stale write that changed nothing from a late write. The harness
/// starts this session after it saw the write blocked and while the lease is still live. It queues for the same
/// tuple before the next owner. When the holder changes the tuple, the waiters can reach the new version in
/// either order, so the session waits for the writer's transaction first. Its SQL must lock the row, for example with
/// <c>FOR UPDATE</c>, and return the columns that the case checks. The lock stays until <see cref="DisposeAsync"/>,
/// so the case can read other tables before the next owner continues.
/// </remarks>
/// <param name="sql">The SQL that locks the row and returns the columns to check.</param>
[Bifrost.Conventions.LockWaitTimingControl]
internal sealed class LockWaitFollower(string sql) : IAsyncDisposable
{
    private readonly TaskCompletionSource<IReadOnlyList<IReadOnlyList<object?>>> rows =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly CancellationTokenSource stop = new();
    private NpgsqlConnection? connection;
    private NpgsqlTransaction? transaction;
    private Task? reading;

    /// <summary>
    /// Gets the rows that the SQL returned. The task ends when this session holds the row lock, which is after
    /// the transaction of the write under test ended. A database null is a <see langword="null"/> value.
    /// </summary>
    public Task<IReadOnlyList<IReadOnlyList<object?>>> Rows => this.rows.Task;

    /// <summary>Opens the session and starts its SQL, which then waits for the row lock.</summary>
    /// <remarks>
    /// Even a writer that has yet to change a row holds its virtual transaction ID until commit or rollback.
    /// Tracking that ID lets the follower distinguish transactions on a pooled connection.
    /// </remarks>
    /// <param name="connectionString">The connection string of the session.</param>
    /// <param name="cancellationToken">The token that cancels the start.</param>
    /// <param name="writers">For a takeover, the sessions whose blocked transactions must end first.</param>
    /// <returns>The process id of the session.</returns>
    internal async Task<int> StartAsync(string connectionString, CancellationToken cancellationToken, IReadOnlyList<int>? writers = null)
    {
        NpgsqlConnectionStringBuilder builder = new(connectionString) { Pooling = false };
        this.connection = new NpgsqlConnection(builder.ConnectionString);
        await this.connection.OpenAsync(cancellationToken);
        this.transaction = await this.connection.BeginTransactionAsync(cancellationToken);
        int processId = this.connection.ProcessID;
        string[] transactions = [];
        if (writers is not null)
        {
            await using NpgsqlCommand capture = new(
                "SELECT ARRAY(SELECT virtualxid FROM pg_locks WHERE pid = ANY(@writers) AND locktype = 'virtualxid' AND mode = 'ExclusiveLock' AND granted)",
                this.connection, this.transaction);
            PgParamBuilder.For(capture.Parameters).Array("writers", NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(writers.ToArray()));
            transactions = (string[])(await capture.ExecuteScalarAsync(cancellationToken))!;
            if (transactions.Length != writers.Count)
            {
                throw new LockWaitHarnessException("The follower could not identify every blocked writer transaction.");
            }
        }

        this.reading = Task.Run(() => this.ReadAsync(transactions), CancellationToken.None);
        return processId;
    }

    /// <summary>Ends the transaction of the session, which releases its row lock, and closes the session.</summary>
    /// <returns>A task that ends when the session is closed.</returns>
    public async ValueTask DisposeAsync()
    {
        if (this.connection is not { } open)
        {
            this.rows.TrySetCanceled();
            return;
        }

        this.connection = null;
        await this.stop.CancelAsync();
        if (this.reading is { } pending)
        {
            await pending;
        }

        this.rows.TrySetCanceled();
        try
        {
            if (this.transaction is { } owned)
            {
                await owned.RollbackAsync(CancellationToken.None);
            }
        }
        catch (NpgsqlException)
        {
        }
        catch (InvalidOperationException)
        {
        }

        await open.DisposeAsync();
        this.stop.Dispose();
    }

    private async Task ReadAsync(string[] transactions)
    {
        try
        {
            await ProcessForAsync(transactions, sql);
        }
        catch (Exception exception)
        {
            this.rows.TrySetException(exception);
        }

        async ValueTask ProcessForAsync(string[] transactions, string sql)
        {
            if (transactions.Length > 0)
            {
                await using NpgsqlCommand pending = new(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'virtualxid' AND virtualxid = ANY(@transactions) AND mode = 'ExclusiveLock' AND granted)",
                    this.connection, this.transaction);
                PgParamBuilder.For(pending.Parameters).TextArray("transactions", transactions);
                while (await pending.ExecuteScalarAsync(this.stop.Token) is true)
                {
                    await Task.Delay(10, this.stop.Token);
                }
            }

            List<IReadOnlyList<object?>> read = [];
            await using NpgsqlCommand command = new(sql, this.connection, this.transaction);
            await using (NpgsqlDataReader reader = await command.ExecuteReaderAsync(this.stop.Token))
            {
                while (await reader.ReadAsync(this.stop.Token))
                {
                    ProcessOver(read, reader);
                }
            }

            this.rows.TrySetResult(read);

            static void ProcessOver(List<IReadOnlyList<object?>> read, NpgsqlDataReader reader)
            {
                object?[] row = new object?[reader.FieldCount];
                for (int field = 0; field < row.Length; field++)
                {
                    row[field] = PgRowReader.Over(reader).IsNull(field) ? null : reader.GetValue(field);
                }

                read.Add(row);
            }
        }
    }
}
