using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// A session that waits for the same row lock as the write under test, behind that write.
/// </summary>
/// <remarks>
/// A host continues to work after its write: when a lease is stale, the next owner claims the row at once. A case
/// that reads the row only then cannot tell a stale write that changed nothing from a late write. The harness
/// starts this session after it saw the write blocked and while the lease is still live. PostgreSQL gives a row
/// lock to its waiters in the order in which they arrived, so this session gets the lock when the transaction of
/// the write ends, and before a session that came later. Its SQL must lock the row, for example with
/// <c>FOR UPDATE</c>, and return the columns that the case checks. The lock stays until <see cref="DisposeAsync"/>,
/// so the case can read other tables before the next owner continues.
/// </remarks>
/// <param name="sql">The SQL that locks the row and returns the columns to check.</param>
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
    /// <param name="connectionString">The connection string of the session.</param>
    /// <param name="cancellationToken">The token that cancels the start.</param>
    /// <returns>The process id of the session.</returns>
    internal async Task<int> StartAsync(string connectionString, CancellationToken cancellationToken)
    {
        NpgsqlConnectionStringBuilder builder = new(connectionString) { Pooling = false };
        this.connection = new NpgsqlConnection(builder.ConnectionString);
        await this.connection.OpenAsync(cancellationToken);
        this.transaction = await this.connection.BeginTransactionAsync(cancellationToken);
        int processId = this.connection.ProcessID;
        this.reading = Task.Run(this.ReadAsync, CancellationToken.None);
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

    private async Task ReadAsync()
    {
        try
        {
            List<IReadOnlyList<object?>> read = [];
            await using NpgsqlCommand command = new(sql, this.connection, this.transaction);
            await using (NpgsqlDataReader reader = await command.ExecuteReaderAsync(this.stop.Token))
            {
                while (await reader.ReadAsync(this.stop.Token))
                {
                    object?[] row = new object?[reader.FieldCount];
                    for (int field = 0; field < row.Length; field++)
                    {
                        row[field] = await reader.IsDBNullAsync(field, this.stop.Token) ? null : reader.GetValue(field);
                    }

                    read.Add(row);
                }
            }

            this.rows.TrySetResult(read);
        }
        catch (Exception exception)
        {
            this.rows.TrySetException(exception);
        }
    }
}
