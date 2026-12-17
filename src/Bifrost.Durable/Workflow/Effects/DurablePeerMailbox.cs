using System.Threading.Channels;

using Npgsql;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>Serializes request and reply exchanges on a single fenced stream. Dispose to hand the peer to another worker.</summary>
/// <remarks>One dedicated PostgreSQL session per owned peer. Set Pooling=false and use a direct connection. A failed exchange has an
/// uncertain outcome and is never retried automatically. The next exchange opens a new generation.</remarks>
public sealed class DurablePeerMailbox : IAsyncDisposable
{
    private readonly Channel<Pending> mailbox;
    private readonly Task pump;
    private readonly CancellationTokenSource stopping = new();
    private readonly NpgsqlConnection connection;
    private readonly string peer;
    private readonly Func<long, CancellationToken, ValueTask<Stream>> connect;
    private int disposed;

    private DurablePeerMailbox(NpgsqlConnection connection, string peer, int capacity,
        Func<long, CancellationToken, ValueTask<Stream>> connect)
    {
        this.connection = connection;
        this.peer = peer;
        this.connect = connect;
        this.mailbox = Channel.CreateBounded<Pending>(new BoundedChannelOptions(capacity) { SingleReader = true });
        this.pump = Task.Run(this.PumpAsync);
    }

    /// <summary>Tries to own the peer without waiting for its previous owner. Returns null when another worker owns it.</summary>
    /// <remarks>Pin the effects store's provider authority across workers. The connector must authenticate the peer and return
    /// only after it has atomically installed the supplied increasing generation, rejected stale generations and retired the
    /// previous session. The peer must retain its fence across reconnects. This requires a single PostgreSQL primary.</remarks>
    public static async Task<DurablePeerMailbox?> TryOpenAsync(NpgsqlDataSource store, Guid authority, string peer, int capacity,
        Func<long, CancellationToken, ValueTask<Stream>> connect, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(connect);
        ArgumentException.ThrowIfNullOrWhiteSpace(peer);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        var settings = new NpgsqlConnectionStringBuilder(store.ConnectionString);
        if (settings.Pooling || settings.Multiplexing || settings.NoResetOnClose)
            throw new ArgumentException("Peer ownership requires a dedicated, unpooled database session.", nameof(store));
        var connection = await store.OpenConnectionAsync(cancellationToken);
        try
        {
            await using var acquire = new NpgsqlCommand("""
                SELECT pg_try_advisory_lock(hashtextextended($1, 721035)) FROM bifrost_effects.provider_authority WHERE id=$2
                """, connection);
            acquire.Parameters.AddWithValue(peer);
            acquire.Parameters.AddWithValue(authority);
            var acquired = await acquire.ExecuteScalarAsync(cancellationToken);
            if (acquired is null) throw new InvalidOperationException("Unexpected provider authority.");
            if (acquired is true) return new(connection, peer, capacity, connect);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }

        await connection.DisposeAsync();
        return null;
    }

    /// <summary>Queues one exchange. Rejects overflow immediately. The exchange owns the stream only until it returns.</summary>
    public Task<T> ExchangeAsync<T>(Func<Stream, CancellationToken, ValueTask<T>> exchange, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        var completion = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!this.mailbox.Writer.TryWrite(new(
                async (stream, token) => completion.TrySetResult(await exchange(stream, token)),
                error =>
                {
                    if (error is OperationCanceledException canceled) completion.TrySetCanceled(canceled.CancellationToken);
                    else completion.TrySetException(error);
                }, cancellationToken)))
            throw new InvalidOperationException("The peer mailbox is full or closed.");
        return completion.Task;
    }

    /// <inheritdoc />
#pragma warning disable VSTHRD003 // This mailbox owns its single reader, explicitly scheduled on the thread pool.
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            await this.pump;
            return;
        }

        this.mailbox.Writer.TryComplete();
        await this.stopping.CancelAsync();
        try
        {
            await this.pump;
        }
        finally
        {
            this.stopping.Dispose();
        }
    }

#pragma warning restore VSTHRD003

    // Use a fresh transaction ID after acquiring the session lock, never an ID from a waiting transaction.
    private async Task PumpAsync()
    {
        await using var session = this.connection;
        Stream? stream = null;
        try
        {
            await foreach (var pending in this.mailbox.Reader.ReadAllAsync())
            {
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(pending.Token, this.stopping.Token);
                if (linked.IsCancellationRequested)
                {
                    pending.Fail(new OperationCanceledException(linked.Token));
                    continue;
                }

                try
                {
                    await using var check = new NpgsqlCommand(stream is null ? "SELECT pg_current_xact_id()::text::bigint" : "SELECT 1", session);
                    var value = await check.ExecuteScalarAsync(linked.Token);
                    stream ??= await this.connect((long)value!, linked.Token);
                    await pending.Run(stream, linked.Token);
                }
                catch (Exception error)
                {
                    pending.Fail(error);
                    if (stream is not null) await stream.DisposeAsync();
                    stream = null;
                    if (session.State != System.Data.ConnectionState.Open) break;
                }
            }
        }
        finally
        {
            this.mailbox.Writer.TryComplete();
            while (this.mailbox.Reader.TryRead(out var queued)) queued.Fail(new IOException("The peer owner has stopped."));
            if (stream is not null) await stream.DisposeAsync();
            if (session.State == System.Data.ConnectionState.Open)
            {
                await using var unlock = new NpgsqlCommand("SELECT pg_advisory_unlock(hashtextextended($1, 721035))", session);
                unlock.Parameters.AddWithValue(this.peer);
                await unlock.ExecuteNonQueryAsync();
            }
        }
    }

    private sealed record Pending(Func<Stream, CancellationToken, ValueTask> Run, Action<Exception> Fail, CancellationToken Token);
}
