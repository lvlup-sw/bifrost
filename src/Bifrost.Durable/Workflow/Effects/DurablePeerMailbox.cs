using System.Threading.Channels;

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>Serializes request and reply exchanges on a single fenced stream. Dispose to hand the peer to another worker.</summary>
/// <remarks>One dedicated PostgreSQL session per owned peer. Set Pooling=false and use a direct connection. A failed exchange has an
/// uncertain outcome and is never retried automatically. The next exchange opens a new generation.</remarks>
public sealed class DurablePeerMailbox : IAsyncDisposable
{
    private readonly Channel<Pending> mailbox;
    private readonly TrackedLoopOwner pump = new();
    private readonly WorkflowConnectionScope connectionScope;
    private readonly string peer;
    private readonly Func<long, CancellationToken, ValueTask<Stream>> connect;
    private int disposed;

    private DurablePeerMailbox(WorkflowConnectionScope connectionScope, string peer, int capacity,
        Func<long, CancellationToken, ValueTask<Stream>> connect)
    {
        this.connectionScope = connectionScope;
        this.peer = peer;
        this.connect = connect;
        this.mailbox = Channel.CreateBounded<Pending>(new BoundedChannelOptions(capacity) { SingleReader = true });
        _ = this.pump.StartLoop(this, static (owner, token) => owner.PumpAsync(token));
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
        await using var setup = ResourceAcquisition.OwnAsync(
            await WorkflowConnectionScope.OpenDedicatedAsync(store, cancellationToken));
        await using var acquire = new NpgsqlCommand("""
            SELECT pg_try_advisory_lock(hashtextextended($1, 721035)) FROM bifrost_effects.provider_authority WHERE id=$2
            """, setup.Value.Connection);
        PgParamBuilder.For(acquire.Parameters)
            .Text(peer)
            .Uuid(authority);
        var acquired = await acquire.ExecuteScalarAsync(cancellationToken);
        if (acquired is null)
        {
            throw new InvalidOperationException("Unexpected provider authority.");
        }

        return acquired is true ? setup.TransferTo(new DurablePeerMailbox(setup.Value, peer, capacity, connect)) : null;
    }

    /// <summary>Queues one exchange. Rejects overflow immediately. The exchange owns the stream only until it returns.</summary>
    public Task<T> ExchangeAsync<T>(Func<Stream, CancellationToken, ValueTask<T>> exchange, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        var pending = new Pending<T>(exchange, cancellationToken);
        if (!this.mailbox.Writer.TryWrite(pending))
        {
            throw new InvalidOperationException("The peer mailbox is full or closed.");
        }

        return pending.Completion;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) == 0)
        {
            this.mailbox.Writer.TryComplete();
        }

        await this.pump.DisposeAsync();
    }

    // Use a fresh transaction ID after acquiring the session lock, never an ID from a waiting transaction.
    private async Task PumpAsync(CancellationToken stopping)
    {
        await using var scope = new PumpSessionScope(this);
        await foreach (var pending in this.mailbox.Reader.ReadAllAsync(CancellationToken.None))
        {
            if (!await this.ProcessPendingExchangeAsync(scope, pending, stopping))
            {
                break;
            }
        }
    }

    private async ValueTask<bool> ProcessPendingExchangeAsync(PumpSessionScope scope, Pending pending, CancellationToken stopping)
    {
        using var linked = DeadlineScope.Link(pending.Token, stopping);
        if (linked.Token.IsCancellationRequested)
        {
            pending.Fail(new OperationCanceledException(linked.Token));
            return true;
        }

        try
        {
            await using var check = new NpgsqlCommand(
                scope.Stream is null ? "SELECT pg_current_xact_id()::text::bigint" : "SELECT 1",
                scope.Connection);
            var value = await check.ExecuteScalarAsync(linked.Token);
            scope.Stream ??= await this.connect(
                (long)(value ?? throw new InvalidOperationException("Missing transaction id.")),
                linked.Token);
            await pending.RunAsync(scope.Stream, linked.Token);
            return true;
        }
        catch (Exception error)
        {
            pending.Fail(error);
            await scope.DisposeStreamAsync();
            return scope.Connection.State == System.Data.ConnectionState.Open;
        }
    }

    private async ValueTask UnlockIfOpenAsync()
    {
        var session = this.connectionScope.Connection;
        if (session.State != System.Data.ConnectionState.Open)
        {
            return;
        }

        await using var unlock = new NpgsqlCommand("SELECT pg_advisory_unlock(hashtextextended($1, 721035))", session);
        PgParamBuilder.For(unlock.Parameters).Text(this.peer);
        await unlock.ExecuteNonQueryAsync();
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class PumpSessionScope(DurablePeerMailbox owner) : IAsyncDisposable
    {
        public Stream? Stream;

        public NpgsqlConnection Connection => owner.connectionScope.Connection;

        public async ValueTask DisposeStreamAsync()
        {
            if (this.Stream is not { } active)
            {
                return;
            }

            this.Stream = null;
            await active.DisposeAsync();
        }

        public async ValueTask DisposeAsync()
        {
            owner.mailbox.Writer.TryComplete();
            while (owner.mailbox.Reader.TryRead(out var queued))
            {
                queued.Fail(new IOException("The peer owner has stopped."));
            }

            await using var connection = owner.connectionScope;
            await this.DisposeStreamAsync();
            await owner.UnlockIfOpenAsync();
        }
    }

    private abstract class Pending(CancellationToken token)
    {
        internal CancellationToken Token { get; } = token;

        internal abstract ValueTask RunAsync(Stream stream, CancellationToken cancellationToken);

        internal abstract void Fail(Exception error);
    }

    private sealed class Pending<T>(Func<Stream, CancellationToken, ValueTask<T>> exchange, CancellationToken token) : Pending(token)
    {
        private readonly TaskCompletionSource<T> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task<T> Completion => this.completion.Task;

        internal override async ValueTask RunAsync(Stream stream, CancellationToken cancellationToken) =>
            this.completion.TrySetResult(await exchange(stream, cancellationToken));

        internal override void Fail(Exception error)
        {
            if (error is OperationCanceledException canceled)
            {
                this.completion.TrySetCanceled(canceled.CancellationToken);
                return;
            }

            this.completion.TrySetException(error);
        }
    }
}
