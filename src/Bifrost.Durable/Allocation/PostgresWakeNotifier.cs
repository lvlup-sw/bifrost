using System.Collections.Concurrent;
using System.Data;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Allocation;

/// <summary>Multiplexes coalesced PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> pool wake signals across dispatchers sharing a data source.</summary>
public sealed class PostgresWakeNotifier : IPoolWakeNotifier
{
    /// <summary>PostgreSQL asynchronous notification channel used for pool wake signals.</summary>
    public const string ChannelName = "bifrost_pool_wake";

    private const string ListenSql = "LISTEN bifrost_pool_wake";
    private const string UnlistenSql = "UNLISTEN *";
    private const string NotifySql = "SELECT pg_notify('bifrost_pool_wake', $1)";

    private static readonly ConditionalWeakTable<NpgsqlDataSource, PostgresWakeNotifier> SharedInstances = new();
    private static readonly ConditionalWeakTable<NpgsqlDataSource, NpgsqlDataSource> DedicatedListenerSources = new();

    private readonly NpgsqlDataSource dataSource;
    private readonly TimeSpan reconnectDelay;
    private readonly ConcurrentDictionary<string, PoolChannelState> pools = new(StringComparer.Ordinal);
    private readonly Lock lifecycleGate = new();
    private readonly CancellationTokenSource disposeCts = new();
    private readonly CancellationToken disposeToken;
    private CancellationTokenSource? listenerCts;
    private Task? listenerTask;
    private int activeScopeCount;
    private bool standaloneListenerRequested;
    private bool listenerStartedForCurrentGeneration;
    private volatile bool listening;
    private volatile bool listenerDisabled;
    private TaskCompletionSource<bool> readySignal = CreateSignal();
    private bool disposed;
    private long notificationCount;
    private long sentNotifyCommandCount;

    /// <summary>Initializes a wake notifier backed by <paramref name="dataSource"/>.</summary>
    /// <param name="dataSource">PostgreSQL data source used for coalesced notifications and the multiplexed listener session.</param>
    /// <param name="reconnectDelay">Optional backoff applied before reconnecting a dropped listener session.</param>
    public PostgresWakeNotifier(NpgsqlDataSource dataSource, TimeSpan? reconnectDelay = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        TimeSpan resolvedReconnect = reconnectDelay ?? TimeSpan.FromMilliseconds(250);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(resolvedReconnect, TimeSpan.Zero, nameof(reconnectDelay));
        this.dataSource = dataSource;
        this.reconnectDelay = resolvedReconnect;
        this.disposeToken = this.disposeCts.Token;
    }

    /// <summary>Total number of PostgreSQL <c>NOTIFY</c> payloads received by this multiplexer.</summary>
    public long NotificationCount => Interlocked.Read(ref this.notificationCount);

    /// <summary>Whether a listener was started for this notifier, so that its connection state is meaningful.</summary>
    /// <remarks>A data source with a pool of two or fewer connections never listens and relies on polling.</remarks>
    public bool ListenerStarted => this.listenerTask is not null && !this.listenerDisabled;

    /// <summary>Whether the listener session currently holds <c>LISTEN</c> on the wake channel.</summary>
    public bool IsListening => this.listening;

    /// <summary>Total number of coalesced <c>pg_notify</c> SQL commands executed by this notifier.</summary>
    public long SentNotifyCommandCount => Interlocked.Read(ref this.sentNotifyCommandCount);

    /// <summary>Returns the shared <see cref="PostgresWakeNotifier"/> associated with <paramref name="dataSource"/>.</summary>
    /// <param name="dataSource">Data source to look up or bind.</param>
    /// <returns>The shared wake notifier instance for <paramref name="dataSource"/>.</returns>
    public static PostgresWakeNotifier SharedFor(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        lock (SharedInstances)
        {
            if (SharedInstances.TryGetValue(dataSource, out var existing) && !existing.IsDisposed)
            {
                return existing;
            }

            var created = new PostgresWakeNotifier(dataSource);
            SharedInstances.AddOrUpdate(dataSource, created);
            return created;
        }
    }

    internal static void BindDedicatedListenerDataSource(NpgsqlDataSource primary, NpgsqlDataSource dedicatedListener)
    {
        ArgumentNullException.ThrowIfNull(primary);
        ArgumentNullException.ThrowIfNull(dedicatedListener);
        DedicatedListenerSources.AddOrUpdate(primary, dedicatedListener);
    }

    internal static bool TryGetDedicatedListenerDataSource(NpgsqlDataSource primary, out NpgsqlDataSource? dedicatedListener)
    {
        ArgumentNullException.ThrowIfNull(primary);
        return DedicatedListenerSources.TryGetValue(primary, out dedicatedListener);
    }

    private bool IsDisposed
    {
        get
        {
            lock (this.lifecycleGate)
            {
                return this.disposed;
            }
        }
    }

    /// <summary>Stages a parameterized <c>pg_notify</c> wake for <paramref name="pool"/> inside an active read-committed transaction.</summary>
    /// <param name="transaction">Active transaction that will deliver the notification upon commit.</param>
    /// <param name="pool">Target physical pool name.</param>
    /// <param name="cancellationToken">Cancellation token for the command.</param>
    /// <returns>A task representing the staged notification command.</returns>
    public static async Task NotifyInTransactionAsync(
        NpgsqlTransaction transaction,
        string pool,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Pool wake notifications require a read-committed transaction.");
        }

        await using var command = new NpgsqlCommand(NotifySql, connection, transaction);
        PgParamBuilder.For(command.Parameters).Text(pool);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Reads the current monotonic wake epoch for <paramref name="pool"/> before polling for eligible work.</summary>
    /// <param name="pool">Physical pool name.</param>
    /// <returns>The current monotonic epoch value for <paramref name="pool"/>.</returns>
    public long ReadEpoch(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var state = this.GetPoolState(pool);
        return Volatile.Read(ref state.Epoch);
    }

    /// <summary>Pulses in-process waiters on <paramref name="pool"/> immediately without issuing a database command.</summary>
    /// <param name="pool">Physical pool name.</param>
    public void PulseLocal(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        this.PulsePool(this.GetPoolState(pool));
    }

    /// <summary>Pulses local waiters immediately and schedules a coalesced background <c>pg_notify</c> for <paramref name="pool"/>.</summary>
    /// <param name="pool">Physical pool name.</param>
    public void ScheduleNotify(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var state = this.GetPoolState(pool);
        this.PulsePool(state);
        if (Volatile.Read(ref this.disposed))
        {
            return;
        }

        _ = this.TryEnqueueOrStartNotifyFlush(pool, state, throwIfDisposed: false, out _);
    }

    /// <summary>Pulses local waiters and executes or coalesces onto a post-commit <c>pg_notify</c> for <paramref name="pool"/>.</summary>
    /// <param name="pool">Physical pool name.</param>
    /// <param name="cancellationToken">Cancellation token for awaiting the coalesced notification.</param>
    /// <returns>A task that completes once a <c>pg_notify</c> started after this call completes.</returns>
    public ValueTask NotifyAsync(string pool, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed), this);
        cancellationToken.ThrowIfCancellationRequested();

        var state = this.GetPoolState(pool);
        this.PulsePool(state);

        _ = this.TryEnqueueOrStartNotifyFlush(pool, state, throwIfDisposed: true, out Task? batchTask);
        ObjectDisposedException.ThrowIf(batchTask is null, this);
        return cancellationToken.CanBeCanceled
            ? new ValueTask(batchTask.WaitAsync(cancellationToken))
            : new ValueTask(batchTask);
    }

    private bool TryEnqueueOrStartNotifyFlush(string pool, PoolChannelState state, bool throwIfDisposed, out Task? batchTask)
    {
        lock (state.Sync)
        {
            ObjectDisposedException.ThrowIf(state.Disposed && throwIfDisposed, this);
            if (state.Disposed)
            {
                batchTask = null;
                return false;
            }

            if (!state.FlushRunning)
            {
                state.FlushRunning = true;
                var active = CreateSignal();
                state.ActiveBatch = active;
                state.FlushTask = this.StartNotifyFlushTask(pool, state);
                batchTask = active.Task;
                return true;
            }

            var queued = state.QueuedBatch ??= CreateSignal();
            batchTask = queued.Task;
            return true;
        }
    }

    private Task StartNotifyFlushTask(string pool, PoolChannelState state) =>
        Task.Run(() => this.FlushNotifyBatchesAsync(pool, state), CancellationToken.None);

    /// <summary>Waits until <paramref name="pool"/> advances past <paramref name="observedEpoch"/> or <paramref name="fallbackDelay"/> elapses.</summary>
    /// <param name="pool">Physical pool name.</param>
    /// <param name="observedEpoch">Wake epoch captured before the most recent empty grant poll.</param>
    /// <param name="fallbackDelay">Maximum idle wait when no notification arrives or the listener connection is unavailable.</param>
    /// <param name="cancellationToken">Cancellation token for the idle wait.</param>
    /// <returns><see langword="true"/> if woken by a local or PostgreSQL notification; <see langword="false"/> if <paramref name="fallbackDelay"/> elapsed.</returns>
    public ValueTask<bool> WaitForWakeAsync(
        string pool,
        long observedEpoch,
        TimeSpan fallbackDelay,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfLessThan(fallbackDelay, TimeSpan.Zero);
        cancellationToken.ThrowIfCancellationRequested();

        if (fallbackDelay == TimeSpan.Zero)
        {
            return ValueTask.FromResult(false);
        }

        var state = this.GetPoolState(pool);
        if (Volatile.Read(ref state.Epoch) != observedEpoch)
        {
            return ValueTask.FromResult(true);
        }

        this.EnsureListenerRunning();
        return FallbackWaiter.WaitAsync(state, observedEpoch, fallbackDelay, cancellationToken);
    }

    internal Task<bool> GetWakeSignal(string pool, long observedEpoch)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var state = this.GetPoolState(pool);
        if (Volatile.Read(ref state.Epoch) != observedEpoch)
        {
            return Task.FromResult(true);
        }

        this.EnsureListenerRunning();
        TaskCompletionSource<bool> signalSource = EnsureWakeSignal(state);
        return Volatile.Read(ref state.Epoch) != observedEpoch ? Task.FromResult(true) : signalSource.Task;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        CancellationTokenSource? ctsToStop;
        Task? taskToAwait;
        List<Task>? flushTasks;
        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
            this.standaloneListenerRequested = false;
            this.activeScopeCount = 0;
            this.listenerStartedForCurrentGeneration = false;
            ctsToStop = this.listenerCts;
            taskToAwait = this.listenerTask;
            this.listenerCts = null;
            this.listenerTask = null;
            flushTasks = this.MarkPoolsDisposedUnderLifecycleGate();
        }

        await this.disposeCts.CancelAsync();
        if (ctsToStop is not null)
        {
            await ctsToStop.CancelAsync();
        }

        if (taskToAwait is not null)
        {
            await AwaitAllIgnoringCancellationAsync([taskToAwait]);
        }

        if (flushTasks is { Count: > 0 })
        {
            await AwaitAllIgnoringCancellationAsync([.. flushTasks]);
        }

        ctsToStop?.Dispose();
        this.disposeCts.Dispose();
        lock (SharedInstances)
        {
            if (SharedInstances.TryGetValue(this.dataSource, out var current) && ReferenceEquals(current, this))
            {
                SharedInstances.Remove(this.dataSource);
            }
        }
    }

    private List<Task>? MarkPoolsDisposedUnderLifecycleGate()
    {
        List<Task>? flushTasks = null;
        foreach (var pair in this.pools)
        {
            if (TryMarkSinglePoolDisposed(pair.Value, out Task? activeFlush) && activeFlush is not null)
            {
                (flushTasks ??= []).Add(activeFlush);
            }
        }

        return flushTasks;
    }

    private static bool TryMarkSinglePoolDisposed(PoolChannelState poolState, out Task? flushTask)
    {
        lock (poolState.Sync)
        {
            poolState.Disposed = true;
            flushTask = poolState.FlushTask;
            return flushTask is not null;
        }
    }

    private static async Task AwaitAllIgnoringCancellationAsync(Task[] tasks)
    {
        try
        {
            await Task.WhenAll(tasks);
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <inheritdoc />
    IAsyncDisposable IPoolWakeNotifier.AcquireScope() => this.AcquireScope();

    internal ListenerScope AcquireScope()
    {
        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return default;
            }

            this.activeScopeCount++;
        }

        this.EnsureListenerRunning();
        return new ListenerScope(this);
    }

    internal async Task WaitUntilListeningOrDisabledAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        if (this.listening || this.listenerDisabled || timeout <= TimeSpan.Zero)
        {
            return;
        }

        this.EnsureListenerRunning();
        if (this.listening || this.listenerDisabled)
        {
            return;
        }

        try
        {
            await Volatile.Read(ref this.readySignal).Task.WaitAsync(timeout, cancellationToken);
        }
        catch (TimeoutException)
        {
        }
    }

    private static TaskCompletionSource<bool> EnsureWakeSignal(PoolChannelState state)
    {
        if (Volatile.Read(ref state.WakeSignal) is { } existing)
        {
            return existing;
        }

        var created = CreateSignal();
        return Interlocked.CompareExchange(ref state.WakeSignal, created, null) ?? created;
    }

    private static TaskCompletionSource<bool> CreateSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async ValueTask ReleaseScopeAsync()
    {
        CancellationTokenSource? ctsToStop = null;
        Task? taskToAwait = null;
        lock (this.lifecycleGate)
        {
            if (this.disposed || this.activeScopeCount == 0)
            {
                return;
            }

            this.activeScopeCount--;
            if (this.activeScopeCount == 0 && !this.standaloneListenerRequested)
            {
                this.listenerStartedForCurrentGeneration = false;
                ctsToStop = this.listenerCts;
                taskToAwait = this.listenerTask;
                this.listenerCts = null;
                this.listenerTask = null;
            }
        }

        if (ctsToStop is not null)
        {
            await ctsToStop.CancelAsync();
        }

        if (taskToAwait is not null)
        {
            await AwaitAllIgnoringCancellationAsync([taskToAwait]);
        }

        ctsToStop?.Dispose();
    }

    private void EnsureListenerRunning()
    {
        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return;
            }

            if (this.activeScopeCount == 0)
            {
                this.standaloneListenerRequested = true;
            }

            if (this.listenerStartedForCurrentGeneration && this.listenerTask is { IsCompleted: false })
            {
                return;
            }

            this.listenerCts?.Cancel();
            this.listenerCts?.Dispose();
            var cts = new CancellationTokenSource();
            this.listenerCts = cts;
            this.listenerStartedForCurrentGeneration = true;
            this.listenerTask = StartListenerTask(this, cts.Token);
        }
    }

    private static Task StartListenerTask(PostgresWakeNotifier owner, CancellationToken token) =>
        Task.Run(() => owner.RunListenerLoopAsync(token), CancellationToken.None);

    [RetryPolicy]
    private async Task RunListenerLoopAsync(CancellationToken listenerCt)
    {
        var csBuilder = new NpgsqlConnectionStringBuilder(this.dataSource.ConnectionString);
        if (csBuilder.Pooling && csBuilder.MaxPoolSize is > 0 and <= 2)
        {
            this.listenerDisabled = true;
            Volatile.Read(ref this.readySignal).TrySetResult(true);
            return;
        }

        bool hasDedicatedSource = DedicatedListenerSources.TryGetValue(this.dataSource, out var dedicatedSource);
        var listenerSource = hasDedicatedSource && dedicatedSource is not null ? dedicatedSource : this.dataSource;

        while (!listenerCt.IsCancellationRequested)
        {
            try
            {
                await this.RunSingleListenerSessionAsync(listenerSource, hasDedicatedSource, listenerCt);
            }
            catch (OperationCanceledException) when (listenerCt.IsCancellationRequested)
            {
                break;
            }
            catch
            {
                this.PulseAllPools();
                if (!await this.DelayReconnectAsync(listenerCt))
                {
                    break;
                }
            }
        }
    }

    private async Task RunSingleListenerSessionAsync(
        NpgsqlDataSource listenerSource,
        bool hasDedicatedSource,
        CancellationToken listenerCt)
    {
        Func<NpgsqlConnection, CancellationToken, ValueTask>? unlistenHandler = hasDedicatedSource
            ? null
            : this.UnlistenPooledConnectionAsync;
        await using var session = await this.OpenListenerSessionBoundedAsync(listenerSource, unlistenHandler, listenerCt);
        using var activeState = new ActiveListenStateScope(this);
        while (!listenerCt.IsCancellationRequested)
        {
            await session.WaitNextAsync(listenerCt);
        }
    }

    private async ValueTask<PostgresNotificationSession> OpenListenerSessionBoundedAsync(
        NpgsqlDataSource listenerSource,
        Func<NpgsqlConnection, CancellationToken, ValueTask>? unlistenHandler,
        CancellationToken listenerCt)
    {
        using var openDeadline = DeadlineScope.Start(listenerCt, TimeSpan.FromSeconds(2));
        try
        {
            return await PostgresNotificationSession.ConnectAsync(
                listenerSource,
                ExecuteListenAsync,
                this.OnNotificationArgs,
                executeUnlistenAsync: unlistenHandler,
                unlistenTimeout: TimeSpan.FromSeconds(2),
                cancellationToken: openDeadline.Token);
        }
        catch (OperationCanceledException ex)
        {
            throw openDeadline.Translate(ex);
        }
    }

    private static async ValueTask ExecuteListenAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var listen = new NpgsqlCommand(ListenSql, connection);
        await listen.ExecuteNonQueryAsync(ct);
    }

    private async ValueTask UnlistenPooledConnectionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        if ((connection.FullState & ConnectionState.Open) == 0 || connection.FullState.HasFlag(ConnectionState.Broken))
        {
            return;
        }

        try
        {
            await using var unlisten = new NpgsqlCommand(UnlistenSql, connection);
            await unlisten.ExecuteNonQueryAsync(ct);
        }
        catch
        {
            await ForceBreakOrClearPooledListenerAsync(connection, this.dataSource);
        }
    }

    private static async ValueTask ForceBreakOrClearPooledListenerAsync(NpgsqlConnection connection, NpgsqlDataSource listenerSource)
    {
        using var breakDeadline = DeadlineScope.Start(CancellationToken.None, TimeSpan.FromMilliseconds(1));
        try
        {
            await connection.WaitAsync(breakDeadline.Token);
        }
        catch (OperationCanceledException ex)
        {
            _ = breakDeadline.Translate(ex);
        }
        catch
        {
        }

        if (connection.State == ConnectionState.Open && !connection.FullState.HasFlag(ConnectionState.Broken))
        {
            listenerSource.Clear();
        }
    }

    private async ValueTask<bool> DelayReconnectAsync(CancellationToken listenerCt)
    {
        try
        {
            await Task.Delay(this.reconnectDelay, listenerCt);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ActiveListenStateScope : IDisposable
    {
        private readonly PostgresWakeNotifier owner;

        public ActiveListenStateScope(PostgresWakeNotifier owner)
        {
            this.owner = owner;
            owner.listening = true;
            Volatile.Read(ref owner.readySignal).TrySetResult(true);
            owner.PulseAllPools();
        }

        public void Dispose()
        {
            this.owner.listening = false;
            Interlocked.Exchange(ref this.owner.readySignal, CreateSignal());
        }
    }

    private void OnNotificationArgs(NpgsqlNotificationEventArgs args)
    {
        if (!string.Equals(args.Channel, ChannelName, StringComparison.Ordinal))
        {
            return;
        }

        Interlocked.Increment(ref this.notificationCount);
        if (string.IsNullOrWhiteSpace(args.Payload))
        {
            this.PulseAllPools();
            return;
        }

        if (this.pools.TryGetValue(args.Payload, out var state))
        {
            this.PulsePool(state);
        }
    }

    private async Task FlushNotifyBatchesAsync(string pool, PoolChannelState state)
    {
        while (this.TryTakeActiveNotifyBatch(state, out var currentBatch))
        {
            bool keepFlushing = await this.ExecuteSingleNotifyBatchAsync(pool, state, currentBatch);
            if (!keepFlushing)
            {
                return;
            }
        }
    }

    private bool TryTakeActiveNotifyBatch(PoolChannelState state, out TaskCompletionSource<bool> currentBatch)
    {
        TaskCompletionSource<bool>? queuedOnCancel = null;
        bool cancelledBeforeExecute = false;
        lock (state.Sync)
        {
            if (state.ActiveBatch is not { } active)
            {
                state.FlushRunning = false;
                state.FlushTask = null;
                currentBatch = null!;
                return false;
            }

            currentBatch = active;
            if (state.Disposed || this.disposeToken.IsCancellationRequested)
            {
                cancelledBeforeExecute = true;
                queuedOnCancel = state.QueuedBatch;
                state.ActiveBatch = null;
                state.QueuedBatch = null;
                state.FlushRunning = false;
                state.FlushTask = null;
            }
        }

        if (!cancelledBeforeExecute)
        {
            return true;
        }

        CancellationToken tok = this.ResolveCancellationTokenForBatch();
        currentBatch.TrySetCanceled(tok);
        queuedOnCancel?.TrySetCanceled(tok);
        return false;
    }

    private async ValueTask<bool> ExecuteSingleNotifyBatchAsync(
        string pool,
        PoolChannelState state,
        TaskCompletionSource<bool> currentBatch)
    {
        try
        {
            await using var scope = await WorkflowConnectionScope.OpenAsync(this.dataSource, this.disposeToken);
            await using var command = new NpgsqlCommand(NotifySql, scope.Connection);
            PgParamBuilder.For(command.Parameters).Text(pool);
            await command.ExecuteNonQueryAsync(this.disposeToken);
            Interlocked.Increment(ref this.sentNotifyCommandCount);
            currentBatch.TrySetResult(true);
        }
        catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested || Volatile.Read(ref this.disposed))
        {
            this.CancelRemainingBatches(state, currentBatch);
            return false;
        }
        catch (Exception ex)
        {
            if (this.disposeToken.IsCancellationRequested || Volatile.Read(ref this.disposed))
            {
                this.CancelRemainingBatches(state, currentBatch);
                return false;
            }

            currentBatch.TrySetException(ex);
        }

        return this.AdvanceNotifyBatchAfterExecution(state);
    }

    private bool AdvanceNotifyBatchAfterExecution(PoolChannelState state)
    {
        TaskCompletionSource<bool>? cancelledQueued = null;
        bool hasNext = false;
        lock (state.Sync)
        {
            if (state.Disposed || this.disposeToken.IsCancellationRequested)
            {
                cancelledQueued = state.QueuedBatch;
                state.ActiveBatch = null;
                state.QueuedBatch = null;
                state.FlushRunning = false;
                state.FlushTask = null;
            }
            else if (state.QueuedBatch is { } queued)
            {
                state.ActiveBatch = queued;
                state.QueuedBatch = null;
                hasNext = true;
            }
            else
            {
                state.ActiveBatch = null;
                state.FlushRunning = false;
                state.FlushTask = null;
            }
        }

        cancelledQueued?.TrySetCanceled(this.ResolveCancellationTokenForBatch());
        return hasNext;
    }

    private CancellationToken ResolveCancellationTokenForBatch() =>
        this.disposeToken.IsCancellationRequested
            ? this.disposeToken
            : new CancellationToken(canceled: true);

    private void CancelRemainingBatches(PoolChannelState state, TaskCompletionSource<bool> currentBatch)
    {
        TaskCompletionSource<bool>? next;
        lock (state.Sync)
        {
            next = state.QueuedBatch;
            state.ActiveBatch = null;
            state.QueuedBatch = null;
            state.FlushRunning = false;
            state.FlushTask = null;
        }

        CancellationToken tok = this.ResolveCancellationTokenForBatch();
        currentBatch.TrySetCanceled(tok);
        next?.TrySetCanceled(tok);
    }

    private PoolChannelState GetPoolState(string pool)
    {
        if (this.pools.TryGetValue(pool, out var existing))
        {
            return existing;
        }

        lock (this.lifecycleGate)
        {
            return this.pools.GetOrAdd(pool, _ => new PoolChannelState { Disposed = this.disposed });
        }
    }

    private void PulseAllPools()
    {
        foreach (var pair in this.pools)
        {
            this.PulsePool(pair.Value);
        }
    }

    private void PulsePool(PoolChannelState state)
    {
        Interlocked.Increment(ref state.Epoch);
        if (Volatile.Read(ref state.WakeSignal) is not null &&
            Interlocked.Exchange(ref state.WakeSignal, null) is { } pending)
        {
            pending.TrySetResult(true);
        }

        if (Volatile.Read(ref state.WaitersHead) is null)
        {
            return;
        }

        FallbackWaiter? head;
        lock (state.WaitGate)
        {
            head = state.WaitersHead;
            state.WaitersHead = null;
            for (FallbackWaiter? current = head; current is not null; current = current.NextDetached)
            {
                current.DetachUnderGate();
            }
        }

        while (head is not null)
        {
            FallbackWaiter? next = head.NextDetached;
            head.CompleteSignaled();
            head = next;
        }
    }

    internal readonly struct ListenerScope(PostgresWakeNotifier? owner) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => owner is null ? ValueTask.CompletedTask : owner.ReleaseScopeAsync();
    }

    private sealed class PoolChannelState
    {
        public readonly Lock Sync = new();
        public readonly Lock WaitGate = new();
        public long Epoch;
        public TaskCompletionSource<bool>? WakeSignal;
        public FallbackWaiter? WaitersHead;
        public bool Disposed;
        public bool FlushRunning;
        public Task? FlushTask;
        public TaskCompletionSource<bool>? ActiveBatch;
        public TaskCompletionSource<bool>? QueuedBatch;
    }

    /// <summary>One pooled idle wait: a pulse, its fallback timer or its cancellation token ends it.</summary>
    /// <remarks>
    /// A waiter is pending exactly while <see cref="owner"/> names the pool whose list links it, and <see cref="owner"/>
    /// changes only under the <see cref="PoolChannelState.WaitGate"/> of that pool. So the unlink is the claim: whoever
    /// unlinks the waiter is the only one that completes it, and the waiter goes back to the pool only after that.
    /// </remarks>
    private sealed class FallbackWaiter : IValueTaskSource<bool>
    {
        private const int MaxPooledWaiters = 256;
        private const double MaxTimerDueMs = uint.MaxValue - 2;
        private static readonly ConcurrentQueue<FallbackWaiter> Pool = new();
        private static readonly TimerCallback TimerHandler = static s =>
        {
            if (s is FallbackWaiter waiter)
            {
                waiter.OnTimeout();
            }
        };

        private static readonly Action<object?, CancellationToken> CancelHandler = static (s, ct) =>
        {
            if (s is FallbackWaiter waiter)
            {
                waiter.OnCanceled(ct);
            }
        };

        private static int pooledCount;

        private readonly Timer timer;
        private ManualResetValueTaskSourceCore<bool> core;
        private PoolChannelState? owner;
        private FallbackWaiter? prev;
        private FallbackWaiter? next;
        private FallbackWaiter? detachedNext;
        private CancellationTokenRegistration cancellationRegistration;
        private long dueAt;

        private FallbackWaiter()
        {
            this.core = new ManualResetValueTaskSourceCore<bool> { RunContinuationsAsynchronously = true };
            this.timer = new Timer(TimerHandler, this, Timeout.Infinite, Timeout.Infinite);
        }

        public FallbackWaiter? NextDetached => this.detachedNext;

        public static ValueTask<bool> WaitAsync(
            PoolChannelState state,
            long observedEpoch,
            TimeSpan fallbackDelay,
            CancellationToken cancellationToken)
        {
            FallbackWaiter waiter = Rent();
            return waiter.Arm(state, observedEpoch, fallbackDelay, cancellationToken);
        }

        public bool GetResult(short token)
        {
            using var cleanup = new WaiterResultCleanupScope(this);
            return this.core.GetResult(token);
        }

        public ValueTaskSourceStatus GetStatus(short token) => this.core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            this.core.OnCompleted(continuation, state, token, flags);

        /// <summary>Claims this waiter for a pulse that took the whole list of its pool. The caller holds the gate.</summary>
        public void DetachUnderGate()
        {
            this.detachedNext = this.next;
            this.owner = null;
            this.prev = null;
            this.next = null;
        }

        /// <summary>Completes a waiter that <see cref="DetachUnderGate"/> claimed. Do not touch the waiter after this call.</summary>
        public void CompleteSignaled()
        {
            this.detachedNext = null;
            this.timer.Change(Timeout.Infinite, Timeout.Infinite);
            this.core.SetResult(true);
        }

        private static FallbackWaiter Rent()
        {
            if (Pool.TryDequeue(out FallbackWaiter? waiter))
            {
                Interlocked.Decrement(ref pooledCount);
                return waiter;
            }

            return new FallbackWaiter();
        }

        private static void Return(FallbackWaiter waiter)
        {
            if (Volatile.Read(ref pooledCount) >= MaxPooledWaiters)
            {
                waiter.timer.Dispose();
                return;
            }

            if (Interlocked.Increment(ref pooledCount) <= MaxPooledWaiters)
            {
                Pool.Enqueue(waiter);
                return;
            }

            Interlocked.Decrement(ref pooledCount);
            waiter.timer.Dispose();
        }

        private ValueTask<bool> Arm(
            PoolChannelState state,
            long observedEpoch,
            TimeSpan fallbackDelay,
            CancellationToken cancellationToken)
        {
            short version = this.core.Version;
            long dueMs = (long)Math.Min(MaxTimerDueMs, Math.Ceiling(fallbackDelay.TotalMilliseconds));
            if (!this.TryLink(state, observedEpoch, dueMs))
            {
                Return(this);
                return ValueTask.FromResult(true);
            }

            if (cancellationToken.CanBeCanceled)
            {
                this.cancellationRegistration = cancellationToken.UnsafeRegister(CancelHandler, this);
            }

            return new ValueTask<bool>(this, version);
        }

        private bool TryLink(PoolChannelState state, long observedEpoch, long dueMs)
        {
            lock (state.WaitGate)
            {
                this.owner = state;
                this.prev = null;
                this.next = state.WaitersHead;
                if (state.WaitersHead is not null)
                {
                    state.WaitersHead.prev = this;
                }

                Volatile.Write(ref state.WaitersHead, this);
                Interlocked.MemoryBarrier();
                if (Volatile.Read(ref state.Epoch) != observedEpoch)
                {
                    this.UnlinkUnderGate(state);
                    return false;
                }

                this.dueAt = Environment.TickCount64 + dueMs;
                this.timer.Change(dueMs, Timeout.Infinite);
                return true;
            }
        }

        /// <summary>
        /// Ends the wait when its delay has passed. <see cref="Timer.Change(long, long)"/> does not stop a callback that is
        /// already queued, so this call can belong to an earlier wait of the same waiter. The due time tells them apart: a
        /// wait that is not due stays linked and keeps its timer.
        /// </summary>
        private void OnTimeout()
        {
            if (Volatile.Read(ref this.owner) is not { } state)
            {
                return;
            }

            lock (state.WaitGate)
            {
                if (!ReferenceEquals(this.owner, state))
                {
                    return;
                }

                long remainingMs = this.dueAt - Environment.TickCount64;
                if (remainingMs > 0)
                {
                    this.timer.Change(remainingMs, Timeout.Infinite);
                    return;
                }

                this.UnlinkUnderGate(state);
            }

            this.core.SetResult(false);
        }

        /// <summary>
        /// Ends the wait with a cancellation. <see cref="Arm"/> registers this callback after it links the waiter, and
        /// <see cref="GetResult"/> disposes the registration, which waits for a running callback, before the waiter is reused.
        /// </summary>
        private void OnCanceled(CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref this.owner) is not { } state)
            {
                return;
            }

            lock (state.WaitGate)
            {
                if (!ReferenceEquals(this.owner, state))
                {
                    return;
                }

                this.UnlinkUnderGate(state);
            }

            this.timer.Change(Timeout.Infinite, Timeout.Infinite);
            this.core.SetException(new OperationCanceledException(cancellationToken));
        }

        private void UnlinkUnderGate(PoolChannelState state)
        {
            if (this.prev is not null)
            {
                this.prev.next = this.next;
            }
            else
            {
                state.WaitersHead = this.next;
            }

            if (this.next is not null)
            {
                this.next.prev = this.prev;
            }

            this.owner = null;
            this.prev = null;
            this.next = null;
        }

        [MustScopeResource]
        [ResourcePrimitive]
        private readonly struct WaiterResultCleanupScope(FallbackWaiter waiter) : IDisposable
        {
            public void Dispose()
            {
                waiter.cancellationRegistration.Dispose();
                waiter.cancellationRegistration = default;
                waiter.timer.Change(Timeout.Infinite, Timeout.Infinite);
                waiter.core.Reset();
                Return(waiter);
            }
        }
    }
}
