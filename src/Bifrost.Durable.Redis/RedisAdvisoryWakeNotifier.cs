// =============================================================================
// <copyright file="RedisAdvisoryWakeNotifier.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;

using Bifrost.Durable.Allocation;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using StackExchange.Redis;

namespace Bifrost.Durable.Redis;

/// <summary>
/// Advisory <c>StackExchange.Redis</c> Pub/Sub wake backplane implementing <see cref="IPoolWakeNotifier"/>
/// for high-fanout durable worker clusters (&gt;64–100 nodes) outgrowing PostgreSQL's single <c>NOTIFY</c> queue lock.
/// </summary>
/// <remarks>
/// Per Bifrost Invariant U-1, this notifier never persists durability, leasing, fencing, or work-item state
/// in Redis. On Redis disconnect or transient errors, publishes and subscriptions degrade gracefully while
/// dispatchers fall back to periodic PostgreSQL polling.
/// </remarks>
public sealed partial class RedisAdvisoryWakeNotifier : IPoolWakeNotifier
{
    private readonly string channelPrefix;
    private readonly TimeSpan coalesceWindow;
    private readonly TimeSpan reconnectDelay;
    private readonly string? connectionString;
    private readonly Func<Task<IConnectionMultiplexer>>? multiplexerFactory;
    private readonly ISubscriber? directSubscriber;
    private readonly ILogger<RedisAdvisoryWakeNotifier> logger;
    private readonly TimeProvider timeProvider;
    private readonly ConcurrentDictionary<string, PoolChannelState> pools = new(StringComparer.Ordinal);
    private readonly Lock lifecycleGate = new();
    private readonly CancellationTokenSource disposeCts = new();
    private readonly CancellationToken disposeToken;

    private IConnectionMultiplexer? multiplexer;
    private bool ownsMultiplexer;
    private Task? connectionTask;
    private TaskCompletionSource<bool> reconnectSignal = CreateSignal();
    private int activeScopeCount;
    private bool standaloneListenerRequested;
    private bool disposed;
    private long notificationCount;
    private long sentNotifyCommandCount;
    private long publishFailureCount;
    private long subscribeFailureCount;
    private long connectionGeneration;

    /// <summary>Initializes an advisory wake notifier backed by an existing <see cref="IConnectionMultiplexer"/>.</summary>
    /// <param name="multiplexer">Shared Redis connection multiplexer used strictly for Pub/Sub wake hints.</param>
    /// <param name="options">Optional channel prefix, coalescing window, and reconnect backoff settings.</param>
    /// <param name="logger">Optional logger for degraded Redis connectivity diagnostics.</param>
    /// <param name="timeProvider">Optional time provider for coalescing and reconnect delays.</param>
    public RedisAdvisoryWakeNotifier(
        IConnectionMultiplexer multiplexer,
        BifrostDurableRedisWakeOptions? options = null,
        ILogger<RedisAdvisoryWakeNotifier>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(multiplexer);
        var resolved = options ?? new BifrostDurableRedisWakeOptions();
        this.channelPrefix = resolved.ChannelPrefix;
        this.coalesceWindow = resolved.CoalesceWindow;
        this.reconnectDelay = resolved.ReconnectDelay;
        this.logger = logger ?? NullLogger<RedisAdvisoryWakeNotifier>.Instance;
        this.timeProvider = timeProvider ?? TimeProvider.System;
        this.disposeToken = this.disposeCts.Token;
        this.AttachMultiplexer(multiplexer, owns: false);
    }

    /// <summary>Initializes an advisory wake notifier configured via <see cref="BifrostDurableRedisWakeOptions"/>.</summary>
    /// <param name="options">Configuration specifying Redis connection string, multiplexer factory, coalescing, and backoff.</param>
    /// <param name="logger">Optional logger for degraded Redis connectivity diagnostics.</param>
    /// <param name="timeProvider">Optional time provider for coalescing and reconnect delays.</param>
    public RedisAdvisoryWakeNotifier(
        BifrostDurableRedisWakeOptions options,
        ILogger<RedisAdvisoryWakeNotifier>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        this.channelPrefix = options.ChannelPrefix;
        this.coalesceWindow = options.CoalesceWindow;
        this.reconnectDelay = options.ReconnectDelay;
        this.connectionString = options.ConnectionString;
        this.multiplexerFactory = options.ConnectionMultiplexerFactory;
        this.logger = logger ?? NullLogger<RedisAdvisoryWakeNotifier>.Instance;
        this.timeProvider = timeProvider ?? TimeProvider.System;
        this.disposeToken = this.disposeCts.Token;
    }

    internal RedisAdvisoryWakeNotifier(
        ISubscriber subscriber,
        BifrostDurableRedisWakeOptions? options = null,
        ILogger<RedisAdvisoryWakeNotifier>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(subscriber);
        var resolved = options ?? new BifrostDurableRedisWakeOptions();
        this.channelPrefix = resolved.ChannelPrefix;
        this.coalesceWindow = resolved.CoalesceWindow;
        this.reconnectDelay = resolved.ReconnectDelay;
        this.directSubscriber = subscriber;
        this.logger = logger ?? NullLogger<RedisAdvisoryWakeNotifier>.Instance;
        this.timeProvider = timeProvider ?? TimeProvider.System;
        this.disposeToken = this.disposeCts.Token;
    }

    /// <summary>Total number of Redis Pub/Sub advisory wake messages received by this notifier.</summary>
    public long NotificationCount => Interlocked.Read(ref this.notificationCount);

    /// <summary>Total number of coalesced Redis <c>PUBLISH</c> wake hints sent successfully by this notifier.</summary>
    public long SentNotifyCommandCount => Interlocked.Read(ref this.sentNotifyCommandCount);

    /// <summary>Total number of Redis <c>PUBLISH</c> attempts that failed or were skipped due to Redis unavailability.</summary>
    public long PublishFailureCount => Interlocked.Read(ref this.publishFailureCount);

    /// <summary>Total number of Redis <c>SUBSCRIBE</c> attempts that failed or deferred due to Redis unavailability.</summary>
    public long SubscribeFailureCount => Interlocked.Read(ref this.subscribeFailureCount);

    /// <summary>Gets a value indicating whether an underlying Redis Pub/Sub connection is currently connected.</summary>
    public bool IsConnected
    {
        get
        {
            if (this.directSubscriber is { } sub)
            {
                return sub.IsConnected();
            }

            var mux = Volatile.Read(ref this.multiplexer);
            return mux is { IsConnected: true };
        }
    }

    /// <summary>Formats the Redis Pub/Sub channel name used for <paramref name="pool"/>.</summary>
    /// <param name="pool">Physical pool or partition identifier.</param>
    /// <returns>The literal Redis Pub/Sub channel name.</returns>
    public string FormatChannelName(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        return string.Concat(this.channelPrefix, pool);
    }

    /// <inheritdoc />
    public long ReadEpoch(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var state = this.GetPoolState(pool);
        return Volatile.Read(ref state.Epoch);
    }

    /// <inheritdoc />
    public void PulseLocal(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        this.PulsePool(this.GetPoolState(pool));
    }

    /// <inheritdoc />
    public void ScheduleNotify(string pool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var state = this.GetPoolState(pool);
        this.PulsePool(state);
        if (Volatile.Read(ref this.disposed))
        {
            return;
        }

        this.EnsureConnectionStarted();
        lock (state.Sync)
        {
            if (state.Disposed)
            {
                return;
            }

            if (!state.FlushRunning)
            {
                state.FlushRunning = true;
                state.PublishStarted = false;
                state.ActiveBatch = CreateSignal();
                state.FlushTask = Task.Run(() => this.FlushNotifyBatchesAsync(pool, state), CancellationToken.None);
            }
            else if (state.PublishStarted)
            {
                state.QueuedBatch ??= CreateSignal();
            }
        }
    }

    /// <inheritdoc />
    /// <remarks>
    /// Best effort: the returned task also completes when the publish was skipped (Redis disconnected) or
    /// failed; <see cref="PublishFailureCount"/> counts those. PostgreSQL polling remains the fallback.
    /// </remarks>
    public ValueTask NotifyAsync(string pool, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed), this);
        cancellationToken.ThrowIfCancellationRequested();

        var state = this.GetPoolState(pool);
        this.PulsePool(state);
        this.EnsureConnectionStarted();

        Task batchTask;
        lock (state.Sync)
        {
            ObjectDisposedException.ThrowIf(state.Disposed, this);
            if (!state.FlushRunning)
            {
                state.FlushRunning = true;
                state.PublishStarted = false;
                var active = CreateSignal();
                state.ActiveBatch = active;
                batchTask = active.Task;
                state.FlushTask = Task.Run(() => this.FlushNotifyBatchesAsync(pool, state), CancellationToken.None);
            }
            else if (!state.PublishStarted)
            {
                batchTask = state.ActiveBatch!.Task;
            }
            else
            {
                var queued = state.QueuedBatch ??= CreateSignal();
                batchTask = queued.Task;
            }
        }

        return cancellationToken.CanBeCanceled
            ? new ValueTask(batchTask.WaitAsync(cancellationToken))
            : new ValueTask(batchTask);
    }

    /// <inheritdoc />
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

        this.EnsureSubscribed(pool, state);
        Task<bool> signalTask = Volatile.Read(ref state.WakeSignal).Task;
        if (Volatile.Read(ref state.Epoch) != observedEpoch)
        {
            return ValueTask.FromResult(true);
        }

        return new ValueTask<bool>(AwaitSignalOrFallbackAsync(signalTask, fallbackDelay, this.timeProvider, cancellationToken));
    }

    /// <inheritdoc />
    public IAsyncDisposable AcquireScope()
    {
        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return default(ListenerScope);
            }

            this.activeScopeCount++;
        }

        this.EnsureConnectionStarted();
        return new ListenerScope(this);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        Task? activeConnectionTask;
        IConnectionMultiplexer? muxToDetach;
        bool shouldDisposeMux;
        List<Task>? backgroundTasks = null;
        List<(PoolChannelState State, bool WasSubscribed)>? channelsToUnsubscribe = null;

        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
            this.standaloneListenerRequested = false;
            this.activeScopeCount = 0;
            activeConnectionTask = this.connectionTask;
            this.connectionTask = null;
            muxToDetach = this.multiplexer;
            shouldDisposeMux = this.ownsMultiplexer;
            this.multiplexer = null;
            this.ownsMultiplexer = false;

            foreach (var pair in this.pools)
            {
                var poolState = pair.Value;
                lock (poolState.Sync)
                {
                    poolState.Disposed = true;
                    poolState.SubscriptionRequested = false;

                    // The library keeps a registered handler across disconnects, so clean up every
                    // registration, not only the ones currently marked subscribed.
                    if (poolState.Subscribed || poolState.HandlerRegistered)
                    {
                        (channelsToUnsubscribe ??= []).Add((poolState, true));
                        poolState.Subscribed = false;
                    }

                    if (poolState.FlushTask is { } activeFlush)
                    {
                        (backgroundTasks ??= []).Add(activeFlush);
                    }

                    if (poolState.SubscribeTask is { } activeSub)
                    {
                        (backgroundTasks ??= []).Add(activeSub);
                    }
                }
            }
        }

        if (muxToDetach is not null)
        {
            muxToDetach.ConnectionFailed -= this.OnConnectionFailed;
            muxToDetach.ConnectionRestored -= this.OnConnectionRestored;
        }

        await this.disposeCts.CancelAsync();
        this.SignalReconnect();

        if (channelsToUnsubscribe is { Count: > 0 })
        {
            var sub = this.directSubscriber ?? TryGetSubscriberSafe(muxToDetach);
            if (sub is not null)
            {
                foreach (var (poolState, _) in channelsToUnsubscribe)
                {
                    await UnsubscribeBestEffortAsync(sub, poolState);
                }
            }
        }

        if (activeConnectionTask is not null)
        {
            try
            {
                await activeConnectionTask;
            }
            catch (OperationCanceledException)
            {
            }
            catch
            {
            }
        }

        if (backgroundTasks is { Count: > 0 })
        {
            try
            {
                await Task.WhenAll(backgroundTasks);
            }
            catch (OperationCanceledException)
            {
            }
            catch
            {
            }
        }

        if (shouldDisposeMux && muxToDetach is not null)
        {
            try
            {
                await muxToDetach.DisposeAsync();
            }
            catch
            {
            }
        }

        this.disposeCts.Dispose();
    }

    private static async Task<bool> AwaitSignalOrFallbackAsync(
        Task<bool> signalTask,
        TimeSpan fallbackDelay,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        try
        {
            return await signalTask.WaitAsync(fallbackDelay, timeProvider, cancellationToken);
        }
        catch (TimeoutException)
        {
            return false;
        }
    }

    private static TaskCompletionSource<bool> CreateSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static ISubscriber? TryGetSubscriberSafe(IConnectionMultiplexer? mux)
    {
        if (mux is null)
        {
            return null;
        }

        try
        {
            return mux.GetSubscriber();
        }
        catch
        {
            return null;
        }
    }

    private static async Task UnsubscribeBestEffortAsync(ISubscriber subscriber, PoolChannelState state)
    {
        try
        {
            await subscriber.UnsubscribeAsync(state.Channel, state.Handler, CommandFlags.FireAndForget);
            lock (state.Sync)
            {
                state.HandlerRegistered = false;
            }
        }
        catch
        {
        }
    }

    private async ValueTask ReleaseScopeAsync()
    {
        List<PoolChannelState>? toUnsubscribe = null;
        lock (this.lifecycleGate)
        {
            if (this.disposed || this.activeScopeCount == 0)
            {
                return;
            }

            this.activeScopeCount--;
            if (this.activeScopeCount == 0 && !this.standaloneListenerRequested)
            {
                foreach (var pair in this.pools)
                {
                    var state = pair.Value;
                    lock (state.Sync)
                    {
                        state.SubscriptionRequested = false;
                        if (state.Subscribed || state.HandlerRegistered)
                        {
                            state.Subscribed = false;
                            (toUnsubscribe ??= []).Add(state);
                        }
                    }
                }
            }
        }

        if (toUnsubscribe is { Count: > 0 })
        {
            // Unsubscribe even while disconnected: removing the local registration needs no server.
            var subscriber = this.directSubscriber ?? TryGetSubscriberSafe(Volatile.Read(ref this.multiplexer));
            if (subscriber is not null)
            {
                foreach (var state in toUnsubscribe)
                {
                    await UnsubscribeBestEffortAsync(subscriber, state);
                }
            }
        }
    }

    /// <summary>
    /// Takes the multiplexer and registers its callbacks atomically with respect to disposal. Returns
    /// <see langword="false"/> when disposal won, in which case the caller still owns <paramref name="mux"/>.
    /// </summary>
    private bool AttachMultiplexer(IConnectionMultiplexer mux, bool owns)
    {
        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return false;
            }

            mux.ConnectionFailed += this.OnConnectionFailed;
            mux.ConnectionRestored += this.OnConnectionRestored;
            this.multiplexer = mux;
            this.ownsMultiplexer = owns;
            return true;
        }
    }

    private static async Task<IConnectionMultiplexer> ConnectWithConfigurationAsync(ConfigurationOptions config) =>
        await ConnectionMultiplexer.ConnectAsync(config);

    private static async Task DisposeQuietlyAsync(IConnectionMultiplexer mux)
    {
        try
        {
            await mux.DisposeAsync();
        }
        catch
        {
        }
    }

    private static async Task DisposeLateResultAsync(Task<IConnectionMultiplexer> pending)
    {
        try
        {
#pragma warning disable VSTHRD003 // The pending connect was started by this notifier's connect loop and is only drained here for disposal.
            await DisposeQuietlyAsync(await pending.ConfigureAwait(false));
#pragma warning restore VSTHRD003
        }
        catch
        {
        }
    }

    private void EnsureConnectionStarted()
    {
        if (this.directSubscriber is not null || Volatile.Read(ref this.multiplexer) is not null)
        {
            return;
        }

        if (this.multiplexerFactory is null && string.IsNullOrWhiteSpace(this.connectionString))
        {
            return;
        }

        lock (this.lifecycleGate)
        {
            if (this.disposed || this.multiplexer is not null || this.connectionTask is { IsCompleted: false })
            {
                return;
            }

            this.connectionTask = Task.Run(() => this.ConnectLoopAsync(), CancellationToken.None);
        }
    }

    private async Task ConnectLoopAsync()
    {
        while (!this.disposeToken.IsCancellationRequested)
        {
            try
            {
                Task<IConnectionMultiplexer> pending;
                if (this.multiplexerFactory is not null)
                {
                    pending = this.multiplexerFactory();
                }
                else
                {
                    var config = ConfigurationOptions.Parse(this.connectionString!);
                    config.AbortOnConnectFail = false;
                    pending = ConnectWithConfigurationAsync(config);
                }

                IConnectionMultiplexer mux;
                try
                {
                    // Shutdown must not wait for a connection that never completes.
                    mux = await pending.WaitAsync(this.disposeToken);
                }
                catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested)
                {
                    // A factory that ignores shutdown may still return a multiplexer later: dispose it.
                    _ = DisposeLateResultAsync(pending);
                    return;
                }

                if (!this.AttachMultiplexer(mux, owns: true))
                {
                    await DisposeQuietlyAsync(mux);
                    return;
                }

                this.SignalReconnect();
                this.ResubscribeRequestedPools();
                return;
            }
            catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                this.MarkRequestedPoolsNeedCatchUp();
                LogConnectFailure(this.logger, ex);
                try
                {
                    await Task.Delay(this.reconnectDelay, this.timeProvider, this.disposeToken);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }

    private (ISubscriber? Subscriber, bool Connected) TryGetSubscriber()
    {
        if (this.directSubscriber is { } direct)
        {
            return (direct, true);
        }

        var mux = Volatile.Read(ref this.multiplexer);
        if (mux is null)
        {
            return (null, false);
        }

        bool connected;
        try
        {
            connected = mux.IsConnected;
        }
        catch
        {
            connected = false;
        }

        if (!connected)
        {
            return (null, false);
        }

        return (TryGetSubscriberSafe(mux), true);
    }

    private void EnsureSubscribed(string pool, PoolChannelState state)
    {
        this.EnsureConnectionStarted();

        // Record the request under lifecycleGate then state.Sync (the order ReleaseScopeAsync uses), so a
        // final scope release that races this call always sees, and clears, the request.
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

            lock (state.Sync)
            {
                if (state.Disposed)
                {
                    return;
                }

                state.SubscriptionRequested = true;
                if (state.Subscribed || state.SubscribeTask is { IsCompleted: false })
                {
                    return;
                }

                state.SubscribeTask = Task.Run(() => this.SubscribePoolLoopAsync(pool, state), CancellationToken.None);
            }
        }
    }

    private async Task SubscribePoolLoopAsync(string pool, PoolChannelState state)
    {
        while (!this.disposeToken.IsCancellationRequested)
        {
            lock (state.Sync)
            {
                if (state.Disposed || !state.SubscriptionRequested || state.Subscribed)
                {
                    state.SubscribeTask = null;
                    return;
                }
            }

            var (subscriber, connected) = this.TryGetSubscriber();
            if (subscriber is null || !connected)
            {
                Interlocked.Increment(ref this.subscribeFailureCount);
                lock (state.Sync)
                {
                    state.NeedsCatchUpPulse = true;
                }

                if (this.directSubscriber is null
                    && Volatile.Read(ref this.multiplexer) is null
                    && this.multiplexerFactory is null
                    && string.IsNullOrWhiteSpace(this.connectionString))
                {
                    lock (state.Sync)
                    {
                        state.SubscribeTask = null;
                    }

                    return;
                }

                await this.DelayOrReconnectSignalAsync();
                continue;
            }

            try
            {
                bool alreadyRegistered;
                lock (state.Sync)
                {
                    alreadyRegistered = state.HandlerRegistered;
                }

                // StackExchange.Redis keeps a handler across reconnects and adds it before awaiting the
                // server, so drop an earlier registration first: retries stay idempotent.
                if (alreadyRegistered)
                {
                    await subscriber.UnsubscribeAsync(state.Channel, state.Handler);
                    lock (state.Sync)
                    {
                        state.HandlerRegistered = false;
                    }
                }

                long generation = Interlocked.Read(ref this.connectionGeneration);
                lock (state.Sync)
                {
                    state.HandlerRegistered = true;
                }

                await subscriber.SubscribeAsync(state.Channel, state.Handler);
                bool shouldUnsubscribe = false;
                bool shouldPulseCatchUp = false;
                bool interrupted = false;
                lock (state.Sync)
                {
                    if (state.Disposed || !state.SubscriptionRequested || this.disposeToken.IsCancellationRequested)
                    {
                        shouldUnsubscribe = true;
                        state.Subscribed = false;
                        state.SubscribeTask = null;
                    }
                    else if (Interlocked.Read(ref this.connectionGeneration) != generation)
                    {
                        // The connection failed after this subscribe was issued: keep the catch-up pending
                        // so restoration resubscribes and pulses.
                        interrupted = true;
                        state.Subscribed = false;
                        state.NeedsCatchUpPulse = true;
                    }
                    else
                    {
                        state.Subscribed = true;
                        state.SubscribeTask = null;
                        shouldPulseCatchUp = state.NeedsCatchUpPulse;
                        state.NeedsCatchUpPulse = false;
                    }
                }

                if (interrupted)
                {
                    await this.DelayOrReconnectSignalAsync();
                    continue;
                }

                if (shouldUnsubscribe)
                {
                    await UnsubscribeBestEffortAsync(subscriber, state);
                }
                else if (shouldPulseCatchUp)
                {
                    this.PulsePool(state);
                }

                return;
            }
            catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested)
            {
                lock (state.Sync)
                {
                    state.SubscribeTask = null;
                }

                return;
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref this.subscribeFailureCount);
                lock (state.Sync)
                {
                    state.NeedsCatchUpPulse = true;
                }

                LogSubscribeFailure(this.logger, pool, ex);
                await this.DelayOrReconnectSignalAsync();
            }
        }

        lock (state.Sync)
        {
            state.SubscribeTask = null;
        }
    }

    private async Task DelayOrReconnectSignalAsync()
    {
        var signalTask = Volatile.Read(ref this.reconnectSignal).Task;
        try
        {
            await signalTask.WaitAsync(this.reconnectDelay, this.timeProvider, this.disposeToken);
        }
        catch (TimeoutException)
        {
        }
        catch (OperationCanceledException)
        {
        }
    }

    private void SignalReconnect()
    {
        var next = CreateSignal();
        var prev = Interlocked.Exchange(ref this.reconnectSignal, next);
        prev.TrySetResult(true);
    }

    private void OnConnectionFailed(object? sender, ConnectionFailedEventArgs args)
    {
        this.MarkRequestedPoolsNeedCatchUp();
        LogConnectionFailed(this.logger, args.FailureType, args.Exception);
    }

    private void OnConnectionRestored(object? sender, ConnectionFailedEventArgs args)
    {
        LogConnectionRestored(this.logger);
        this.SignalReconnect();
        this.ResubscribeRequestedPools();
    }

    private void MarkRequestedPoolsNeedCatchUp()
    {
        Interlocked.Increment(ref this.connectionGeneration);
        foreach (var pair in this.pools)
        {
            var state = pair.Value;
            lock (state.Sync)
            {
                if (state.SubscriptionRequested)
                {
                    state.Subscribed = false;
                    state.NeedsCatchUpPulse = true;
                }
            }
        }
    }

    private void ResubscribeRequestedPools()
    {
        foreach (var pair in this.pools)
        {
            var state = pair.Value;
            bool needSubscribe = false;
            bool pulseNow = false;
            lock (state.Sync)
            {
                if (state.Disposed || !state.SubscriptionRequested)
                {
                    continue;
                }

                if (state.Subscribed)
                {
                    if (state.NeedsCatchUpPulse)
                    {
                        state.NeedsCatchUpPulse = false;
                        pulseNow = true;
                    }
                }
                else
                {
                    state.NeedsCatchUpPulse = true;
                    if (state.SubscribeTask is null or { IsCompleted: true })
                    {
                        state.SubscribeTask = Task.Run(() => this.SubscribePoolLoopAsync(pair.Key, state), CancellationToken.None);
                        needSubscribe = true;
                    }
                }
            }

            if (pulseNow && !needSubscribe)
            {
                this.PulsePool(state);
            }
        }
    }

    private async Task FlushNotifyBatchesAsync(string pool, PoolChannelState state)
    {
        while (true)
        {
            TaskCompletionSource<bool>? currentBatch;
            TaskCompletionSource<bool>? queuedOnCancel = null;
            bool cancelledBeforeExecute = false;

            lock (state.Sync)
            {
                currentBatch = state.ActiveBatch;
                if (currentBatch is null)
                {
                    state.FlushRunning = false;
                    state.PublishStarted = false;
                    state.FlushTask = null;
                    return;
                }

                if (state.Disposed || this.disposeToken.IsCancellationRequested)
                {
                    cancelledBeforeExecute = true;
                    queuedOnCancel = state.QueuedBatch;
                    state.ActiveBatch = null;
                    state.QueuedBatch = null;
                    state.FlushRunning = false;
                    state.PublishStarted = false;
                    state.FlushTask = null;
                }
                else
                {
                    state.PublishStarted = this.coalesceWindow == TimeSpan.Zero;
                }
            }

            if (cancelledBeforeExecute)
            {
                CancellationToken tok = this.disposeToken.IsCancellationRequested
                    ? this.disposeToken
                    : new CancellationToken(canceled: true);
                currentBatch.TrySetCanceled(tok);
                queuedOnCancel?.TrySetCanceled(tok);
                return;
            }

            if (this.coalesceWindow > TimeSpan.Zero)
            {
                try
                {
                    await Task.Delay(this.coalesceWindow, this.timeProvider, this.disposeToken);
                }
                catch (OperationCanceledException)
                {
                    this.CancelRemainingBatches(state, currentBatch);
                    return;
                }

                bool cancelledAfterWindow = false;
                lock (state.Sync)
                {
                    if (state.Disposed || this.disposeToken.IsCancellationRequested)
                    {
                        cancelledAfterWindow = true;
                        queuedOnCancel = state.QueuedBatch;
                        state.ActiveBatch = null;
                        state.QueuedBatch = null;
                        state.FlushRunning = false;
                        state.PublishStarted = false;
                        state.FlushTask = null;
                    }
                    else
                    {
                        state.PublishStarted = true;
                    }
                }

                if (cancelledAfterWindow)
                {
                    CancellationToken tok = this.disposeToken.IsCancellationRequested
                        ? this.disposeToken
                        : new CancellationToken(canceled: true);
                    currentBatch.TrySetCanceled(tok);
                    queuedOnCancel?.TrySetCanceled(tok);
                    return;
                }
            }

            try
            {
                var (subscriber, connected) = this.TryGetSubscriber();
                if (subscriber is null || !connected)
                {
                    Interlocked.Increment(ref this.publishFailureCount);
                    LogPublishSkippedDisconnected(this.logger, pool);
                }
                else
                {
                    await subscriber.PublishAsync(state.Channel, state.Payload);
                    Interlocked.Increment(ref this.sentNotifyCommandCount);
                }

                currentBatch.TrySetResult(true);
            }
            catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested || Volatile.Read(ref this.disposed))
            {
                this.CancelRemainingBatches(state, currentBatch);
                return;
            }
            catch (Exception ex)
            {
                if (this.disposeToken.IsCancellationRequested || Volatile.Read(ref this.disposed))
                {
                    this.CancelRemainingBatches(state, currentBatch);
                    return;
                }

                Interlocked.Increment(ref this.publishFailureCount);
                LogPublishFailure(this.logger, pool, ex);
                currentBatch.TrySetResult(true);
            }

            TaskCompletionSource<bool>? cancelledQueued = null;
            lock (state.Sync)
            {
                if (state.Disposed || this.disposeToken.IsCancellationRequested)
                {
                    cancelledQueued = state.QueuedBatch;
                    state.ActiveBatch = null;
                    state.QueuedBatch = null;
                    state.FlushRunning = false;
                    state.PublishStarted = false;
                    state.FlushTask = null;
                }
                else if (state.QueuedBatch is { } queued)
                {
                    state.ActiveBatch = queued;
                    state.QueuedBatch = null;
                    state.PublishStarted = false;
                    continue;
                }
                else
                {
                    state.ActiveBatch = null;
                    state.FlushRunning = false;
                    state.PublishStarted = false;
                    state.FlushTask = null;
                    return;
                }
            }

            if (cancelledQueued is not null)
            {
                CancellationToken tok = this.disposeToken.IsCancellationRequested
                    ? this.disposeToken
                    : new CancellationToken(canceled: true);
                cancelledQueued.TrySetCanceled(tok);
            }

            return;
        }
    }

    private void CancelRemainingBatches(PoolChannelState state, TaskCompletionSource<bool> currentBatch)
    {
        TaskCompletionSource<bool>? next;
        lock (state.Sync)
        {
            next = state.QueuedBatch;
            state.ActiveBatch = null;
            state.QueuedBatch = null;
            state.FlushRunning = false;
            state.PublishStarted = false;
            state.FlushTask = null;
        }

        CancellationToken tok = this.disposeToken.IsCancellationRequested
            ? this.disposeToken
            : new CancellationToken(canceled: true);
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
            return this.pools.GetOrAdd(pool, p =>
            {
                var channel = RedisChannel.Literal(this.FormatChannelName(p));
                var state = new PoolChannelState(channel, (RedisValue)p)
                {
                    Disposed = this.disposed,
                };
                state.Handler = (_, _) => this.OnRedisMessage(state);
                return state;
            });
        }
    }

    private void OnRedisMessage(PoolChannelState state)
    {
        if (Volatile.Read(ref this.disposed))
        {
            return;
        }

        Interlocked.Increment(ref this.notificationCount);
        this.PulsePool(state);
    }

    private void PulsePool(PoolChannelState state)
    {
        Interlocked.Increment(ref state.Epoch);
        var next = CreateSignal();
        var previous = Interlocked.Exchange(ref state.WakeSignal, next);
        previous.TrySetResult(true);
    }

    [LoggerMessage(
        EventId = 1301,
        Level = LogLevel.Warning,
        Message = "Redis advisory wake backplane connection attempt failed; workers will continue polling PostgreSQL.")]
    private static partial void LogConnectFailure(ILogger logger, Exception error);

    [LoggerMessage(
        EventId = 1302,
        Level = LogLevel.Debug,
        Message = "Skipped Redis advisory wake publish for pool '{Pool}' while Redis is disconnected.")]
    private static partial void LogPublishSkippedDisconnected(ILogger logger, string pool);

    [LoggerMessage(
        EventId = 1303,
        Level = LogLevel.Warning,
        Message = "Redis advisory wake publish failed for pool '{Pool}'; workers will fall back to PostgreSQL polling.")]
    private static partial void LogPublishFailure(ILogger logger, string pool, Exception error);

    [LoggerMessage(
        EventId = 1304,
        Level = LogLevel.Warning,
        Message = "Redis advisory wake subscribe failed for pool '{Pool}'; workers will fall back to PostgreSQL polling.")]
    private static partial void LogSubscribeFailure(ILogger logger, string pool, Exception error);

    [LoggerMessage(
        EventId = 1305,
        Level = LogLevel.Warning,
        Message = "Redis advisory wake connection failed ({FailureType}); workers will fall back to PostgreSQL polling.")]
    private static partial void LogConnectionFailed(ILogger logger, ConnectionFailureType failureType, Exception? error);

    [LoggerMessage(
        EventId = 1306,
        Level = LogLevel.Information,
        Message = "Redis advisory wake connection restored; re-subscribing requested pools and pulsing catch-up.")]
    private static partial void LogConnectionRestored(ILogger logger);

    private readonly struct ListenerScope(RedisAdvisoryWakeNotifier? owner) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => owner is null ? ValueTask.CompletedTask : owner.ReleaseScopeAsync();
    }

    private sealed class PoolChannelState(RedisChannel channel, RedisValue payload)
    {
        public readonly Lock Sync = new();
        public readonly RedisChannel Channel = channel;
        public readonly RedisValue Payload = payload;
        public Action<RedisChannel, RedisValue> Handler = static (_, _) => { };
        public long Epoch;
        public TaskCompletionSource<bool> WakeSignal = CreateSignal();
        public bool Disposed;
        public bool SubscriptionRequested;
        public bool Subscribed;
        public bool HandlerRegistered;
        public bool NeedsCatchUpPulse;
        public Task? SubscribeTask;
        public bool FlushRunning;
        public bool PublishStarted;
        public Task? FlushTask;
        public TaskCompletionSource<bool>? ActiveBatch;
        public TaskCompletionSource<bool>? QueuedBatch;
    }
}
