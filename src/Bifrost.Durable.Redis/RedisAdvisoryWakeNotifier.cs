// =============================================================================
// <copyright file="RedisAdvisoryWakeNotifier.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;

using Bifrost.Concurrency;
using Bifrost.Conventions;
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
[Bifrost.Conventions.ProviderCapability(
    "wake-backplane",
    RequiredMember = nameof(NotifyAsync),
    TestBinding = "Bifrost.Durable.Redis.Tests.RedisAdvisoryWakeNotifierTests")]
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
    private readonly TrackedLoopOwner connections = new();
    private readonly TrackedLoopOwner operations = new();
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
        this.SubscribeToConnectionEvents(multiplexer);
        this.multiplexer = multiplexer;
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

            _ = this.EnqueueFlushUnderLock(pool, state);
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
            batchTask = this.EnqueueFlushUnderLock(pool, state);
        }

        return cancellationToken.CanBeCanceled
            ? new ValueTask(batchTask.WaitAsync(cancellationToken))
            : new ValueTask(batchTask);
    }

    private Task EnqueueFlushUnderLock(string pool, PoolChannelState state)
    {
        if (state.FlushRunning)
        {
            return state.PublishStarted
                ? (state.QueuedBatch ??= CreateSignal()).Task
                : state.ActiveBatch!.Task;
        }

        state.FlushRunning = true;
        state.PublishStarted = false;
        var active = CreateSignal();
        state.ActiveBatch = active;
        _ = this.operations.StartLoop((this, pool, state), RunFlushAsync);
        return active.Task;
    }

    private static Task RunFlushAsync(
        (RedisAdvisoryWakeNotifier Owner, string Pool, PoolChannelState State) input, CancellationToken token) =>
        input.Owner.FlushNotifyBatchesAsync(input.Pool, input.State);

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
        IConnectionMultiplexer? mux;
        bool owns;
        List<PoolChannelState> channels;
        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
            this.standaloneListenerRequested = false;
            this.activeScopeCount = 0;
            mux = this.multiplexer;
            owns = this.ownsMultiplexer;
            this.multiplexer = null;
            this.ownsMultiplexer = false;
            channels = this.ReleaseSubscriptionsUnderGate();
        }

        if (mux is not null)
        {
            mux.ConnectionFailed -= this.OnConnectionFailed;
            mux.ConnectionRestored -= this.OnConnectionRestored;
        }

        using var cancellation = this.disposeCts;
        await cancellation.CancelAsync();
        this.SignalReconnect();
        await this.UnsubscribeChannelsAsync(mux, channels);
        await this.StopBackgroundWorkAsync();

        if (owns && mux is not null)
        {
            await DisposeQuietlyAsync(mux);
        }
    }

    private async Task StopBackgroundWorkAsync()
    {
        try
        {
            await Task.WhenAll(this.connections.DisposeAsync().AsTask(), this.operations.DisposeAsync().AsTask());
        }
        catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            LogConnectFailure(this.logger, error);
        }
    }

    private List<PoolChannelState> ReleaseSubscriptionsUnderGate()
    {
        List<PoolChannelState> channels = [];
        foreach (var pair in this.pools)
        {
            var state = pair.Value;
            lock (state.Sync)
            {
                state.Disposed = this.disposed;
                state.SubscriptionRequested = false;
                this.ReserveUnsubscribeUnderLock(state, channels);
            }
        }

        return channels;
    }

    private void ReserveUnsubscribeUnderLock(PoolChannelState state, List<PoolChannelState> channels)
    {
        if (!state.Subscribed && !state.HandlerRegistered)
        {
            return;
        }

        state.Subscribed = false;
        if (state.SubscribeRunning && !this.disposed)
        {
            return;
        }

        state.SubscribeRunning = true;
        channels.Add(state);
    }

    private async Task UnsubscribeChannelsAsync(IConnectionMultiplexer? mux, List<PoolChannelState> channels)
    {
        var subscriber = this.directSubscriber ?? TryGetSubscriberSafe(mux);
        foreach (var state in channels)
        {
            if (subscriber is not null)
            {
                await UnsubscribeBestEffortAsync(subscriber, state);
            }

            this.ReleaseUnsubscribeReservation(state);
        }
    }

    private void ReleaseUnsubscribeReservation(PoolChannelState state)
    {
        lock (state.Sync)
        {
            state.SubscribeRunning = false;
            if (state.SubscriptionRequested && !state.Disposed)
            {
                this.StartSubscriptionUnderLock(state.Pool, state);
            }
        }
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
        List<PoolChannelState> channels;
        lock (this.lifecycleGate)
        {
            if (this.disposed || this.activeScopeCount == 0)
            {
                return;
            }

            this.activeScopeCount--;
            if (this.activeScopeCount != 0 || this.standaloneListenerRequested)
            {
                return;
            }

            channels = this.ReleaseSubscriptionsUnderGate();
        }

        await this.UnsubscribeChannelsAsync(Volatile.Read(ref this.multiplexer), channels);
    }

    private void SubscribeToConnectionEvents(IConnectionMultiplexer mux)
    {
        mux.ConnectionFailed += this.OnConnectionFailed;
        mux.ConnectionRestored += this.OnConnectionRestored;
    }

    private bool TryAttachOwnedMultiplexer(ResourceAcquisition.Asynchronous<IConnectionMultiplexer> setup)
    {
        lock (this.lifecycleGate)
        {
            if (this.disposed)
            {
                return false;
            }

            this.SubscribeToConnectionEvents(setup.Value);
            this.multiplexer = setup.Transfer();
            this.ownsMultiplexer = true;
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

    private static async Task DisposeLateResultAsync(ValueTask<IConnectionMultiplexer> pending)
    {
        try
        {
            await DisposeQuietlyAsync(await pending);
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
            if (this.disposed || this.multiplexer is not null || this.connections.ActiveLoopCount != 0)
            {
                return;
            }

            _ = this.connections.StartLoop(this.ConnectLoopAsync);
        }
    }

    [RetryPolicy]
    private async Task ConnectLoopAsync(CancellationToken token)
    {
        while (!this.disposeToken.IsCancellationRequested)
        {
            try
            {
                await this.ConnectOnceAsync();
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
                await this.DelayReconnectAsync();
            }
        }
    }

    private async Task DelayReconnectAsync()
    {
        try
        {
            await Task.Delay(this.reconnectDelay, this.timeProvider, this.disposeToken);
        }
        catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested)
        {
        }
    }

    private Task<IConnectionMultiplexer> StartConnectionAsync()
    {
        if (this.multiplexerFactory is not null)
        {
            return this.multiplexerFactory();
        }

        var config = ConfigurationOptions.Parse(this.connectionString!);
        config.AbortOnConnectFail = false;
        return ConnectWithConfigurationAsync(config);
    }

    private async Task ConnectOnceAsync()
    {
        await using var setup = ResourceAcquisition.OwnAsync(await this.AwaitConnectionAsync());
        if (!this.TryAttachOwnedMultiplexer(setup))
        {
            return;
        }

        this.SignalReconnect();
        this.ResubscribeRequestedPools();
    }

    private async Task<IConnectionMultiplexer> AwaitConnectionAsync()
    {
        var pending = this.StartConnectionAsync();
        try
        {
            return await pending.WaitAsync(this.disposeToken);
        }
        catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested)
        {
            _ = DisposeLateResultAsync(new ValueTask<IConnectionMultiplexer>(pending));
            throw;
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

            this.RequestSubscription(pool, state);
        }
    }

    private void RequestSubscription(string pool, PoolChannelState state)
    {
        lock (state.Sync)
        {
            if (state.Disposed)
            {
                return;
            }

            state.SubscriptionRequested = true;
            this.StartSubscriptionUnderLock(pool, state);
        }
    }

    private void StartSubscriptionUnderLock(string pool, PoolChannelState state)
    {
        if (state.Subscribed || state.SubscribeRunning)
        {
            return;
        }

        state.SubscribeRunning = true;
        _ = this.operations.StartLoop((this, pool, state), RunSubscriptionAsync);
    }

    private static Task RunSubscriptionAsync(
        (RedisAdvisoryWakeNotifier Owner, string Pool, PoolChannelState State) input, CancellationToken token) =>
        input.Owner.SubscribePoolLoopAsync(input.Pool, input.State);

    [RetryPolicy]
    private async Task SubscribePoolLoopAsync(string pool, PoolChannelState state)
    {
        while (this.NeedsSubscription(state))
        {
            try
            {
                if (await this.SubscribeOnceAsync(state))
                {
                    return;
                }
            }
            catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested)
            {
                EndSubscriptionAttempt(state);
                return;
            }
            catch (Exception error)
            {
                this.RecordSubscriptionFailure(state);
                LogSubscribeFailure(this.logger, pool, error);
            }

            await this.DelayOrReconnectSignalAsync();
        }
    }

    private bool NeedsSubscription(PoolChannelState state)
    {
        lock (state.Sync)
        {
            if (!state.Disposed && state.SubscriptionRequested && !state.Subscribed && !this.disposeToken.IsCancellationRequested)
            {
                return true;
            }

            state.SubscribeRunning = false;
            return false;
        }
    }

    private static void EndSubscriptionAttempt(PoolChannelState state)
    {
        lock (state.Sync)
        {
            state.SubscribeRunning = false;
        }
    }

    private void RecordSubscriptionFailure(PoolChannelState state)
    {
        Interlocked.Increment(ref this.subscribeFailureCount);
        lock (state.Sync)
        {
            state.NeedsCatchUpPulse = true;
        }
    }

    private async Task<bool> SubscribeOnceAsync(PoolChannelState state)
    {
        var (subscriber, connected) = this.TryGetSubscriber();
        if (subscriber is null || !connected)
        {
            this.RecordSubscriptionFailure(state);
            return this.EndAttemptIfUnconfigured(state);
        }

        await ClearExistingHandlerAsync(subscriber, state);
        long generation = Interlocked.Read(ref this.connectionGeneration);
        lock (state.Sync)
        {
            state.HandlerRegistered = true;
        }

        await subscriber.SubscribeAsync(state.Channel, state.Handler);
        SubscriptionResult result = this.ResolveSubscription(state, generation);
        if (result == SubscriptionResult.Cancel)
        {
            await UnsubscribeBestEffortAsync(subscriber, state);
            this.ReleaseUnsubscribeReservation(state);
            return true;
        }

        if (result == SubscriptionResult.CatchUp)
        {
            this.PulsePool(state);
        }

        return result != SubscriptionResult.Retry;
    }

    private bool EndAttemptIfUnconfigured(PoolChannelState state)
    {
        if (this.directSubscriber is not null || Volatile.Read(ref this.multiplexer) is not null ||
            this.multiplexerFactory is not null || !string.IsNullOrWhiteSpace(this.connectionString))
        {
            return false;
        }

        EndSubscriptionAttempt(state);
        return true;
    }

    private static async Task ClearExistingHandlerAsync(ISubscriber subscriber, PoolChannelState state)
    {
        lock (state.Sync)
        {
            if (!state.HandlerRegistered)
            {
                return;
            }
        }

        await subscriber.UnsubscribeAsync(state.Channel, state.Handler);
        lock (state.Sync)
        {
            state.HandlerRegistered = false;
        }
    }

    private enum SubscriptionResult
    {
        Retry,
        Cancel,
        CatchUp,
        Active,
    }

    private SubscriptionResult ResolveSubscription(PoolChannelState state, long generation)
    {
        lock (state.Sync)
        {
            if (state.Disposed || !state.SubscriptionRequested || this.disposeToken.IsCancellationRequested)
            {
                state.Subscribed = false;
                return SubscriptionResult.Cancel;
            }

            if (Interlocked.Read(ref this.connectionGeneration) != generation)
            {
                state.Subscribed = false;
                state.NeedsCatchUpPulse = true;
                return SubscriptionResult.Retry;
            }

            state.Subscribed = true;
            state.SubscribeRunning = false;
            bool catchUp = state.NeedsCatchUpPulse;
            state.NeedsCatchUpPulse = false;
            return catchUp ? SubscriptionResult.CatchUp : SubscriptionResult.Active;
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
            MarkSubscriptionInterrupted(pair.Value);
        }
    }

    private static void MarkSubscriptionInterrupted(PoolChannelState state)
    {
        lock (state.Sync)
        {
            if (!state.SubscriptionRequested)
            {
                return;
            }

            state.Subscribed = false;
            state.NeedsCatchUpPulse = true;
        }
    }

    private void ResubscribeRequestedPools()
    {
        foreach (var pair in this.pools)
        {
            if (this.ResumeSubscription(pair.Key, pair.Value))
            {
                this.PulsePool(pair.Value);
            }
        }
    }

    private bool ResumeSubscription(string pool, PoolChannelState state)
    {
        lock (state.Sync)
        {
            if (state.Disposed || !state.SubscriptionRequested)
            {
                return false;
            }

            if (!state.Subscribed)
            {
                state.NeedsCatchUpPulse = true;
                this.StartSubscriptionUnderLock(pool, state);
                return false;
            }

            bool pulse = state.NeedsCatchUpPulse;
            state.NeedsCatchUpPulse = false;
            return pulse;
        }
    }

    private async Task FlushNotifyBatchesAsync(string pool, PoolChannelState state)
    {
        while (this.BeginBatch(state) is { } current)
        {
            if (!await this.FlushOneBatchAsync(pool, state))
            {
                this.CancelRemainingBatches(state, current);
                return;
            }

            current.TrySetResult(true);
            if (!this.AdvanceBatch(state))
            {
                return;
            }
        }
    }

    private TaskCompletionSource<bool>? BeginBatch(PoolChannelState state)
    {
        lock (state.Sync)
        {
            if (state.ActiveBatch is null)
            {
                state.ResetBatches();
                return null;
            }

            state.PublishStarted = this.coalesceWindow == TimeSpan.Zero;
            return state.ActiveBatch;
        }
    }

    private async ValueTask<bool> FlushOneBatchAsync(string pool, PoolChannelState state)
    {
        try
        {
            if (!await this.StartPublishingAsync(state))
            {
                return false;
            }

            var (subscriber, connected) = this.TryGetSubscriber();
            if (subscriber is null || !connected)
            {
                Interlocked.Increment(ref this.publishFailureCount);
                LogPublishSkippedDisconnected(this.logger, pool);
                return true;
            }

            await subscriber.PublishAsync(state.Channel, state.Payload);
            Interlocked.Increment(ref this.sentNotifyCommandCount);
            return true;
        }
        catch (OperationCanceledException) when (this.disposeToken.IsCancellationRequested || Volatile.Read(ref this.disposed))
        {
            return false;
        }
        catch (Exception ex)
        {
            if (this.disposeToken.IsCancellationRequested || Volatile.Read(ref this.disposed))
            {
                return false;
            }

            Interlocked.Increment(ref this.publishFailureCount);
            LogPublishFailure(this.logger, pool, ex);
            return true;
        }
    }

    private async ValueTask<bool> StartPublishingAsync(PoolChannelState state)
    {
        if (this.coalesceWindow > TimeSpan.Zero)
        {
            await Task.Delay(this.coalesceWindow, this.timeProvider, this.disposeToken);
        }

        lock (state.Sync)
        {
            if (state.Disposed || this.disposeToken.IsCancellationRequested)
            {
                return false;
            }

            state.PublishStarted = true;
            return true;
        }
    }

    private bool AdvanceBatch(PoolChannelState state)
    {
        TaskCompletionSource<bool>? queued;
        lock (state.Sync)
        {
            queued = state.QueuedBatch;
            if (!state.Disposed && !this.disposeToken.IsCancellationRequested && queued is not null)
            {
                state.ActiveBatch = queued;
                state.QueuedBatch = null;
                state.PublishStarted = false;
                return true;
            }

            state.ResetBatches();
        }

        queued?.TrySetCanceled(this.BatchCancellation);
        return false;
    }

    private CancellationToken BatchCancellation =>
        this.disposeToken.IsCancellationRequested ? this.disposeToken : new CancellationToken(canceled: true);

    private void CancelRemainingBatches(PoolChannelState state, TaskCompletionSource<bool> current)
    {
        TaskCompletionSource<bool>? queued;
        lock (state.Sync)
        {
            queued = state.QueuedBatch;
            state.ResetBatches();
        }

        CancellationToken token = this.BatchCancellation;
        current.TrySetCanceled(token);
        queued?.TrySetCanceled(token);
    }

    private PoolChannelState GetPoolState(string pool)
    {
        if (this.pools.TryGetValue(pool, out var existing))
        {
            return existing;
        }

        lock (this.lifecycleGate)
        {
            return this.pools.GetOrAdd(pool, static (name, owner) => new PoolChannelState(owner, name), this);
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

    private sealed class PoolChannelState
    {
        private readonly RedisAdvisoryWakeNotifier owner;
        public readonly Lock Sync = new();
        public readonly string Pool;
        public readonly RedisChannel Channel;
        public readonly RedisValue Payload;
        public readonly Action<RedisChannel, RedisValue> Handler;
        public long Epoch;
        public TaskCompletionSource<bool> WakeSignal = CreateSignal();
        public bool Disposed;
        public bool SubscriptionRequested;
        public bool Subscribed;
        public bool HandlerRegistered;
        public bool NeedsCatchUpPulse;
        public bool SubscribeRunning;
        public bool FlushRunning;
        public bool PublishStarted;
        public TaskCompletionSource<bool>? ActiveBatch;
        public TaskCompletionSource<bool>? QueuedBatch;

        public PoolChannelState(RedisAdvisoryWakeNotifier owner, string pool)
        {
            this.owner = owner;
            this.Pool = pool;
            this.Channel = RedisChannel.Literal(owner.FormatChannelName(pool));
            this.Payload = (RedisValue)pool;
            this.Disposed = owner.disposed;
            this.Handler = this.OnMessage;
        }

        public void ResetBatches()
        {
            this.ActiveBatch = null;
            this.QueuedBatch = null;
            this.FlushRunning = false;
            this.PublishStarted = false;
        }

        private void OnMessage(RedisChannel channel, RedisValue value) => this.owner.OnRedisMessage(this);
    }
}
