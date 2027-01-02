// =============================================================================
// <copyright file="SharedRedisConnection.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using StackExchange.Redis;

namespace Bifrost.Caching.Fusion;

/// <summary>
/// One <see cref="IConnectionMultiplexer"/> per registration and endpoint, handed to the Redis L2
/// cache, the backplane and the distributed locker through their <c>ConnectionMultiplexerFactory</c>.
/// </summary>
/// <remarks>
/// <para>
/// The connection opens on first use. A failed open is not cached, so the next caller retries.
/// Consumers receive a <see cref="NonOwningConnectionMultiplexer"/> view whose close and dispose do
/// nothing, so this class is the only owner. The multiplexer is disposed with the container only when
/// this class opened it; one returned by a host-supplied factory belongs to the host.
/// </para>
/// </remarks>
internal sealed class SharedRedisConnection : IAsyncDisposable, IDisposable
{
    private readonly Func<Task<IConnectionMultiplexer>> _factory;
    private readonly ConfigurationOptions? _configuration;
    private readonly bool _owned;
    private readonly Lock _gate = new();
    private TaskCompletionSource<IConnectionMultiplexer>? _connection;
    private bool _disposeOnOpen;
    private IConnectionMultiplexer? _view;
    private int _factoryCalls;
    private bool _disposed;

    internal SharedRedisConnection(
        Func<Task<IConnectionMultiplexer>> factory,
        bool owned,
        ConfigurationOptions? configuration = null)
    {
        ArgumentNullException.ThrowIfNull(factory);
        _factory = factory;
        _owned = owned;
        _configuration = configuration;
    }

    /// <summary>Gets how many times the underlying factory ran (for tests).</summary>
    internal int FactoryCalls => Volatile.Read(ref _factoryCalls);

    internal static SharedRedisConnection FromConfiguration(ConfigurationOptions configuration) =>
        new(
            async () => await ConnectionMultiplexer.ConnectAsync(configuration),
            owned: true,
            configuration: configuration);

    /// <summary>
    /// Builds the connection options for a connection string: <c>abortConnect=false</c>,
    /// <c>connectRetry=3</c>, a <c>bifrost:{service}:{role}</c> client name and the configured protocol,
    /// each only when the string does not set it.
    /// </summary>
    internal static ConfigurationOptions BuildConfiguration(string connectionString, BifrostFusionCacheOptions options, string role)
    {
        var configuration = ConfigurationOptions.Parse(connectionString);
        var explicitKeys = ExplicitKeys(connectionString);

        if (!explicitKeys.Contains("abortConnect"))
        {
            configuration.AbortOnConnectFail = false;
        }

        if (!explicitKeys.Contains("connectRetry"))
        {
            configuration.ConnectRetry = 3;
        }

        if (string.IsNullOrEmpty(configuration.ClientName))
        {
            configuration.ClientName = $"bifrost:{options.ResolvedServiceName}:{role}";
        }

        if (options.Protocol is { } protocol && !explicitKeys.Contains("protocol"))
        {
            configuration.Protocol = protocol;
        }

        return configuration;
    }

    /// <summary>
    /// Returns a non-owning view of the shared multiplexer for a consumer (the L2 cache, the backplane
    /// or the locker), so a consumer that closes or disposes its connection leaves the others connected.
    /// </summary>
    internal async Task<IConnectionMultiplexer> GetSharedAsync() => GetView(await GetAsync());

    private IConnectionMultiplexer GetView(IConnectionMultiplexer multiplexer)
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return NonOwningConnectionMultiplexer.Wrap(multiplexer);
            }

            return _view ??= NonOwningConnectionMultiplexer.Wrap(multiplexer);
        }
    }

    // Cancellation abandons only the caller's wait. The shared open still belongs to this owner.
    /// <remarks>
    /// Publish the in-flight operation before calling host code. The factory can trigger disposal synchronously or join the
    /// same open from a different thread.
    /// </remarks>
    internal IConnectionMultiplexer GetSync()
    {
        if (TryGetCompletedConnection(out var existing))
        {
            return existing;
        }

        if (_configuration is null)
        {
            return TryOpenCompletedFactorySync();
        }

        return PublishSyncOpen(ConnectionMultiplexer.Connect(_configuration));
    }

    internal Task<IConnectionMultiplexer> GetAsync(CancellationToken waitCancellation = default)
    {
        waitCancellation.ThrowIfCancellationRequested();
        return GetOrStartConnectionTask(waitCancellation);
    }

    private Task<IConnectionMultiplexer> GetOrStartConnectionTask(CancellationToken waitCancellation)
    {
        TaskCompletionSource<IConnectionMultiplexer> completion;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_connection is { Task.IsFaulted: false, Task.IsCanceled: false } current)
            {
                return current.Task.WaitAsync(waitCancellation);
            }

            Interlocked.Increment(ref _factoryCalls);
            completion = new TaskCompletionSource<IConnectionMultiplexer>(TaskCreationOptions.RunContinuationsAsynchronously);
            _connection = completion;
        }

        StartOpen(completion);
        return completion.Task.WaitAsync(waitCancellation);
    }

    private bool TryGetCompletedConnection([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out IConnectionMultiplexer? multiplexer)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var task = _connection?.Task;
            if (task is not null && task.IsCompletedSuccessfully)
            {
                multiplexer = task.Result;
                return true;
            }
        }

        multiplexer = null;
        return false;
    }

    private IConnectionMultiplexer TryOpenCompletedFactorySync()
    {
        var opening = GetOrStartConnectionTask(CancellationToken.None);
        if (opening.IsCompleted)
        {
            return opening.GetAwaiter().GetResult();
        }

        throw new InvalidOperationException(
            "Synchronous distributed cache operations require an open Redis connection (warm the cache with an async call such as RefreshAsync first, return a completed Task from ConnectionMultiplexerFactory, or configure RedisConnectionString).");
    }

    private IConnectionMultiplexer PublishSyncOpen(IConnectionMultiplexer opened)
    {
        IConnectionMultiplexer? existing = null;
        bool disposed;
        lock (_gate)
        {
            disposed = _disposed;
            var currentTask = _connection?.Task;
            if (!disposed && currentTask is not null && currentTask.IsCompletedSuccessfully)
            {
                existing = currentTask.Result;
            }

            if (!disposed && existing is null && (currentTask is null || currentTask.IsFaulted || currentTask.IsCanceled))
            {
                Interlocked.Increment(ref _factoryCalls);
                var completion = new TaskCompletionSource<IConnectionMultiplexer>(TaskCreationOptions.RunContinuationsAsynchronously);
                completion.SetResult(opened);
                _connection = completion;
                return opened;
            }
        }

        if (_owned)
        {
            opened.Dispose();
        }

        ObjectDisposedException.ThrowIf(disposed, this);
        return existing ?? throw new InvalidOperationException("Asynchronous Redis connection open is currently in flight.");
    }

    /// <remarks>
    /// A failure on the published result must also be observed when no caller joined.
    /// </remarks>
    private void StartOpen(TaskCompletionSource<IConnectionMultiplexer> completion)
    {
        Task<IConnectionMultiplexer> opening;
        try
        {
            opening = _factory() ?? throw new InvalidOperationException("The Redis connection factory returned no task.");
        }
        catch (Exception error)
        {
            opening = Task.FromException<IConnectionMultiplexer>(error);
        }

        if (opening.IsCompleted)
        {
            CompleteOpen(completion, opening);
            return;
        }

        opening.GetAwaiter().UnsafeOnCompleted(() => CompleteOpen(completion, opening));
    }

    private void CompleteOpen(
        TaskCompletionSource<IConnectionMultiplexer> completion,
        Task<IConnectionMultiplexer> opening)
    {
        bool dispose;
        lock (_gate)
        {
            completion.SetFromTask(opening);
            dispose = _disposeOnOpen;
        }

        if (dispose && opening.IsCompletedSuccessfully)
        {
            opening.Result.Dispose();
        }

        _ = completion.Task.Exception;
    }

    /// <inheritdoc/>
    /// <remarks>An open still in flight is awaited, so a late success is disposed and not leaked.</remarks>
    public async ValueTask DisposeAsync()
    {
        if (TakeOwnedConnection(synchronous: false) is not { } connection)
        {
            return;
        }

        try
        {
            await (Task)connection;
        }
        catch (Exception ex) when (ex is RedisException or OperationCanceledException or ObjectDisposedException)
        {
            return;
        }

        if (connection.IsCompletedSuccessfully)
        {
            await connection.Result.DisposeAsync();
        }
    }

    /// <inheritdoc/>
    /// <remarks>An open still in flight disposes its multiplexer when it completes.</remarks>
    public void Dispose()
    {
        if (TakeOwnedConnection(synchronous: true) is { } connection && connection.IsCompletedSuccessfully)
        {
            connection.Result.Dispose();
        }
    }

    private Task<IConnectionMultiplexer>? TakeOwnedConnection(bool synchronous)
    {
        lock (_gate)
        {
            _disposed = true;
            var connection = _connection?.Task;
            _connection = null;
            _view = null;
            if (!_owned || connection is null)
            {
                return null;
            }

            if (synchronous && !connection.IsCompleted)
            {
                _disposeOnOpen = true;
                return null;
            }

            return connection;
        }
    }

    private static HashSet<string> ExplicitKeys(string connectionString)
    {
        var keys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var part in connectionString.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var separator = part.IndexOf('=', StringComparison.Ordinal);
            if (separator > 0)
            {
                keys.Add(part[..separator].Trim());
            }
        }

        return keys;
    }
}
