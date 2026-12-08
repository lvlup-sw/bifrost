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
    private readonly bool _owned;
    private readonly Lock _gate = new();
    private Task<IConnectionMultiplexer>? _connection;
    private IConnectionMultiplexer? _view;
    private int _factoryCalls;
    private bool _disposed;

    internal SharedRedisConnection(Func<Task<IConnectionMultiplexer>> factory, bool owned)
    {
        ArgumentNullException.ThrowIfNull(factory);
        _factory = factory;
        _owned = owned;
    }

    /// <summary>Gets how many times the underlying factory ran (for tests).</summary>
    internal int FactoryCalls => Volatile.Read(ref _factoryCalls);

    internal static SharedRedisConnection FromConfiguration(ConfigurationOptions configuration) =>
        new(async () => await ConnectionMultiplexer.ConnectAsync(configuration), owned: true);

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
    internal async Task<IConnectionMultiplexer> GetSharedAsync()
    {
        var multiplexer = await GetAsync();
        lock (_gate)
        {
            if (_view is null || !ReferenceEquals(((NonOwningConnectionMultiplexer)(object)_view).Inner, multiplexer))
            {
                _view = NonOwningConnectionMultiplexer.Wrap(multiplexer);
            }

            return _view;
        }
    }

    internal Task<IConnectionMultiplexer> GetAsync()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_connection is null || _connection.IsFaulted || _connection.IsCanceled)
            {
                Interlocked.Increment(ref _factoryCalls);
                _connection = _factory();
            }

            return _connection;
        }
    }

    /// <inheritdoc/>
    /// <remarks>An open still in flight is awaited, so a late success is disposed and not leaked.</remarks>
    public async ValueTask DisposeAsync()
    {
        if (TakeOwnedConnection() is not { } connection)
        {
            return;
        }

        IConnectionMultiplexer multiplexer;
        try
        {
            multiplexer = await connection;
        }
        catch (Exception ex) when (ex is RedisException or OperationCanceledException or ObjectDisposedException)
        {
            return;
        }

        await multiplexer.DisposeAsync();
    }

    /// <inheritdoc/>
    /// <remarks>An open still in flight disposes its multiplexer when it completes.</remarks>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Usage",
        "VSTHRD002:Synchronously waiting on tasks or awaiters",
        Justification = "Result is read only after IsCompletedSuccessfully, so it does not block.")]
    public void Dispose()
    {
        if (TakeOwnedConnection() is not { } connection)
        {
            return;
        }

        if (connection.IsCompletedSuccessfully)
        {
            connection.Result.Dispose();
            return;
        }

        _ = connection.ContinueWith(
            static completed => completed.Result.Dispose(),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnRanToCompletion | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// Marks the connection disposed, so no later call opens another multiplexer, and hands back
    /// the open (completed or still in flight) when this class owns it.
    /// </summary>
    private Task<IConnectionMultiplexer>? TakeOwnedConnection()
    {
        Task<IConnectionMultiplexer>? connection;
        lock (_gate)
        {
            _disposed = true;
            connection = _connection;
            _connection = null;
            _view = null;
        }

        return _owned ? connection : null;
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
