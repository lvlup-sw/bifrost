// =============================================================================
// <copyright file="BifrostRedisBufferDistributedCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Text;

using Bifrost.Buffers;

using Microsoft.Extensions.Caching.Distributed;

using StackExchange.Redis;

namespace Bifrost.Caching.Fusion;

/// <summary>
/// Single-command Redis <see cref="IBufferDistributedCache"/> backed by <see cref="SharedRedisConnection"/>.
/// Stores FusionCache binary payloads directly as native Redis strings (<c>GET</c>, <c>SET ... PX</c>, <c>DEL</c>)
/// instead of <c>StackExchangeRedisCache</c>'s 3-field Hash wrapper (<c>HMGET</c>+<c>HGET</c> and <c>HMSET</c>+<c>EXPIRE</c>).
/// </summary>
internal sealed class BifrostRedisBufferDistributedCache : IBufferDistributedCache, IAsyncDisposable, IDisposable
{
    private readonly SharedRedisConnection? _sharedConnection;
    private readonly ConfigurationOptions? _reconnectConfiguration;
    private readonly Func<Task<IConnectionMultiplexer>> _connectionFactory;
    private readonly RedisKey _instancePrefix;
    private readonly bool _hasPrefix;
    private readonly bool _ownsReconnectConnections;
    private readonly Lock _reconnectGate = new();
    private IConnectionMultiplexer? _reconnectMultiplexer;
    private bool _disposed;

    private BifrostRedisBufferDistributedCache(
        SharedRedisConnection? sharedConnection,
        ConfigurationOptions? reconnectConfiguration,
        Func<Task<IConnectionMultiplexer>> connectionFactory,
        string? instanceName,
        bool ownsReconnectConnections)
    {
        _sharedConnection = sharedConnection;
        _reconnectConfiguration = reconnectConfiguration;
        _connectionFactory = connectionFactory;
        _ownsReconnectConnections = ownsReconnectConnections;
        if (string.IsNullOrEmpty(instanceName))
        {
            return;
        }

        _instancePrefix = Encoding.UTF8.GetBytes(instanceName);
        _hasPrefix = true;
    }

    /// <summary>Gets the multiplexer factory used by this L2 cache instance.</summary>
    internal Func<Task<IConnectionMultiplexer>> ConnectionMultiplexerFactory => _connectionFactory;

    internal static BifrostRedisBufferDistributedCache CreateShared(
        SharedRedisConnection sharedConnection,
        string? instanceName) =>
        new(
            sharedConnection,
            reconnectConfiguration: null,
            sharedConnection.GetSharedAsync,
            instanceName,
            ownsReconnectConnections: false);

    internal static BifrostRedisBufferDistributedCache CreateForceReconnectHost(
        Func<Task<IConnectionMultiplexer>> hostFactory,
        string? instanceName) =>
        new(
            sharedConnection: null,
            reconnectConfiguration: null,
            async () => NonOwningConnectionMultiplexer.Wrap(await hostFactory()),
            instanceName,
            ownsReconnectConnections: false);

    internal static BifrostRedisBufferDistributedCache CreateForceReconnectOwned(
        ConfigurationOptions configuration,
        string? instanceName) =>
        new(
            sharedConnection: null,
            reconnectConfiguration: configuration,
            async () => await ConnectionMultiplexer.ConnectAsync(configuration),
            instanceName,
            ownsReconnectConnections: true);

    /// <inheritdoc/>
    public bool TryGet(string key, IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(destination);
        var database = GetDatabaseSync();
        using var lease = ReadLeaseSync(database, FormatKey(key));
        if (lease is null)
        {
            return false;
        }

        destination.Write(lease.Span);
        return true;
    }

    /// <inheritdoc/>
    public async ValueTask<bool> TryGetAsync(
        string key,
        IBufferWriter<byte> destination,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(destination);
        token.ThrowIfCancellationRequested();
        var database = await GetDatabaseAsync(token);
        using var lease = await ReadLeaseAsync(database, FormatKey(key));
        if (lease is null)
        {
            return false;
        }

        destination.Write(lease.Span);
        return true;
    }

    /// <inheritdoc/>
    public void Set(string key, ReadOnlySequence<byte> value, DistributedCacheEntryOptions options)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(options);
        var expiration = ResolveExpiration(options);
        var database = GetDatabaseSync();
        var redisKey = FormatKey(key);
        if (value.IsSingleSegment)
        {
            WriteStringSync(database, redisKey, value.First, expiration);
            return;
        }

        using var buffer = new PooledByteBufferWriter(checked((int)value.Length));
        CopySequence(value, buffer);
        WriteStringSync(database, redisKey, buffer.WrittenMemory, expiration);
    }

    /// <inheritdoc/>
    public async ValueTask SetAsync(
        string key,
        ReadOnlySequence<byte> value,
        DistributedCacheEntryOptions options,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(options);
        token.ThrowIfCancellationRequested();
        var expiration = ResolveExpiration(options);
        var database = await GetDatabaseAsync(token);
        var redisKey = FormatKey(key);
        if (value.IsSingleSegment)
        {
            await WriteStringAsync(database, redisKey, value.First, expiration);
            return;
        }

        using var buffer = new PooledByteBufferWriter(checked((int)value.Length));
        CopySequence(value, buffer);
        await WriteStringAsync(database, redisKey, buffer.WrittenMemory, expiration);
    }

    /// <inheritdoc/>
    public byte[]? Get(string key)
    {
        ArgumentNullException.ThrowIfNull(key);
        var database = GetDatabaseSync();
        using var lease = ReadLeaseSync(database, FormatKey(key));
        return lease is null ? null : lease.Span.ToArray();
    }

    /// <inheritdoc/>
    public async Task<byte[]?> GetAsync(string key, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        token.ThrowIfCancellationRequested();
        var database = await GetDatabaseAsync(token);
        using var lease = await ReadLeaseAsync(database, FormatKey(key));
        return lease is null ? null : lease.Span.ToArray();
    }

    /// <inheritdoc/>
    public void Set(string key, byte[] value, DistributedCacheEntryOptions options)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(options);
        Set(key, new ReadOnlySequence<byte>(value), options);
    }

    /// <inheritdoc/>
    public Task SetAsync(
        string key,
        byte[] value,
        DistributedCacheEntryOptions options,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(options);
        return SetAsync(key, new ReadOnlySequence<byte>(value), options, token).AsTask();
    }

    /// <inheritdoc/>
    public void Refresh(string key) => ArgumentNullException.ThrowIfNull(key);

    /// <inheritdoc/>
    public Task RefreshAsync(string key, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        token.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    public void Remove(string key)
    {
        ArgumentNullException.ThrowIfNull(key);
        var database = GetDatabaseSync();
        DeleteKeySync(database, FormatKey(key));
    }

    /// <inheritdoc/>
    public async Task RemoveAsync(string key, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        token.ThrowIfCancellationRequested();
        var database = await GetDatabaseAsync(token);
        await DeleteKeyAsync(database, FormatKey(key));
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        using var toDispose = TakeOwnedReconnectMultiplexer();
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await using var toDispose = TakeOwnedReconnectMultiplexer();
    }

    private static void CopySequence(ReadOnlySequence<byte> source, PooledByteBufferWriter destination)
    {
        foreach (var segment in source)
        {
            destination.Write(segment.Span);
        }
    }

    private static Expiration ResolveExpiration(DistributedCacheEntryOptions options)
    {
        if (options.AbsoluteExpirationRelativeToNow is { } relative)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(relative, TimeSpan.Zero, nameof(options));
            return new Expiration(relative);
        }

        if (options.AbsoluteExpiration is { } absolute)
        {
            var remaining = absolute - DateTimeOffset.UtcNow;
            if (remaining <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(options),
                    absolute,
                    "The absolute expiration value must be in the future.");
            }

            return new Expiration(remaining);
        }

        if (options.SlidingExpiration is not { } sliding)
        {
            return default;
        }

        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(sliding, TimeSpan.Zero, nameof(options));
        return new Expiration(sliding);
    }

    private static IDatabase DatabaseOf(IConnectionMultiplexer multiplexer) => multiplexer.GetDatabase();

    private RedisKey FormatKey(string key) =>
        _hasPrefix ? _instancePrefix.Append(key) : (RedisKey)key;

    private async ValueTask<IDatabase> GetDatabaseAsync(CancellationToken token)
    {
        if (_sharedConnection is not null)
        {
            return DatabaseOf(await _sharedConnection.GetAsync(token));
        }

        return await GetForceReconnectDatabaseAsync();
    }

    private IDatabase GetDatabaseSync()
    {
        if (_sharedConnection is not null)
        {
            return DatabaseOf(_sharedConnection.GetSync());
        }

        return GetForceReconnectDatabaseSync();
    }

    private async ValueTask<IDatabase> GetForceReconnectDatabaseAsync()
    {
        if (TryGetActiveReconnectDatabase(out var existing))
        {
            return existing;
        }

        return InstallReconnectDatabase(await _connectionFactory());
    }

    private IDatabase GetForceReconnectDatabaseSync()
    {
        if (TryGetActiveReconnectDatabase(out var existing))
        {
            return existing;
        }

        if (_reconnectConfiguration is not null)
        {
            return InstallReconnectDatabase(ConnectionMultiplexer.Connect(_reconnectConfiguration));
        }

        var opening = _connectionFactory();
        if (!opening.IsCompletedSuccessfully)
        {
            throw new InvalidOperationException("Synchronous distributed cache operations require an open connection or a RedisConnectionString.");
        }

        return InstallReconnectDatabase(opening.Result);
    }

    private bool TryGetActiveReconnectDatabase([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out IDatabase? database)
    {
        IConnectionMultiplexer? stale = null;
        lock (_reconnectGate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_reconnectMultiplexer is { IsConnected: true } current)
            {
                database = current.GetDatabase();
                return true;
            }

            stale = _reconnectMultiplexer;
            _reconnectMultiplexer = null;
        }

        DisposeReconnectMultiplexerIfOwned(stale);
        database = null;
        return false;
    }

    private IDatabase InstallReconnectDatabase(IConnectionMultiplexer opened)
    {
        IConnectionMultiplexer? previous = null;
        bool disposed;
        lock (_reconnectGate)
        {
            disposed = _disposed;
            if (!disposed)
            {
                previous = _reconnectMultiplexer;
                _reconnectMultiplexer = opened;
            }
        }

        DisposeReconnectMultiplexerIfOwned(previous);
        if (!disposed)
        {
            return opened.GetDatabase();
        }

        DisposeReconnectMultiplexerIfOwned(opened);
        throw new ObjectDisposedException(nameof(BifrostRedisBufferDistributedCache));
    }

    private void InvalidateReconnectMultiplexer(IConnectionMultiplexer faulted)
    {
        if (_sharedConnection is not null)
        {
            return;
        }

        IConnectionMultiplexer? evicted = null;
        lock (_reconnectGate)
        {
            if (ReferenceEquals(_reconnectMultiplexer, faulted))
            {
                evicted = _reconnectMultiplexer;
                _reconnectMultiplexer = null;
            }
        }

        DisposeReconnectMultiplexerIfOwned(evicted);
    }

    private IConnectionMultiplexer? TakeOwnedReconnectMultiplexer()
    {
        lock (_reconnectGate)
        {
            _disposed = true;
            var active = _reconnectMultiplexer;
            _reconnectMultiplexer = null;
            return _ownsReconnectConnections ? active : null;
        }
    }

    private void DisposeReconnectMultiplexerIfOwned(IConnectionMultiplexer? multiplexer)
    {
        if (_ownsReconnectConnections && multiplexer is not null)
        {
            multiplexer.Dispose();
        }
    }

    private Lease<byte>? ReadLeaseSync(IDatabase database, RedisKey key)
    {
        try
        {
            return database.StringGetLease(key);
        }
        catch (RedisConnectionException)
        {
            InvalidateReconnectMultiplexer(database.Multiplexer);
            throw;
        }
    }

    private async Task<Lease<byte>?> ReadLeaseAsync(IDatabase database, RedisKey key)
    {
        try
        {
            return await database.StringGetLeaseAsync(key);
        }
        catch (RedisConnectionException)
        {
            InvalidateReconnectMultiplexer(database.Multiplexer);
            throw;
        }
    }

    private void WriteStringSync(IDatabase database, RedisKey key, ReadOnlyMemory<byte> value, Expiration expiration)
    {
        try
        {
            database.StringSet(key, value, expiration, ValueCondition.Always, CommandFlags.None);
        }
        catch (RedisConnectionException)
        {
            InvalidateReconnectMultiplexer(database.Multiplexer);
            throw;
        }
    }

    private async Task WriteStringAsync(IDatabase database, RedisKey key, ReadOnlyMemory<byte> value, Expiration expiration)
    {
        try
        {
            await database.StringSetAsync(key, value, expiration, ValueCondition.Always, CommandFlags.None);
        }
        catch (RedisConnectionException)
        {
            InvalidateReconnectMultiplexer(database.Multiplexer);
            throw;
        }
    }

    private void DeleteKeySync(IDatabase database, RedisKey key)
    {
        try
        {
            database.KeyDelete(key);
        }
        catch (RedisConnectionException)
        {
            InvalidateReconnectMultiplexer(database.Multiplexer);
            throw;
        }
    }

    private async Task DeleteKeyAsync(IDatabase database, RedisKey key)
    {
        try
        {
            await database.KeyDeleteAsync(key);
        }
        catch (RedisConnectionException)
        {
            InvalidateReconnectMultiplexer(database.Multiplexer);
            throw;
        }
    }
}
