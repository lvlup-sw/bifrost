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
/// The connection opens on first use. A failed open is not cached, so the next caller retries. The
/// multiplexer is disposed with the container only when this class opened it; one returned by a
/// host-supplied factory belongs to the host.
/// </para>
/// </remarks>
internal sealed class SharedRedisConnection : IAsyncDisposable, IDisposable
{
    private readonly Func<Task<IConnectionMultiplexer>> _factory;
    private readonly bool _owned;
    private readonly Lock _gate = new();
    private Task<IConnectionMultiplexer>? _connection;
    private int _factoryCalls;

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

    internal Task<IConnectionMultiplexer> GetAsync()
    {
        lock (_gate)
        {
            if (_connection is null || _connection.IsFaulted || _connection.IsCanceled)
            {
                Interlocked.Increment(ref _factoryCalls);
                _connection = _factory();
            }

            return _connection;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (TakeOwnedConnection() is { } multiplexer)
        {
            await multiplexer.DisposeAsync();
        }
    }

    public void Dispose() => TakeOwnedConnection()?.Dispose();

    private IConnectionMultiplexer? TakeOwnedConnection()
    {
        Task<IConnectionMultiplexer>? connection;
        lock (_gate)
        {
            connection = _connection;
            _connection = null;
        }

        // Only a completed open is disposed; an open still in flight is abandoned with the container.
#pragma warning disable VSTHRD002 // The task has completed successfully, so reading it does not block.
        return _owned && connection is { IsCompletedSuccessfully: true } ? connection.Result : null;
#pragma warning restore VSTHRD002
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
