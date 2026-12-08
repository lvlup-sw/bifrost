// =============================================================================
// <copyright file="BifrostDurableRedisWakeOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using StackExchange.Redis;

namespace Bifrost.Durable.Redis;

/// <summary>
/// Configuration options for <see cref="RedisAdvisoryWakeNotifier"/>, an opt-in
/// <c>StackExchange.Redis</c> Pub/Sub advisory wake backplane for high-fanout durable worker clusters.
/// </summary>
/// <remarks>
/// Per Bifrost Invariant U-1, Redis is used strictly as an ephemeral Pub/Sub wake hint.
/// PostgreSQL remains the sole system of record for durability, leasing, and fencing.
/// </remarks>
public sealed class BifrostDurableRedisWakeOptions
{
    // The largest delay .NET timers accept (uint.MaxValue - 1 milliseconds, about 49.7 days).
    private static readonly TimeSpan MaxTimerDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1d);

    private string channelPrefix = "bifrost:wake:";
    private TimeSpan coalesceWindow = TimeSpan.FromMilliseconds(2);
    private TimeSpan reconnectDelay = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Gets or sets the optional <c>StackExchange.Redis</c> connection string used when neither
    /// <see cref="ConnectionMultiplexerFactory"/> nor a registered <see cref="IConnectionMultiplexer"/> is provided.
    /// </summary>
    /// <remarks>
    /// Connection precedence: <see cref="ConnectionMultiplexerFactory"/>, then a registered
    /// <see cref="IConnectionMultiplexer"/> (so producers and workers share it), then this string.
    /// Registration fails when none of the three is available.
    /// </remarks>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Gets or sets an optional factory creating the <see cref="IConnectionMultiplexer"/> used for Pub/Sub wake hints.
    /// </summary>
    public Func<Task<IConnectionMultiplexer>>? ConnectionMultiplexerFactory { get; set; }

    /// <summary>
    /// Gets or sets the Redis channel prefix prepended to each physical pool or partition identifier.
    /// Defaults to <c>"bifrost:wake:"</c>.
    /// </summary>
    /// <exception cref="ArgumentException">Thrown when value is null or whitespace.</exception>
    public string ChannelPrefix
    {
        get => this.channelPrefix;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            this.channelPrefix = value;
        }
    }

    /// <summary>
    /// Gets or sets the per-pool burst coalescing window before emitting a Redis <c>PUBLISH</c> wake hint.
    /// Defaults to 2 milliseconds. Set to <see cref="TimeSpan.Zero"/> to coalesce only across in-flight publishes.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is negative or exceeds the .NET timer limit.</exception>
    public TimeSpan CoalesceWindow
    {
        get => this.coalesceWindow;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, MaxTimerDelay);
            this.coalesceWindow = value;
        }
    }

    /// <summary>
    /// Gets or sets the backoff applied before retrying a failed Redis connection or subscription attempt.
    /// Defaults to 250 milliseconds.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is not positive or exceeds the .NET timer limit.</exception>
    public TimeSpan ReconnectDelay
    {
        get => this.reconnectDelay;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, MaxTimerDelay);
            this.reconnectDelay = value;
        }
    }
}
