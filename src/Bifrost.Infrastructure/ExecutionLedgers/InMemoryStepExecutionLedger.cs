// =============================================================================
// <copyright file="InMemoryStepExecutionLedger.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;

using BitFaster.Caching.Lru;

using CommunityToolkit.HighPerformance.Buffers;

using MemoryPack;

using Microsoft.Extensions.Logging;

namespace Strategos.Infrastructure.ExecutionLedgers;

/// <summary>
/// In-memory implementation of <see cref="IStepExecutionLedger"/> for testing and development.
/// </summary>
/// <remarks>
/// <para>
/// Stores cached step results in memory using either a
/// <see cref="ConcurrentDictionary{TKey, TValue}"/> or BitFaster's <see cref="ConcurrentLru{K, V}"/>
/// keyed by a value-tuple <c>(string StepName, string InputHash)</c> to avoid composite key allocations.
/// </para>
/// </remarks>
public sealed class InMemoryStepExecutionLedger : IStepExecutionLedger
{
    private readonly ICacheStore _cacheStore;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<InMemoryStepExecutionLedger> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryStepExecutionLedger"/> class
    /// with default settings using <see cref="ConcurrentDictionary{TKey, TValue}"/>.
    /// </summary>
    /// <param name="timeProvider">The time provider for TTL calculations.</param>
    /// <param name="logger">The logger instance.</param>
    public InMemoryStepExecutionLedger(TimeProvider timeProvider, ILogger<InMemoryStepExecutionLedger> logger)
        : this(timeProvider, null, logger)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryStepExecutionLedger"/> class
    /// with configurable cache options.
    /// </summary>
    /// <param name="timeProvider">The time provider for TTL calculations.</param>
    /// <param name="options">Optional configuration options for cache behavior.</param>
    /// <param name="logger">The logger instance.</param>
    public InMemoryStepExecutionLedger(
        TimeProvider timeProvider,
        IOptions<StepExecutionLedgerOptions>? options,
        ILogger<InMemoryStepExecutionLedger> logger)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        ArgumentNullException.ThrowIfNull(timeProvider, nameof(timeProvider));
        _timeProvider = timeProvider;
        _logger = logger;

        var ledgerOptions = options?.Value ?? new StepExecutionLedgerOptions();
        _cacheStore = ledgerOptions.UseBitFasterCache
            ? new BitFasterCacheStore(ledgerOptions.CacheCapacity)
            : new DictionaryCacheStore();
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="stepName"/> or <paramref name="inputHash"/> is null or whitespace.
    /// </exception>
    public ValueTask<TResult?> TryGetCachedResultAsync<TResult>(
        string stepName,
        string inputHash,
        CancellationToken cancellationToken)
        where TResult : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepName, nameof(stepName));
        ArgumentException.ThrowIfNullOrWhiteSpace(inputHash, nameof(inputHash));

        var key = (stepName, inputHash);

        if (!_cacheStore.TryGetValue(key, out var entry))
        {
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug("Cache miss for step {StepName} with hash {InputHash}", stepName, inputHash);
            }

            return default;
        }

        if (entry.ExpiresAt.HasValue && _timeProvider.GetUtcNow() > entry.ExpiresAt.GetValueOrDefault())
        {
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug("Cache entry expired for step {StepName} with hash {InputHash}", stepName, inputHash);
            }

            _cacheStore.TryRemove(key);
            return default;
        }

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug("Cache hit for step {StepName} with hash {InputHash}", stepName, inputHash);
        }

        var result = MemoryPackSerializer.Deserialize<TResult>(entry.Data);
        return new ValueTask<TResult?>(result);
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="stepName"/> or <paramref name="inputHash"/> is null or whitespace.
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="result"/> is null.
    /// </exception>
    public Task CacheResultAsync<TResult>(
        string stepName,
        string inputHash,
        TResult result,
        TimeSpan? ttl,
        CancellationToken cancellationToken)
        where TResult : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stepName, nameof(stepName));
        ArgumentException.ThrowIfNullOrWhiteSpace(inputHash, nameof(inputHash));
        ArgumentNullException.ThrowIfNull(result, nameof(result));

        var key = (stepName, inputHash);
        var data = MemoryPackSerializer.Serialize(result);

        DateTimeOffset? expiresAt = ttl.HasValue
            ? _timeProvider.GetUtcNow().Add(ttl.GetValueOrDefault())
            : null;

        var entry = new CacheEntry(data, expiresAt);
        _cacheStore.AddOrUpdate(key, entry);

        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="input"/> is null.
    /// </exception>
    public string ComputeInputHash<TInput>(TInput input)
        where TInput : class
    {
        ArgumentNullException.ThrowIfNull(input, nameof(input));

        using var bufferWriter = new ArrayPoolBufferWriter<byte>();
        MemoryPackSerializer.Serialize(bufferWriter, input);

        Span<byte> hashBytes = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(bufferWriter.WrittenSpan, hashBytes);

        return Convert.ToHexStringLower(hashBytes);
    }

    /// <summary>
    /// Cache entry containing serialized data and optional expiration time.
    /// </summary>
    /// <param name="Data">The serialized byte array value.</param>
    /// <param name="ExpiresAt">The optional expiration time.</param>
    internal sealed record CacheEntry(byte[] Data, DateTimeOffset? ExpiresAt);

    private interface ICacheStore
    {
        bool TryGetValue((string StepName, string InputHash) key, out CacheEntry entry);

        void AddOrUpdate((string StepName, string InputHash) key, CacheEntry entry);

        bool TryRemove((string StepName, string InputHash) key);
    }

    private sealed class DictionaryCacheStore : ICacheStore
    {
        private readonly ConcurrentDictionary<(string StepName, string InputHash), CacheEntry> _cache =
            new(StepCacheKeyComparer.Instance);

        public bool TryGetValue((string StepName, string InputHash) key, out CacheEntry entry)
        {
            return _cache.TryGetValue(key, out entry!);
        }

        public void AddOrUpdate((string StepName, string InputHash) key, CacheEntry entry)
        {
            _cache[key] = entry;
        }

        public bool TryRemove((string StepName, string InputHash) key)
        {
            return _cache.TryRemove(key, out _);
        }
    }

    private sealed class BitFasterCacheStore : ICacheStore
    {
        private readonly ConcurrentLru<(string StepName, string InputHash), CacheEntry> _cache;

        public BitFasterCacheStore(int capacity)
        {
            _cache = new ConcurrentLru<(string StepName, string InputHash), CacheEntry>(
                Environment.ProcessorCount,
                capacity,
                StepCacheKeyComparer.Instance);
        }

        public bool TryGetValue((string StepName, string InputHash) key, out CacheEntry entry)
        {
            return _cache.TryGet(key, out entry!);
        }

        public void AddOrUpdate((string StepName, string InputHash) key, CacheEntry entry)
        {
            _cache.AddOrUpdate(key, entry);
        }

        public bool TryRemove((string StepName, string InputHash) key)
        {
            return _cache.TryRemove(key);
        }
    }

    private sealed class StepCacheKeyComparer : IEqualityComparer<(string StepName, string InputHash)>
    {
        internal static readonly StepCacheKeyComparer Instance = new();

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals((string StepName, string InputHash) x, (string StepName, string InputHash) y)
        {
            return string.Equals(x.StepName, y.StepName, StringComparison.Ordinal)
                && string.Equals(x.InputHash, y.InputHash, StringComparison.Ordinal);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetHashCode((string StepName, string InputHash) obj)
        {
            return HashCode.Combine(
                StringComparer.Ordinal.GetHashCode(obj.StepName),
                StringComparer.Ordinal.GetHashCode(obj.InputHash));
        }
    }
}
