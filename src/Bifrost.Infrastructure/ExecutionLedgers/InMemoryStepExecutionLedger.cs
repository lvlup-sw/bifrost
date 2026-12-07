// =============================================================================
// <copyright file="InMemoryStepExecutionLedger.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers.Binary;
using System.Runtime.CompilerServices;

using BitFaster.Caching;
using BitFaster.Caching.Lfu;
using BitFaster.Caching.Scheduler;

using CommunityToolkit.HighPerformance.Buffers;

using MemoryPack;

using Microsoft.Extensions.Caching.Hybrid;

namespace Bifrost.Infrastructure.ExecutionLedgers;

/// <summary>
/// In-memory implementation of <see cref="IStepExecutionLedger"/> for testing and development,
/// with an optional <see cref="HybridCache"/> L2 backing seam.
/// </summary>
/// <remarks>
/// <para>
/// Stores cached step results in memory using BitFaster's bounded <see cref="ConcurrentLfu{K, V}"/>
/// (with optional write-expiration) by default, or an unbounded <see cref="ConcurrentDictionary{TKey, TValue}"/>
/// when explicitly opted out, keyed by a value-tuple <c>(string StepName, string InputHash)</c> to avoid
/// composite key allocations.
/// </para>
/// <para>
/// When an optional <see cref="HybridCache"/> is supplied, L1 misses check the distributed/hybrid
/// cache seam and writes propagate asynchronously to <see cref="HybridCache"/> while preserving
/// zero-allocation synchronous <see cref="ValueTask{TResult}"/> hits from L1.
/// </para>
/// </remarks>
public sealed class InMemoryStepExecutionLedger : IStepExecutionLedger
{
    private const int HybridExpiryHeaderSize = sizeof(byte) + sizeof(long);

    private static readonly HybridCacheEntryOptions ReadOnlyProbeOptions = new()
    {
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableLocalCacheWrite
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    private readonly ICacheStore _cacheStore;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<InMemoryStepExecutionLedger> _logger;
    private readonly HybridCache? _hybridCache;
    private readonly TimeSpan? _defaultHybridExpiration;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryStepExecutionLedger"/> class
    /// with default settings using BitFaster's bounded <see cref="ConcurrentLfu{K, V}"/>.
    /// </summary>
    /// <param name="timeProvider">The time provider for TTL calculations.</param>
    /// <param name="logger">The logger instance.</param>
    public InMemoryStepExecutionLedger(TimeProvider timeProvider, ILogger<InMemoryStepExecutionLedger> logger)
        : this(timeProvider, null, logger, null)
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
        : this(timeProvider, options, logger, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryStepExecutionLedger"/> class
    /// with configurable cache options and an optional <see cref="HybridCache"/> L2 backing seam.
    /// </summary>
    /// <param name="timeProvider">The time provider for TTL calculations.</param>
    /// <param name="options">Optional configuration options for cache behavior.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="hybridCache">Optional <see cref="HybridCache"/> L2 backing seam.</param>
    public InMemoryStepExecutionLedger(
        TimeProvider timeProvider,
        IOptions<StepExecutionLedgerOptions>? options,
        ILogger<InMemoryStepExecutionLedger> logger,
        HybridCache? hybridCache)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        ArgumentNullException.ThrowIfNull(timeProvider, nameof(timeProvider));
        _timeProvider = timeProvider;
        _logger = logger;
        _hybridCache = hybridCache;

        var ledgerOptions = options?.Value ?? new StepExecutionLedgerOptions();
        _defaultHybridExpiration = ledgerOptions.ExpireAfterWrite;
        _cacheStore = ledgerOptions.UseBitFasterCache
            ? new BitFasterCacheStore(ledgerOptions.CacheCapacity, ledgerOptions.ExpireAfterWrite)
            : new DictionaryCacheStore();
    }

    internal int CachedEntryCount => _cacheStore.Count;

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

        if (_cacheStore.TryGetValue(key, out var entry))
        {
            if (entry.ExpiresAt.HasValue && _timeProvider.GetUtcNow() > entry.ExpiresAt.GetValueOrDefault())
            {
                if (_logger.IsEnabled(LogLevel.Debug))
                {
                    _logger.LogDebug("Cache entry expired for step {StepName} with hash {InputHash}", stepName, inputHash);
                }

                // Discard only the local copy: another ledger may have refreshed the shared entry,
                // so probe the backing cache rather than deleting it.
                _cacheStore.TryRemove(key);
                return _hybridCache is null
                    ? default
                    : TryGetFromHybridAsync<TResult>(stepName, inputHash, key, cancellationToken);
            }

            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug("Cache hit for step {StepName} with hash {InputHash}", stepName, inputHash);
            }

            var result = MemoryPackSerializer.Deserialize<TResult>(entry.Data);
            return new ValueTask<TResult?>(result);
        }

        if (_hybridCache is not null)
        {
            return TryGetFromHybridAsync<TResult>(stepName, inputHash, key, cancellationToken);
        }

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug("Cache miss for step {StepName} with hash {InputHash}", stepName, inputHash);
        }

        return default;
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

        if (_hybridCache is null)
        {
            return Task.CompletedTask;
        }

        // A configured default TTL becomes an absolute deadline in the shared payload, so a ledger
        // that hydrates the entry later honours the original write's deadline. An explicit TTL wins.
        var sharedExpiresAt = expiresAt
            ?? (_defaultHybridExpiration is { } defaultTtl && defaultTtl > TimeSpan.Zero
                ? _timeProvider.GetUtcNow().Add(defaultTtl)
                : null);

        return WriteToHybridAsync(stepName, inputHash, data, sharedExpiresAt, ttl, cancellationToken);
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

    // Versioned, format-specific prefix: this ledger stores a MemoryPack byte envelope, which is
    // incompatible with the typed payload HybridStepExecutionLedger stores for the same step.
    private static string FormatHybridKey(string stepName, string inputHash) =>
        $"step-mp:v1:{stepName.Length}:{stepName}:{inputHash}";

    private static byte[] PackHybridPayload(byte[] data, DateTimeOffset? expiresAt)
    {
        var payload = new byte[HybridExpiryHeaderSize + data.Length];
        if (expiresAt.HasValue)
        {
            payload[0] = 1;
            BinaryPrimitives.WriteInt64LittleEndian(
                payload.AsSpan(1, sizeof(long)),
                expiresAt.GetValueOrDefault().UtcTicks);
        }

        data.CopyTo(payload.AsSpan(HybridExpiryHeaderSize));
        return payload;
    }

    private static bool TryUnpackHybridPayload(
        byte[] payload,
        out byte[] data,
        out DateTimeOffset? expiresAt)
    {
        if (payload.Length < HybridExpiryHeaderSize)
        {
            data = [];
            expiresAt = null;
            return false;
        }

        expiresAt = payload[0] == 1
            ? new DateTimeOffset(BinaryPrimitives.ReadInt64LittleEndian(payload.AsSpan(1, sizeof(long))), TimeSpan.Zero)
            : null;
        data = payload[HybridExpiryHeaderSize..];
        return true;
    }

    private async ValueTask<TResult?> TryGetFromHybridAsync<TResult>(
        string stepName,
        string inputHash,
        (string StepName, string InputHash) key,
        CancellationToken cancellationToken)
        where TResult : class
    {
        var hybridKey = FormatHybridKey(stepName, inputHash);
        var payload = await _hybridCache!.GetOrCreateAsync<byte[]?>(
            hybridKey,
            static _ => ValueTask.FromResult<byte[]?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (payload is null || !TryUnpackHybridPayload(payload, out var data, out var expiresAt))
        {
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug("Cache miss for step {StepName} with hash {InputHash}", stepName, inputHash);
            }

            return null;
        }

        if (expiresAt.HasValue && _timeProvider.GetUtcNow() > expiresAt.GetValueOrDefault())
        {
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug("L2 cache entry expired for step {StepName} with hash {InputHash}", stepName, inputHash);
            }

            // Report a miss without deleting: a refresh may have been written after this read.
            return null;
        }

        // Install the probe result only if no local write won meanwhile; otherwise return the
        // newer local value.
        var current = _cacheStore.GetOrAdd(key, new CacheEntry(data, expiresAt));
        data = current.Data;

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug("L2 cache hit for step {StepName} with hash {InputHash}", stepName, inputHash);
        }

        return MemoryPackSerializer.Deserialize<TResult>(data);
    }

    private async Task WriteToHybridAsync(
        string stepName,
        string inputHash,
        byte[] data,
        DateTimeOffset? expiresAt,
        TimeSpan? ttl,
        CancellationToken cancellationToken)
    {
        var effectiveTtl = ttl ?? _defaultHybridExpiration;
        HybridCacheEntryOptions? entryOptions = effectiveTtl is { } duration && duration > TimeSpan.Zero
            ? new HybridCacheEntryOptions { Expiration = duration }
            : null;

        var payload = PackHybridPayload(data, expiresAt);
        await _hybridCache!.SetAsync(
            FormatHybridKey(stepName, inputHash),
            payload,
            entryOptions,
            cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Cache entry containing serialized data and optional expiration time.
    /// </summary>
    /// <param name="Data">The serialized byte array value.</param>
    /// <param name="ExpiresAt">The optional expiration time.</param>
    internal sealed record CacheEntry(byte[] Data, DateTimeOffset? ExpiresAt);

    private interface ICacheStore
    {
        int Count { get; }

        bool TryGetValue((string StepName, string InputHash) key, out CacheEntry entry);

        void AddOrUpdate((string StepName, string InputHash) key, CacheEntry entry);

        CacheEntry GetOrAdd((string StepName, string InputHash) key, CacheEntry entry);

        bool TryRemove((string StepName, string InputHash) key);
    }

    private sealed class DictionaryCacheStore : ICacheStore
    {
        private readonly ConcurrentDictionary<(string StepName, string InputHash), CacheEntry> _cache =
            new(StepCacheKeyComparer.Instance);

        public int Count => _cache.Count;

        public bool TryGetValue((string StepName, string InputHash) key, out CacheEntry entry)
        {
            return _cache.TryGetValue(key, out entry!);
        }

        public void AddOrUpdate((string StepName, string InputHash) key, CacheEntry entry)
        {
            _cache[key] = entry;
        }

        public CacheEntry GetOrAdd((string StepName, string InputHash) key, CacheEntry entry)
        {
            return _cache.GetOrAdd(key, entry);
        }

        public bool TryRemove((string StepName, string InputHash) key)
        {
            return _cache.TryRemove(key, out _);
        }
    }

    private sealed class BitFasterCacheStore : ICacheStore
    {
        private readonly ICache<(string StepName, string InputHash), CacheEntry> _cache;

        public BitFasterCacheStore(int capacity, TimeSpan? expireAfterWrite)
        {
            var builder = new ConcurrentLfuBuilder<(string StepName, string InputHash), CacheEntry>()
                .WithConcurrencyLevel(Environment.ProcessorCount)
                .WithCapacity(capacity)
                .WithScheduler(new ForegroundScheduler())
                .WithKeyComparer(StepCacheKeyComparer.Instance);

            if (expireAfterWrite.HasValue)
            {
                builder = builder.WithExpireAfterWrite(expireAfterWrite.GetValueOrDefault());
            }

            _cache = builder.Build();
        }

        public int Count => _cache.Count;

        public bool TryGetValue((string StepName, string InputHash) key, out CacheEntry entry)
        {
            return _cache.TryGet(key, out entry!);
        }

        public void AddOrUpdate((string StepName, string InputHash) key, CacheEntry entry)
        {
            _cache.AddOrUpdate(key, entry);
        }

        public CacheEntry GetOrAdd((string StepName, string InputHash) key, CacheEntry entry)
        {
            return _cache.GetOrAdd(key, static (_, value) => value, entry);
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
