using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Numerics.Tensors;
using System.Runtime.InteropServices;
using System.Text;
using BitFaster.Caching.Lfu;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Bifrost.Ontology.Embeddings;

/// <summary>
/// An <see cref="IEmbeddingProvider"/> decorator providing a bounded L1 W-TinyLFU cache
/// (<see cref="ConcurrentLfu{K, V}"/>) storing FP16 (<see cref="Half"/>) vectors keyed by
/// <see cref="XxHash128"/> of model, dimensions, and NFC-normalized input text, with true async
/// single-flight coalescing across concurrent misses and an optional <see cref="HybridCache"/> L2 seam.
/// </summary>
public sealed class CachingEmbeddingProvider : IEmbeddingProvider
{
    private const int MinimumCapacity = 3;
    private const int StackAllocHashBufferThreshold = 1024;

    private static readonly HybridCacheEntryOptions ReadOnlyProbeOptions = new()
    {
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableLocalCacheWrite
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    private readonly IEmbeddingProvider _inner;
    private readonly ConcurrentLfu<EmbeddingCacheKey, Half[]> _l1Cache;
    private readonly ConcurrentDictionary<EmbeddingCacheKey, InflightEntry> _inflight = new();
    private readonly ILogger<CachingEmbeddingProvider> _logger;
    private readonly CachingEmbeddingOptions _options;
    private readonly HybridCache? _hybridCache;
    private readonly HybridCacheEntryOptions? _l2EntryOptions;

    /// <summary>
    /// Initializes a new instance of the <see cref="CachingEmbeddingProvider"/> class.
    /// </summary>
    /// <param name="inner">The underlying embedding provider to decorate.</param>
    /// <param name="options">The caching configuration options.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="hybridCache">Optional L2 distributed cache seam.</param>
    [ActivatorUtilitiesConstructor]
    public CachingEmbeddingProvider(
        IEmbeddingProvider inner,
        IOptions<CachingEmbeddingOptions> options,
        ILogger<CachingEmbeddingProvider> logger,
        HybridCache? hybridCache = null)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _inner = inner;
        _options = options.Value;
        _logger = logger;
        _hybridCache = hybridCache;

        ArgumentOutOfRangeException.ThrowIfLessThan(_options.Capacity, MinimumCapacity);

        _l1Cache = new ConcurrentLfu<EmbeddingCacheKey, Half[]>(_options.Capacity);
        if (_options.L2Expiration is { } expiration)
        {
            _l2EntryOptions = new HybridCacheEntryOptions
            {
                Expiration = expiration,
            };
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CachingEmbeddingProvider"/> class
    /// without requiring DI wrappers.
    /// </summary>
    /// <param name="inner">The underlying embedding provider to decorate.</param>
    /// <param name="options">Optional caching options.</param>
    /// <param name="hybridCache">Optional L2 distributed cache seam.</param>
    public CachingEmbeddingProvider(
        IEmbeddingProvider inner,
        CachingEmbeddingOptions? options = null,
        HybridCache? hybridCache = null)
        : this(
            inner,
            Options.Create(options ?? new CachingEmbeddingOptions()),
            NullLogger<CachingEmbeddingProvider>.Instance,
            hybridCache)
    {
    }

    /// <inheritdoc />
    public int Dimensions => _inner.Dimensions;

    /// <inheritdoc />
    public async Task<float[]> EmbedAsync(string text, CancellationToken ct = default)
    {
        EmbeddingInput.ThrowIfTooLong(text);
        ct.ThrowIfCancellationRequested();

        var normalizedText = NormalizeInput(text);
        var key = ComputeKey(normalizedText);

        if (_l1Cache.TryGet(key, out var cached))
        {
            return ConvertToSingle(cached);
        }

        while (true)
        {
            if (_l1Cache.TryGet(key, out cached))
            {
                return ConvertToSingle(cached);
            }

            var newEntry = new InflightEntry();
            if (_inflight.TryAdd(key, newEntry))
            {
                _ = RunSingleInflightAsync(key, normalizedText, newEntry);
                return await AwaitSingleWaiterAsync(key, newEntry, ct);
            }

            if (_inflight.TryGetValue(key, out var existingEntry) && existingEntry.TryAcquireWaiter())
            {
                return await AwaitSingleWaiterAsync(key, existingEntry, ct);
            }
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<float[]>> EmbedBatchAsync(
        IReadOnlyList<string> texts,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(texts);

        for (var i = 0; i < texts.Count; i++)
        {
            EmbeddingInput.ThrowIfTooLong(texts[i], nameof(texts));
        }

        ct.ThrowIfCancellationRequested();

        if (texts.Count == 0)
        {
            return Array.Empty<float[]>();
        }

        var results = new float[texts.Count][];
        Dictionary<EmbeddingCacheKey, InflightEntry>? batchEntries = null;
        List<(int Index, InflightEntry Entry)>? waitSlots = null;
        List<OwnedBatchMiss>? ownedMisses = null;

        for (var i = 0; i < texts.Count; i++)
        {
            var normalizedText = NormalizeInput(texts[i]);
            var key = ComputeKey(normalizedText);

            if (_l1Cache.TryGet(key, out var cached))
            {
                results[i] = ConvertToSingle(cached);
                continue;
            }

            batchEntries ??= new Dictionary<EmbeddingCacheKey, InflightEntry>();
            waitSlots ??= new List<(int Index, InflightEntry Entry)>();

            if (batchEntries.TryGetValue(key, out var batchEntry))
            {
                waitSlots.Add((i, batchEntry));
                continue;
            }

            var resolved = AcquireOrCreateBatchEntry(key, normalizedText, ref ownedMisses, out var cachedFromRace);
            if (cachedFromRace is not null)
            {
                results[i] = ConvertToSingle(cachedFromRace);
                continue;
            }

            batchEntries[key] = resolved!;
            waitSlots.Add((i, resolved!));
        }

        if (waitSlots is null || waitSlots.Count == 0)
        {
            return results;
        }

        if (ownedMisses is { Count: > 0 })
        {
            _ = RunBatchInflightAsync(ownedMisses);
        }

        try
        {
            for (var i = 0; i < waitSlots.Count; i++)
            {
                var (index, entry) = waitSlots[i];
                var halfVector = await entry.Completion.Task.WaitAsync(ct);
                results[index] = ConvertToSingle(halfVector);
            }
        }
        catch (Exception)
        {
            foreach (var (key, entry) in batchEntries!)
            {
                if (entry.ReleaseWaiter())
                {
                    _inflight.TryRemove(new KeyValuePair<EmbeddingCacheKey, InflightEntry>(key, entry));
                }
            }

            throw;
        }

        return results;
    }

    internal static Half[] ConvertToHalf(float[] source)
    {
        if (source.Length == 0)
        {
            return [];
        }

        var destination = new Half[source.Length];
        TensorPrimitives.ConvertToHalf(source.AsSpan(), destination.AsSpan());
        return destination;
    }

    internal static float[] ConvertToSingle(Half[] source)
    {
        if (source.Length == 0)
        {
            return [];
        }

        var destination = new float[source.Length];
        TensorPrimitives.ConvertToSingle(source.AsSpan(), destination.AsSpan());
        return destination;
    }

    private InflightEntry? AcquireOrCreateBatchEntry(
        EmbeddingCacheKey key,
        string normalizedText,
        ref List<OwnedBatchMiss>? ownedMisses,
        out Half[]? cachedFromRace)
    {
        while (true)
        {
            if (_l1Cache.TryGet(key, out var cached))
            {
                cachedFromRace = cached;
                return null;
            }

            var newEntry = new InflightEntry();
            if (_inflight.TryAdd(key, newEntry))
            {
                ownedMisses ??= new List<OwnedBatchMiss>();
                ownedMisses.Add(new OwnedBatchMiss(key, normalizedText, newEntry));
                cachedFromRace = null;
                return newEntry;
            }

            if (_inflight.TryGetValue(key, out var existingEntry) && existingEntry.TryAcquireWaiter())
            {
                cachedFromRace = null;
                return existingEntry;
            }
        }
    }

    private async Task<float[]> AwaitSingleWaiterAsync(
        EmbeddingCacheKey key,
        InflightEntry entry,
        CancellationToken ct)
    {
        try
        {
            var halfVector = await entry.Completion.Task.WaitAsync(ct);
            return ConvertToSingle(halfVector);
        }
        catch (Exception)
        {
            if (entry.ReleaseWaiter())
            {
                _inflight.TryRemove(new KeyValuePair<EmbeddingCacheKey, InflightEntry>(key, entry));
            }

            throw;
        }
    }

    private async Task RunSingleInflightAsync(
        EmbeddingCacheKey key,
        string normalizedText,
        InflightEntry entry)
    {
        try
        {
            var halfVector = await FetchThroughL2OrInnerAsync(key, normalizedText, entry.Token);
            _l1Cache.AddOrUpdate(key, halfVector);
            entry.Completion.TrySetResult(halfVector);
        }
        catch (OperationCanceledException oce)
        {
            entry.Completion.TrySetCanceled(oce.CancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Embedding request failed for cache key {CacheKey}.", key);
            entry.Completion.TrySetException(ex);
            _ = entry.Completion.Task.Exception;
        }
        finally
        {
            _inflight.TryRemove(new KeyValuePair<EmbeddingCacheKey, InflightEntry>(key, entry));
            entry.MarkCompletedAndDispose();
        }
    }

    private async Task RunBatchInflightAsync(List<OwnedBatchMiss> ownedMisses)
    {
        CancellationTokenSource? multiEntryCts = null;
        CancellationTokenRegistration[]? multiRegistrations = null;

        try
        {
            CancellationToken batchToken;
            if (ownedMisses.Count == 1)
            {
                batchToken = ownedMisses[0].Entry.Token;
            }
            else
            {
                multiEntryCts = new CancellationTokenSource();
                multiRegistrations = new CancellationTokenRegistration[ownedMisses.Count];
                for (var i = 0; i < ownedMisses.Count; i++)
                {
                    multiRegistrations[i] = ownedMisses[i].Entry.Token.Register(
                        static state =>
                        {
                            var (misses, cts) = ((List<OwnedBatchMiss>, CancellationTokenSource))state!;
                            for (var j = 0; j < misses.Count; j++)
                            {
                                if (!misses[j].Entry.Token.IsCancellationRequested)
                                {
                                    return;
                                }
                            }

                            try
                            {
                                cts.Cancel();
                            }
                            catch (ObjectDisposedException)
                            {
                            }
                        },
                        (ownedMisses, multiEntryCts));
                }

                batchToken = multiEntryCts.Token;
            }

            if (_hybridCache is null)
            {
                var texts = new string[ownedMisses.Count];
                for (var i = 0; i < ownedMisses.Count; i++)
                {
                    texts[i] = ownedMisses[i].NormalizedText;
                }

                var vectors = await _inner.EmbedBatchAsync(texts, batchToken);
                if (vectors is null || vectors.Count != ownedMisses.Count)
                {
                    throw new InvalidOperationException(
                        $"Underlying embedding provider returned {vectors?.Count ?? 0} embeddings for {ownedMisses.Count} requested texts.");
                }

                for (var i = 0; i < ownedMisses.Count; i++)
                {
                    var floatVector = vectors[i]
                        ?? throw new InvalidOperationException($"Underlying embedding provider returned a null vector at index {i}.");
                    var halfVector = ConvertToHalf(floatVector);
                    _l1Cache.AddOrUpdate(ownedMisses[i].Key, halfVector);
                    ownedMisses[i].Entry.Completion.TrySetResult(halfVector);
                }
            }
            else
            {
                // Probe L2 or batch-fetch remaining misses.
                var unresolved = new List<OwnedBatchMiss>();
                for (var i = 0; i < ownedMisses.Count; i++)
                {
                    var miss = ownedMisses[i];
                    var l2Bytes = await TryGetFromL2Async(miss.Key, batchToken);
                    if (l2Bytes is not null)
                    {
                        var halfVector = ConvertFromHalfBytes(l2Bytes);
                        _l1Cache.AddOrUpdate(miss.Key, halfVector);
                        miss.Entry.Completion.TrySetResult(halfVector);
                    }
                    else
                    {
                        unresolved.Add(miss);
                    }
                }

                if (unresolved.Count > 0)
                {
                    var texts = new string[unresolved.Count];
                    for (var i = 0; i < unresolved.Count; i++)
                    {
                        texts[i] = unresolved[i].NormalizedText;
                    }

                    var vectors = await _inner.EmbedBatchAsync(texts, batchToken);
                    if (vectors is null || vectors.Count != unresolved.Count)
                    {
                        throw new InvalidOperationException(
                            $"Underlying embedding provider returned {vectors?.Count ?? 0} embeddings for {unresolved.Count} requested texts.");
                    }

                    for (var i = 0; i < unresolved.Count; i++)
                    {
                        var miss = unresolved[i];
                        var floatVector = vectors[i]
                            ?? throw new InvalidOperationException($"Underlying embedding provider returned a null vector at index {i}.");
                        var halfVector = ConvertToHalf(floatVector);
                        _l1Cache.AddOrUpdate(miss.Key, halfVector);
                        await _hybridCache.SetAsync(
                            FormatL2Key(miss.Key),
                            ConvertToHalfBytes(halfVector),
                            _l2EntryOptions,
                            cancellationToken: batchToken);
                        miss.Entry.Completion.TrySetResult(halfVector);
                    }
                }
            }
        }
        catch (OperationCanceledException oce)
        {
            for (var i = 0; i < ownedMisses.Count; i++)
            {
                ownedMisses[i].Entry.Completion.TrySetCanceled(oce.CancellationToken);
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Batch embedding request failed for {Count} cache misses.", ownedMisses.Count);
            for (var i = 0; i < ownedMisses.Count; i++)
            {
                var entry = ownedMisses[i].Entry;
                entry.Completion.TrySetException(ex);
                _ = entry.Completion.Task.Exception;
            }
        }
        finally
        {
            if (multiRegistrations is not null)
            {
                for (var i = 0; i < multiRegistrations.Length; i++)
                {
                    await multiRegistrations[i].DisposeAsync();
                }
            }

            multiEntryCts?.Dispose();

            for (var i = 0; i < ownedMisses.Count; i++)
            {
                var miss = ownedMisses[i];
                _inflight.TryRemove(new KeyValuePair<EmbeddingCacheKey, InflightEntry>(miss.Key, miss.Entry));
                miss.Entry.MarkCompletedAndDispose();
            }
        }
    }

    private async Task<Half[]> FetchThroughL2OrInnerAsync(
        EmbeddingCacheKey key,
        string normalizedText,
        CancellationToken ct)
    {
        if (_hybridCache is null)
        {
            var floatVector = await _inner.EmbedAsync(normalizedText, ct)
                ?? throw new InvalidOperationException("Underlying embedding provider returned a null vector.");
            return ConvertToHalf(floatVector);
        }

        var l2Key = FormatL2Key(key);
        var bytes = await _hybridCache.GetOrCreateAsync(
            l2Key,
            (Provider: this, Text: normalizedText),
            static async (state, token) =>
            {
                var floatVector = await state.Provider._inner.EmbedAsync(state.Text, token)
                    ?? throw new InvalidOperationException("Underlying embedding provider returned a null vector.");
                var halfVector = ConvertToHalf(floatVector);
                return ConvertToHalfBytes(halfVector);
            },
            _l2EntryOptions,
            cancellationToken: ct);

        return ConvertFromHalfBytes(bytes);
    }

    private async ValueTask<byte[]?> TryGetFromL2Async(EmbeddingCacheKey key, CancellationToken ct)
    {
        if (_hybridCache is null)
        {
            return null;
        }

        return await _hybridCache.GetOrCreateAsync<byte[]?>(
            FormatL2Key(key),
            static _ => ValueTask.FromResult<byte[]?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: ct);
    }

    private EmbeddingCacheKey ComputeKey(string normalizedText)
    {
        var model = _options.Model ?? string.Empty;
        var maxBytes = Encoding.UTF8.GetMaxByteCount(model.Length)
            + 1
            + sizeof(int)
            + 1
            + Encoding.UTF8.GetMaxByteCount(normalizedText.Length);

        byte[]? rented = null;
        Span<byte> buffer = maxBytes <= StackAllocHashBufferThreshold
            ? stackalloc byte[StackAllocHashBufferThreshold]
            : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));

        try
        {
            var offset = 0;
            if (model.Length > 0)
            {
                offset += Encoding.UTF8.GetBytes(model, buffer[offset..]);
            }

            buffer[offset++] = 0;
            BinaryPrimitives.WriteInt32LittleEndian(buffer[offset..], _inner.Dimensions);
            offset += sizeof(int);
            buffer[offset++] = 0;
            offset += Encoding.UTF8.GetBytes(normalizedText, buffer[offset..]);

            Span<byte> hash = stackalloc byte[16];
            XxHash128.Hash(buffer[..offset], hash);
            var low = BinaryPrimitives.ReadUInt64LittleEndian(hash[..8]);
            var high = BinaryPrimitives.ReadUInt64LittleEndian(hash[8..]);
            return new EmbeddingCacheKey(high, low);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private static string NormalizeInput(string text)
    {
        try
        {
            return text.IsNormalized(NormalizationForm.FormC)
                ? text
                : text.Normalize(NormalizationForm.FormC);
        }
        catch (ArgumentException)
        {
            return text;
        }
    }

    private static string FormatL2Key(EmbeddingCacheKey key) =>
        string.Create(36, key, static (span, k) =>
        {
            "emb:".CopyTo(span);
            k.High.TryFormat(span[4..20], out _, "x16");
            k.Low.TryFormat(span[20..36], out _, "x16");
        });

    private static byte[] ConvertToHalfBytes(Half[] source)
    {
        if (source.Length == 0)
        {
            return [];
        }

        var bytes = new byte[source.Length * 2];
        if (BitConverter.IsLittleEndian)
        {
            MemoryMarshal.AsBytes(source.AsSpan()).CopyTo(bytes);
        }
        else
        {
            for (var i = 0; i < source.Length; i++)
            {
                BinaryPrimitives.WriteHalfLittleEndian(bytes.AsSpan(i * 2, 2), source[i]);
            }
        }

        return bytes;
    }

    private static Half[] ConvertFromHalfBytes(byte[] bytes)
    {
        if (bytes.Length == 0)
        {
            return [];
        }

        var count = bytes.Length / 2;
        var destination = new Half[count];
        if (BitConverter.IsLittleEndian)
        {
            MemoryMarshal.Cast<byte, Half>(bytes.AsSpan(0, count * 2)).CopyTo(destination);
        }
        else
        {
            for (var i = 0; i < count; i++)
            {
                destination[i] = BinaryPrimitives.ReadHalfLittleEndian(bytes.AsSpan(i * 2, 2));
            }
        }

        return destination;
    }

    internal readonly record struct EmbeddingCacheKey(ulong High, ulong Low)
    {
        public override int GetHashCode() =>
            unchecked((int)(High ^ (High >> 32) ^ Low ^ (Low >> 32)));
    }

    private readonly record struct OwnedBatchMiss(
        EmbeddingCacheKey Key,
        string NormalizedText,
        InflightEntry Entry);

    private sealed class InflightEntry
    {
        private readonly Lock _gate = new();
        private readonly CancellationTokenSource _cts = new();
        private int _waiters = 1;
        private bool _disposed;

        public TaskCompletionSource<Half[]> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public CancellationToken Token => _cts.Token;

        public bool TryAcquireWaiter()
        {
            while (true)
            {
                var current = Volatile.Read(ref _waiters);
                if (current <= 0)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _waiters, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        public bool ReleaseWaiter()
        {
            if (Interlocked.Decrement(ref _waiters) == 0)
            {
                lock (_gate)
                {
                    if (!_disposed)
                    {
                        _cts.Cancel();
                    }
                }

                return true;
            }

            return false;
        }

        public void MarkCompletedAndDispose()
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                _cts.Dispose();
            }
        }
    }
}
