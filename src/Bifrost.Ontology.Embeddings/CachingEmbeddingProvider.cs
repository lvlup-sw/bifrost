using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Numerics.Tensors;
using System.Runtime.InteropServices;
using System.Text;
using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using BitFaster.Caching;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Bifrost.Ontology.Embeddings;

/// <summary>
/// An <see cref="IEmbeddingProvider"/> decorator providing a bounded L1 W-TinyLFU cache
/// (<see cref="BoundedCache"/>) storing FP16 (<see cref="Half"/>) vectors keyed by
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
    private readonly ICache<EmbeddingCacheKey, Half[]> _l1Cache;
    private readonly ConcurrentDictionary<EmbeddingCacheKey, InflightEntry> _inflight;
    private readonly string _providerIdentity;
    private readonly ILogger<CachingEmbeddingProvider> _logger;
    private readonly CachingEmbeddingOptions _options;
    private readonly HybridCache? _hybridCache;

    /// <summary>
    /// Cap on the HybridCache's own L1 copy of a vector: the provider's bounded L1 already holds hot
    /// vectors, so a long second in-memory copy only costs memory.
    /// </summary>
    private static readonly TimeSpan HybridLocalExpiration = TimeSpan.FromMinutes(1);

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
        : this(inner, options, logger, hybridCache, sharedState: null)
    {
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

    /// <summary>
    /// Initializes a new instance that shares its L1 cache and in-flight table with other decorator
    /// instances, so a decorator registered with a scoped or transient lifetime keeps one cache.
    /// </summary>
    internal CachingEmbeddingProvider(
        IEmbeddingProvider inner,
        IOptions<CachingEmbeddingOptions> options,
        ILogger<CachingEmbeddingProvider> logger,
        HybridCache? hybridCache,
        SharedState? sharedState)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _inner = inner;
        _options = options.Value;
        _logger = logger;

        ArgumentOutOfRangeException.ThrowIfLessThan(_options.Capacity, MinimumCapacity);

        _providerIdentity = inner.GetType().FullName ?? inner.GetType().Name;
        if (hybridCache is not null && string.IsNullOrEmpty(_options.Model))
        {
            _logger.LogWarning(
                "Embedding L2 cache disabled: set {Option} to identify the model before sharing vectors through HybridCache.",
                nameof(CachingEmbeddingOptions.Model));
            hybridCache = null;
        }

        _hybridCache = hybridCache;

        sharedState ??= new SharedState(_options.Capacity);
        _l1Cache = sharedState.L1Cache;
        _inflight = sharedState.Inflight;
        var localExpiration = _options.L2Expiration is { } expiration && expiration < HybridLocalExpiration
            ? expiration
            : HybridLocalExpiration;
        _l2EntryOptions = new HybridCacheEntryOptions
        {
            Expiration = _options.L2Expiration,
            LocalCacheExpiration = localExpiration,
        };
    }

    /// <inheritdoc />
    public int Dimensions => _inner.Dimensions;

    /// <inheritdoc />
    public Task<float[]> EmbedAsync(string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);

        EmbeddingInput.ThrowIfTooLong(text);
        cancellationToken.ThrowIfCancellationRequested();

        var normalizedText = NormalizeInput(text);
        var key = ComputeKey(normalizedText);

        return _l1Cache.TryGet(key, out var cached)
            ? Task.FromResult(ConvertToSingle(cached))
            : EmbedMissAsync(key, normalizedText, cancellationToken);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<float[]>> EmbedBatchAsync(
        IReadOnlyList<string> texts,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(texts);

        int count = texts.Count;
        for (var i = 0; i < count; i++)
        {
            EmbeddingInput.ThrowIfTooLong(texts[i], nameof(texts));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (count == 0)
        {
            return Task.FromResult<IReadOnlyList<float[]>>(Array.Empty<float[]>());
        }

        var results = new float[count][];
        for (var i = 0; i < count; i++)
        {
            var normalizedText = NormalizeInput(texts[i]);
            var key = ComputeKey(normalizedText);
            if (_l1Cache.TryGet(key, out var cached))
            {
                results[i] = ConvertToSingle(cached);
                continue;
            }

            return EmbedBatchMissAsync(texts, results, i, key, normalizedText, cancellationToken);
        }

        return Task.FromResult<IReadOnlyList<float[]>>(results);
    }

    private async Task<float[]> EmbedMissAsync(
        EmbeddingCacheKey key,
        string normalizedText,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            if (_l1Cache.TryGet(key, out var cached))
            {
                return ConvertToSingle(cached);
            }

            if (TryStartSingleFlight(key, cancellationToken.CanBeCanceled, out var newEntry))
            {
                _ = RunSingleInflightAsync(key, normalizedText, newEntry);
                return await AwaitSingleWaiterAsync(key, newEntry, cancellationToken);
            }

            if (!_inflight.TryGetValue(key, out var existingEntry) || !existingEntry.TryAcquireWaiter())
            {
                continue;
            }

            return await AwaitSingleWaiterAsync(key, existingEntry, cancellationToken);
        }
    }

    private async Task<IReadOnlyList<float[]>> EmbedBatchMissAsync(
        IReadOnlyList<string> texts,
        float[][] results,
        int firstMissIndex,
        EmbeddingCacheKey firstKey,
        string firstNormalizedText,
        CancellationToken cancellationToken)
    {
        int remaining = texts.Count - firstMissIndex;
        var batchEntries = new Dictionary<EmbeddingCacheKey, InflightEntry>(remaining);
        var waitSlots = new List<(int Index, InflightEntry Entry)>(remaining);
        List<OwnedBatchMiss>? ownedMisses = null;

        AcquireOrPopulateBatchSlot(
            firstMissIndex,
            firstKey,
            firstNormalizedText,
            results,
            batchEntries,
            waitSlots,
            ref ownedMisses);

        for (var i = firstMissIndex + 1; i < texts.Count; i++)
        {
            var normalizedText = NormalizeInput(texts[i]);
            var key = ComputeKey(normalizedText);
            if (_l1Cache.TryGet(key, out var cached))
            {
                results[i] = ConvertToSingle(cached);
                continue;
            }

            AcquireOrPopulateBatchSlot(i, key, normalizedText, results, batchEntries, waitSlots, ref ownedMisses);
        }

        if (waitSlots.Count == 0)
        {
            return results;
        }

        int ownedCount = ownedMisses?.Count ?? 0;
        bool hasForeignFlights = batchEntries.Count != ownedCount;
        if (ownedMisses is { Count: > 0 })
        {
            _ = RunBatchInflightAsync(ownedMisses, cancellationToken.CanBeCanceled || hasForeignFlights);
        }

        try
        {
            await AwaitBatchEntriesAsync(batchEntries, hasForeignFlights, cancellationToken);
            for (var i = 0; i < waitSlots.Count; i++)
            {
                var (index, entry) = waitSlots[i];
                var vector = await WaitEntryAsync(entry, cancellationToken);
                results[index] = entry.MaterializeForCaller(vector);
            }
        }
        catch (Exception)
        {
            foreach (var (key, entry) in batchEntries)
            {
                ReleaseWaiterAndDetach(key, entry);
            }

            throw;
        }

        return results;
    }

    private void AcquireOrPopulateBatchSlot(
        int slotIndex,
        EmbeddingCacheKey key,
        string normalizedText,
        float[][] results,
        Dictionary<EmbeddingCacheKey, InflightEntry> batchEntries,
        List<(int Index, InflightEntry Entry)> waitSlots,
        ref List<OwnedBatchMiss>? ownedMisses)
    {
        if (batchEntries.TryGetValue(key, out var batchEntry))
        {
            batchEntry.MarkShared();
            waitSlots.Add((slotIndex, batchEntry));
            return;
        }

        if (!TryAcquireBatchEntry(key, normalizedText, ref ownedMisses, out var resolved, out var cachedFromRace))
        {
            results[slotIndex] = ConvertToSingle(cachedFromRace);
            return;
        }

        batchEntries[key] = resolved;
        waitSlots.Add((slotIndex, resolved));
    }

    private static Task AwaitBatchEntriesAsync(
        Dictionary<EmbeddingCacheKey, InflightEntry> entries,
        bool hasForeignFlights,
        CancellationToken cancellationToken)
    {
        if (entries.Count == 1)
        {
            foreach (var single in entries.Values)
            {
                return WaitEntryAsync(single, cancellationToken);
            }
        }

        var tasks = new Task<float[]>[entries.Count];
        var n = 0;
        foreach (var entry in entries.Values)
        {
            tasks[n++] = entry.Completion.Task;
        }

        if (!hasForeignFlights)
        {
            var all = Task.WhenAll(tasks);
            return all.IsCompleted || !cancellationToken.CanBeCanceled
                ? all
                : all.WaitAsync(cancellationToken);
        }

        return WhenAllOrFirstFailureSlowAsync(tasks, cancellationToken);
    }

    /// <summary>
    /// Waits for every slot when mixed with pre-existing flights, surfacing the first faulted or
    /// cancelled slot immediately instead of waiting behind earlier, slower slots.
    /// </summary>
    private static async Task WhenAllOrFirstFailureSlowAsync(
        Task<float[]>[] tasks,
        CancellationToken cancellationToken)
    {
        await foreach (var completed in Task.WhenEach(tasks).WithCancellation(cancellationToken))
        {
            await completed;
        }
    }

    private static Task<float[]> WaitEntryAsync(InflightEntry entry, CancellationToken cancellationToken)
    {
        var task = entry.Completion.Task;
        return task.IsCompleted || !cancellationToken.CanBeCanceled
            ? task
            : task.WaitAsync(cancellationToken);
    }

    private static float[] CopyVector(float[] source) =>
        source.Length == 0 ? [] : (float[])source.Clone();

    /// <summary>
    /// Converts to FP16 when the vector survives the conversion: a nonzero vector must not become
    /// all zeros (losing its direction) and finite components must stay finite.
    /// </summary>
    internal static bool TryConvertToHalf(float[] source, out Half[] destination)
    {
        destination = ConvertToHalf(source);
        if (source.Length == 0 || AllFiniteAndNonZero(destination))
        {
            return true;
        }

        return ValidateHalfConversionFallback(source, destination);
    }

    private static bool AllFiniteAndNonZero(Half[] converted)
    {
        var bits = MemoryMarshal.Cast<Half, ushort>(converted.AsSpan());
        ushort anyMagnitude = 0;
        for (var i = 0; i < bits.Length; i++)
        {
            ushort magnitude = (ushort)(bits[i] & 0x7FFFu);
            if (magnitude >= 0x7C00u)
            {
                return false;
            }

            anyMagnitude |= magnitude;
        }

        return anyMagnitude != 0;
    }

    private static bool ValidateHalfConversionFallback(float[] source, Half[] destination)
    {
        var sourceNonZero = false;
        var destinationNonZero = false;
        for (var i = 0; i < source.Length; i++)
        {
            var original = source[i];
            var converted = destination[i];
            if (float.IsFinite(original) && !Half.IsFinite(converted))
            {
                return false;
            }

            sourceNonZero |= original != 0f;
            destinationNonZero |= converted != Half.Zero;
        }

        return !sourceNonZero || destinationNonZero;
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

    private bool TryStartSingleFlight(EmbeddingCacheKey key, bool canCancel, out InflightEntry entry)
    {
        using var candidate = ResourceAcquisition.Own(new InflightEntry(canCancel));
        if (!_inflight.TryAdd(key, candidate.Value))
        {
            entry = null!;
            return false;
        }

        entry = candidate.Transfer();
        return true;
    }

    private bool TryStartBatchFlight(EmbeddingCacheKey key, out InflightEntry entry)
    {
        using var candidate = ResourceAcquisition.Own(new InflightEntry(allocateOwnCts: false));
        if (!_inflight.TryAdd(key, candidate.Value))
        {
            entry = null!;
            return false;
        }

        entry = candidate.Transfer();
        return true;
    }

    private bool TryAcquireBatchEntry(
        EmbeddingCacheKey key,
        string normalizedText,
        ref List<OwnedBatchMiss>? ownedMisses,
        out InflightEntry entry,
        out Half[] cachedFromRace)
    {
        while (true)
        {
            if (_l1Cache.TryGet(key, out var cached))
            {
                entry = null!;
                cachedFromRace = cached;
                return false;
            }

            if (TryStartBatchFlight(key, out var newEntry))
            {
                ownedMisses ??= new List<OwnedBatchMiss>();
                ownedMisses.Add(new OwnedBatchMiss(key, normalizedText, newEntry));
                entry = newEntry;
                cachedFromRace = [];
                return true;
            }

            if (!_inflight.TryGetValue(key, out var existingEntry) || !existingEntry.TryAcquireWaiter())
            {
                continue;
            }

            entry = existingEntry;
            cachedFromRace = [];
            return true;
        }
    }

    private async Task<float[]> AwaitSingleWaiterAsync(
        EmbeddingCacheKey key,
        InflightEntry entry,
        CancellationToken cancellationToken)
    {
        try
        {
            var vector = await WaitEntryAsync(entry, cancellationToken);
            return entry.MaterializeForCaller(vector);
        }
        catch (Exception)
        {
            ReleaseWaiterAndDetach(key, entry);
            throw;
        }
    }

    /// <summary>
    /// Releases one waiter. The last waiter detaches the exact flight from the table before the
    /// upstream work is cancelled, so cancellation callbacks never observe a closed flight that is
    /// still registered.
    /// </summary>
    private void ReleaseWaiterAndDetach(EmbeddingCacheKey key, InflightEntry entry)
    {
        if (!entry.ReleaseWaiter())
        {
            return;
        }

        Detach(key, entry);
        entry.CancelUpstream();
    }

    private void Detach(EmbeddingCacheKey key, InflightEntry entry) =>
        _inflight.TryRemove(new KeyValuePair<EmbeddingCacheKey, InflightEntry>(key, entry));

    private async Task RunSingleInflightAsync(
        EmbeddingCacheKey key,
        string normalizedText,
        InflightEntry entry)
    {
        using var inflightScope = new SingleInflightScope(this, key, entry);
        try
        {
            var vector = await FetchThroughL2OrInnerAsync(key, normalizedText, entry.Token);
            Detach(key, entry);
            entry.Completion.TrySetResult(vector);
        }
        catch (Exception ex)
        {
            Detach(key, entry);
            var failure = DeadlineScope.ProviderTimeout(ex, entry.Token) ?? ex;
            if (failure is OperationCanceledException canceled)
            {
                entry.Completion.TrySetCanceled(canceled.CancellationToken);
                return;
            }

            _logger.LogDebug(failure, "Embedding request failed for cache key {CacheKey}.", key);
            entry.Completion.TrySetException(failure);
            _ = entry.Completion.Task.Exception;
        }
    }

    private async Task RunBatchInflightAsync(List<OwnedBatchMiss> ownedMisses, bool canCancel)
    {
        using var batchScope = new BatchInflightScope(this, ownedMisses, canCancel);
        var batchToken = batchScope.Token;
        try
        {
            if (_hybridCache is not { } hybridCache)
            {
                await ExecuteBatchWithoutL2Async(ownedMisses, batchToken);
            }
            else
            {
                await ExecuteBatchWithL2Async(hybridCache, ownedMisses, batchToken);
            }
        }
        catch (Exception ex)
        {
            var failure = DeadlineScope.ProviderTimeout(ex, batchToken) ?? ex;
            if (failure is OperationCanceledException canceled)
            {
                CancelOwnedMisses(ownedMisses, canceled.CancellationToken);
                return;
            }

            _logger.LogDebug(failure, "Batch embedding request failed for {Count} cache misses.", ownedMisses.Count);
            FaultOwnedMisses(ownedMisses, failure);
        }
    }

    private async Task ExecuteBatchWithoutL2Async(List<OwnedBatchMiss> ownedMisses, CancellationToken batchToken)
    {
        var texts = ExtractNormalizedTexts(ownedMisses);
        var resolved = await FetchValidatedBatchFromInnerAsync(texts, ownedMisses.Count, batchToken);
        for (var i = 0; i < ownedMisses.Count; i++)
        {
            var miss = ownedMisses[i];
            var vector = CacheLocally(miss.Key, resolved[i]);
            Detach(miss.Key, miss.Entry);
            miss.Entry.Completion.TrySetResult(vector);
        }
    }

    private async Task ExecuteBatchWithL2Async(
        HybridCache hybridCache,
        List<OwnedBatchMiss> ownedMisses,
        CancellationToken batchToken)
    {
        var unresolved = await ProbeL2ForBatchAsync(ownedMisses, batchToken);
        if (unresolved.Count == 0)
        {
            return;
        }

        var texts = ExtractNormalizedTexts(unresolved);
        var vectors = await FetchValidatedBatchFromInnerAsync(texts, unresolved.Count, batchToken);
        for (var i = 0; i < unresolved.Count; i++)
        {
            await StoreAndCompleteBatchMissAsync(hybridCache, unresolved[i], vectors[i], batchToken);
        }
    }

    private async Task<List<OwnedBatchMiss>> ProbeL2ForBatchAsync(
        List<OwnedBatchMiss> ownedMisses,
        CancellationToken batchToken)
    {
        var unresolved = new List<OwnedBatchMiss>();
        for (var i = 0; i < ownedMisses.Count; i++)
        {
            var miss = ownedMisses[i];
            var l2Bytes = await TryGetFromL2Async(miss.Key, batchToken);
            if (l2Bytes is null || l2Bytes.Length != Dimensions * 2)
            {
                unresolved.Add(miss);
                continue;
            }

            var halfVector = ConvertFromHalfBytes(l2Bytes.Span);
            _l1Cache.AddOrUpdate(miss.Key, halfVector);
            Detach(miss.Key, miss.Entry);
            miss.Entry.Completion.TrySetResult(ConvertToSingle(halfVector));
        }

        return unresolved;
    }

    private async Task StoreAndCompleteBatchMissAsync(
        HybridCache hybridCache,
        OwnedBatchMiss miss,
        float[] floatVector,
        CancellationToken batchToken)
    {
        if (TryConvertToHalf(floatVector, out var halfVector))
        {
            _l1Cache.AddOrUpdate(miss.Key, halfVector);
            await hybridCache.SetAsync(
                FormatL2Key(miss.Key),
                ImmutableCacheBytes.FromDetached(ConvertToHalfBytes(halfVector)),
                _l2EntryOptions,
                cancellationToken: batchToken);
            floatVector = ConvertToSingle(halfVector);
        }

        Detach(miss.Key, miss.Entry);
        miss.Entry.Completion.TrySetResult(floatVector);
    }

    private static string[] ExtractNormalizedTexts(List<OwnedBatchMiss> misses)
    {
        var texts = new string[misses.Count];
        for (var i = 0; i < misses.Count; i++)
        {
            texts[i] = misses[i].NormalizedText;
        }

        return texts;
    }

    private async Task<float[][]> FetchValidatedBatchFromInnerAsync(
        string[] texts,
        int expectedCount,
        CancellationToken batchToken)
    {
        var vectors = await _inner.EmbedBatchAsync(texts, batchToken);
        if (vectors is null || vectors.Count != expectedCount)
        {
            throw new InvalidOperationException(
                $"Underlying embedding provider returned {vectors?.Count ?? 0} embeddings for {expectedCount} requested texts.");
        }

        var resolved = new float[expectedCount][];
        for (var i = 0; i < expectedCount; i++)
        {
            var floatVector = vectors[i]
                ?? throw new InvalidOperationException($"Underlying embedding provider returned a null vector at index {i}.");
            ThrowIfWrongDimensions(floatVector);
            resolved[i] = floatVector;
        }

        return resolved;
    }

    private void CancelOwnedMisses(List<OwnedBatchMiss> ownedMisses, CancellationToken cancellationToken)
    {
        for (var i = 0; i < ownedMisses.Count; i++)
        {
            Detach(ownedMisses[i].Key, ownedMisses[i].Entry);
        }

        for (var i = 0; i < ownedMisses.Count; i++)
        {
            ownedMisses[i].Entry.Completion.TrySetCanceled(cancellationToken);
        }
    }

    private void FaultOwnedMisses(List<OwnedBatchMiss> ownedMisses, Exception ex)
    {
        for (var i = 0; i < ownedMisses.Count; i++)
        {
            Detach(ownedMisses[i].Key, ownedMisses[i].Entry);
        }

        for (var i = 0; i < ownedMisses.Count; i++)
        {
            var entry = ownedMisses[i].Entry;
            entry.Completion.TrySetException(ex);
            _ = entry.Completion.Task.Exception;
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct SingleInflightScope(
        CachingEmbeddingProvider owner,
        EmbeddingCacheKey key,
        InflightEntry entry) : IDisposable
    {
        public void Dispose()
        {
            owner.Detach(key, entry);
            entry.Dispose();
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct BatchInflightScope : IDisposable
    {
        private readonly CachingEmbeddingProvider owner;
        private readonly List<OwnedBatchMiss> ownedMisses;
        private readonly BatchCancellationHub? batchHub;

        public BatchInflightScope(
            CachingEmbeddingProvider owner,
            List<OwnedBatchMiss> ownedMisses,
            bool canCancel)
        {
            this.owner = owner;
            this.ownedMisses = ownedMisses;
            if (!canCancel)
            {
                this.Token = CancellationToken.None;
                return;
            }

            this.batchHub = new BatchCancellationHub(ownedMisses.Count);
            this.Token = this.batchHub.Token;
            for (var i = 0; i < ownedMisses.Count; i++)
            {
                ownedMisses[i].Entry.AttachBatchHub(this.batchHub);
            }
        }

        public CancellationToken Token { get; }

        public void Dispose()
        {
            this.batchHub?.Dispose();
            for (var i = 0; i < this.ownedMisses.Count; i++)
            {
                var miss = this.ownedMisses[i];
                this.owner.Detach(miss.Key, miss.Entry);
                miss.Entry.Dispose();
            }
        }
    }

    private async Task<float[]> FetchThroughL2OrInnerAsync(
        EmbeddingCacheKey key,
        string normalizedText,
        CancellationToken cancellationToken)
    {
        if (_hybridCache is null)
        {
            var floatVector = await _inner.EmbedAsync(normalizedText, cancellationToken)
                ?? throw new InvalidOperationException("Underlying embedding provider returned a null vector.");
            ThrowIfWrongDimensions(floatVector);
            return CacheLocally(key, floatVector);
        }

        var l2Key = FormatL2Key(key);
        ImmutableCacheBytes bytes;
        try
        {
            bytes = await _hybridCache.GetOrCreateAsync(
                l2Key,
                (Provider: this, Text: normalizedText),
                static async (state, token) =>
                {
                    var floatVector = await state.Provider._inner.EmbedAsync(state.Text, token)
                        ?? throw new InvalidOperationException("Underlying embedding provider returned a null vector.");
                    state.Provider.ThrowIfWrongDimensions(floatVector);
                    if (!TryConvertToHalf(floatVector, out var halfVector))
                    {
                        throw new UncacheableVectorException(floatVector);
                    }

                    return ImmutableCacheBytes.FromDetached(ConvertToHalfBytes(halfVector));
                },
                _l2EntryOptions,
                cancellationToken: cancellationToken);
        }
        catch (UncacheableVectorException uncacheable)
        {
            return uncacheable.Vector;
        }

        if (bytes.Length != Dimensions * 2)
        {
            throw new InvalidOperationException(
                $"Cached embedding has {bytes.Length / 2} dimensions; expected {Dimensions}.");
        }

        var cachedHalf = ConvertFromHalfBytes(bytes.Span);
        _l1Cache.AddOrUpdate(key, cachedHalf);
        return ConvertToSingle(cachedHalf);
    }

    /// <summary>
    /// Stores the vector in L1 as FP16 when FP16 can represent it and returns the vector callers
    /// receive; a vector FP16 cannot represent is returned unchanged and not cached.
    /// </summary>
    private float[] CacheLocally(EmbeddingCacheKey key, float[] floatVector)
    {
        if (!TryConvertToHalf(floatVector, out var halfVector))
        {
            return floatVector;
        }

        _l1Cache.AddOrUpdate(key, halfVector);
        return ConvertToSingle(halfVector);
    }

    private void ThrowIfWrongDimensions(float[] vector)
    {
        if (vector.Length != Dimensions)
        {
            throw new InvalidOperationException(
                $"Underlying embedding provider returned {vector.Length} dimensions; expected {Dimensions}.");
        }
    }

    private async ValueTask<ImmutableCacheBytes?> TryGetFromL2Async(EmbeddingCacheKey key, CancellationToken cancellationToken)
    {
        if (_hybridCache is null)
        {
            return null;
        }

        return await _hybridCache.GetOrCreateAsync<ImmutableCacheBytes?>(
            FormatL2Key(key),
            static _ => ValueTask.FromResult<ImmutableCacheBytes?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);
    }

    private EmbeddingCacheKey ComputeKey(string normalizedText)
    {
        var model = _options.Model ?? string.Empty;
        var maxBytes = Encoding.UTF8.GetMaxByteCount(_providerIdentity.Length)
            + 1
            + Encoding.UTF8.GetMaxByteCount(model.Length)
            + 1
            + sizeof(int)
            + 1
            + Encoding.UTF8.GetMaxByteCount(normalizedText.Length);

        Span<byte> scratch = stackalloc byte[StackAllocHashBufferThreshold];
        using var lease = ValueByteBuffer.Acquire(scratch, maxBytes);
        Span<byte> buffer = lease.RawSpan;

        var offset = Encoding.UTF8.GetBytes(_providerIdentity, buffer);
        buffer[offset++] = 0;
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

    private static string NormalizeInput(string text)
    {
        try
        {
            if (text.IsNormalized(NormalizationForm.FormC))
            {
                return text;
            }

            var normalized = text.Normalize(NormalizationForm.FormC);
            return normalized.Length <= EmbeddingInput.MaxCharacters ? normalized : text;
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

    private static Half[] ConvertFromHalfBytes(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length == 0)
        {
            return [];
        }

        var count = bytes.Length / 2;
        var destination = new Half[count];
        if (BitConverter.IsLittleEndian)
        {
            MemoryMarshal.Cast<byte, Half>(bytes[..(count * 2)]).CopyTo(destination);
        }
        else
        {
            for (var i = 0; i < count; i++)
            {
                destination[i] = BinaryPrimitives.ReadHalfLittleEndian(bytes.Slice(i * 2, 2));
            }
        }

        return destination;
    }

    internal readonly record struct EmbeddingCacheKey(ulong High, ulong Low)
    {
        public override int GetHashCode() =>
            unchecked((int)(High ^ (High >> 32) ^ Low ^ (Low >> 32)));
    }

    /// <summary>
    /// The L1 cache and in-flight table, shareable between decorator instances.
    /// </summary>
    internal sealed class SharedState(int capacity)
    {
        public ICache<EmbeddingCacheKey, Half[]> L1Cache { get; } =
            BoundedCache.Lfu<EmbeddingCacheKey, Half[]>(capacity, maintenance: CacheMaintenance.ThreadPool);

        public ConcurrentDictionary<EmbeddingCacheKey, InflightEntry> Inflight { get; } = new();
    }

    private sealed class UncacheableVectorException(float[] vector) : Exception
    {
        public float[] Vector { get; } = vector;
    }

    private readonly record struct OwnedBatchMiss(
        EmbeddingCacheKey Key,
        string NormalizedText,
        InflightEntry Entry);

    internal sealed class BatchCancellationHub(int liveEntries) : IDisposable
    {
        private readonly Lock _gate = new();
        private readonly CancellationTokenSource _cts = new();
        private int _liveEntries = liveEntries;
        private bool _disposed;

        public CancellationToken Token => _cts.Token;

        public void NotifyEntryAbandoned()
        {
            if (Interlocked.Decrement(ref _liveEntries) != 0)
            {
                return;
            }

            lock (_gate)
            {
                if (!_disposed)
                {
                    _cts.Cancel();
                }
            }
        }

        public void Dispose()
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

    internal sealed class InflightEntry(bool allocateOwnCts) : IDisposable
    {
        private const int ClaimUnclaimedSole = 0;
        private const int ClaimSoleOwner = 1;
        private const int ClaimSharedCopy = 2;

        private readonly Lock? _gate = allocateOwnCts ? new Lock() : null;
        private readonly CancellationTokenSource? _cts = allocateOwnCts ? new CancellationTokenSource() : null;
        private BatchCancellationHub? _batchHub;
        private int _waiters = 1;
        private int _claimState;
        private int _abandoned;
        private bool _disposed;

        public TaskCompletionSource<float[]> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public CancellationToken Token => _cts?.Token ?? CancellationToken.None;

        public void MarkShared() =>
            Interlocked.CompareExchange(ref _claimState, ClaimSharedCopy, ClaimUnclaimedSole);

        public float[] MaterializeForCaller(float[] vector) =>
            Interlocked.CompareExchange(ref _claimState, ClaimSoleOwner, ClaimUnclaimedSole) == ClaimUnclaimedSole
                ? vector
                : CopyVector(vector);

        public void AttachBatchHub(BatchCancellationHub hub)
        {
            Volatile.Write(ref _batchHub, hub);
            if (Volatile.Read(ref _abandoned) == 1)
            {
                hub.NotifyEntryAbandoned();
            }
        }

        public bool TryAcquireWaiter()
        {
            while (true)
            {
                var current = Volatile.Read(ref _waiters);
                if (current <= 0 || !this.TryTransitionToShared())
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _waiters, current + 1, current) != current)
                {
                    continue;
                }

                return true;
            }
        }

        private bool TryTransitionToShared()
        {
            var state = Volatile.Read(ref _claimState);
            if (state == ClaimSoleOwner)
            {
                return false;
            }

            if (state == ClaimSharedCopy)
            {
                return true;
            }

            return Interlocked.CompareExchange(ref _claimState, ClaimSharedCopy, ClaimUnclaimedSole) != ClaimSoleOwner;
        }

        /// <summary>Releases one waiter and reports whether it was the last one.</summary>
        public bool ReleaseWaiter() => Interlocked.Decrement(ref _waiters) == 0;

        /// <summary>Cancels the upstream work; call after the flight has been detached.</summary>
        public void CancelUpstream()
        {
            if (_cts is not null && _gate is not null)
            {
                this.CancelOwnedCts(_gate, _cts);
                return;
            }

            if (Interlocked.Exchange(ref _abandoned, 1) == 0)
            {
                Volatile.Read(ref _batchHub)?.NotifyEntryAbandoned();
            }
        }

        private void CancelOwnedCts(Lock gate, CancellationTokenSource cts)
        {
            lock (gate)
            {
                if (_disposed)
                {
                    return;
                }

                cts.Cancel();
            }
        }

        public void Dispose()
        {
            if (_cts is null || _gate is null)
            {
                return;
            }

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
