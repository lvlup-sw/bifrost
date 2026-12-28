using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Numerics.Tensors;
using System.Runtime.InteropServices;
using System.Text;
using Bifrost.Buffers;
using Bifrost.Conventions;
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
    public async Task<float[]> EmbedAsync(string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);

        EmbeddingInput.ThrowIfTooLong(text);
        cancellationToken.ThrowIfCancellationRequested();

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
                return await AwaitSingleWaiterAsync(key, newEntry, cancellationToken);
            }

            if (_inflight.TryGetValue(key, out var existingEntry) && existingEntry.TryAcquireWaiter())
            {
                return await AwaitSingleWaiterAsync(key, existingEntry, cancellationToken);
            }
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<float[]>> EmbedBatchAsync(
        IReadOnlyList<string> texts,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(texts);

        for (var i = 0; i < texts.Count; i++)
        {
            EmbeddingInput.ThrowIfTooLong(texts[i], nameof(texts));
        }

        cancellationToken.ThrowIfCancellationRequested();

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
            if (cachedFromRace is not null || resolved is null)
            {
                results[i] = ConvertToSingle(cachedFromRace ?? []);
                continue;
            }

            batchEntries[key] = resolved;
            waitSlots.Add((i, resolved));
        }

        if (waitSlots is null || waitSlots.Count == 0 || batchEntries is null)
        {
            return results;
        }

        if (ownedMisses is { Count: > 0 })
        {
            _ = RunBatchInflightAsync(ownedMisses);
        }

        try
        {
            await WhenAllOrFirstFailureAsync(batchEntries, cancellationToken);
            for (var i = 0; i < waitSlots.Count; i++)
            {
                var (index, entry) = waitSlots[i];
                results[index] = CopyVector(await entry.Completion.Task.WaitAsync(cancellationToken));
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

    /// <summary>
    /// Waits for every slot, but surfaces the first faulted or cancelled slot as soon as it
    /// completes instead of waiting behind earlier, slower slots.
    /// </summary>
    private static async Task WhenAllOrFirstFailureAsync(
        Dictionary<EmbeddingCacheKey, InflightEntry> entries,
        CancellationToken cancellationToken)
    {
        var tasks = new Task<float[]>[entries.Count];
        var n = 0;
        foreach (var entry in entries.Values)
        {
            tasks[n++] = entry.Completion.Task;
        }

        var all = Task.WhenAll(tasks);
        if (all.IsCompleted)
        {
            await all;
            return;
        }

        var firstFailure = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        for (var i = 0; i < tasks.Length; i++)
        {
            _ = tasks[i].ContinueWith(
                PropagateFailure,
                firstFailure,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        var winner = await Task.WhenAny(all, firstFailure.Task).WaitAsync(cancellationToken);
        if (!ReferenceEquals(winner, all))
        {
            await await firstFailure.Task;
        }

        await all;
    }

    private static void PropagateFailure(Task task, object? state)
    {
        if (!task.IsCompletedSuccessfully && state is TaskCompletionSource<Task> tcs)
        {
            tcs.TrySetResult(task);
        }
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
        CancellationToken cancellationToken)
    {
        try
        {
            var vector = await entry.Completion.Task.WaitAsync(cancellationToken);
            return CopyVector(vector);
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
        catch (OperationCanceledException oce)
        {
            Detach(key, entry);
            entry.Completion.TrySetCanceled(oce.CancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Embedding request failed for cache key {CacheKey}.", key);
            Detach(key, entry);
            entry.Completion.TrySetException(ex);
            _ = entry.Completion.Task.Exception;
        }
    }

    private async Task RunBatchInflightAsync(List<OwnedBatchMiss> ownedMisses)
    {
        await using var batchScope = BatchInflightScope.Create(this, ownedMisses);
        try
        {
            if (_hybridCache is not { } hybridCache)
            {
                await ExecuteBatchWithoutL2Async(ownedMisses, batchScope.Token);
            }
            else
            {
                await ExecuteBatchWithL2Async(hybridCache, ownedMisses, batchScope.Token);
            }
        }
        catch (OperationCanceledException oce)
        {
            CancelOwnedMisses(ownedMisses, oce.CancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Batch embedding request failed for {Count} cache misses.", ownedMisses.Count);
            FaultOwnedMisses(ownedMisses, ex);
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

            var halfVector = ConvertFromHalfBytes(l2Bytes);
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
                ConvertToHalfBytes(halfVector),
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
            entry.MarkCompletedAndDispose();
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct BatchInflightScope : IAsyncDisposable
    {
        private readonly CachingEmbeddingProvider owner;
        private readonly List<OwnedBatchMiss> ownedMisses;
        private readonly CancellationTokenSource? cts;
        private readonly CancellationTokenRegistration[]? registrations;

        private BatchInflightScope(
            CachingEmbeddingProvider owner,
            List<OwnedBatchMiss> ownedMisses,
            CancellationTokenSource? cts,
            CancellationTokenRegistration[]? registrations,
            CancellationToken token)
        {
            this.owner = owner;
            this.ownedMisses = ownedMisses;
            this.cts = cts;
            this.registrations = registrations;
            this.Token = token;
        }

        public CancellationToken Token { get; }

        public static BatchInflightScope Create(CachingEmbeddingProvider owner, List<OwnedBatchMiss> ownedMisses)
        {
            if (ownedMisses.Count == 1)
            {
                return new BatchInflightScope(owner, ownedMisses, null, null, ownedMisses[0].Entry.Token);
            }

            var multiEntryCts = new CancellationTokenSource();
            var multiRegistrations = new CancellationTokenRegistration[ownedMisses.Count];
            var callbackState = (ownedMisses, multiEntryCts);
            for (var i = 0; i < ownedMisses.Count; i++)
            {
                multiRegistrations[i] = ownedMisses[i].Entry.Token.Register(OnBatchEntryCanceled, callbackState);
            }

            return new BatchInflightScope(owner, ownedMisses, multiEntryCts, multiRegistrations, multiEntryCts.Token);
        }

        public async ValueTask DisposeAsync()
        {
            if (this.registrations is { } activeRegistrations)
            {
                for (var i = 0; i < activeRegistrations.Length; i++)
                {
                    await activeRegistrations[i].DisposeAsync();
                }
            }

            this.cts?.Dispose();

            for (var i = 0; i < this.ownedMisses.Count; i++)
            {
                var miss = this.ownedMisses[i];
                this.owner.Detach(miss.Key, miss.Entry);
                miss.Entry.MarkCompletedAndDispose();
            }
        }

        private static void OnBatchEntryCanceled(object? state)
        {
            if (state is not (List<OwnedBatchMiss> misses, CancellationTokenSource targetCts))
            {
                return;
            }

            for (var j = 0; j < misses.Count; j++)
            {
                var candidate = misses[j].Entry;
                if (!candidate.Token.IsCancellationRequested && !candidate.Completion.Task.IsCompleted)
                {
                    return;
                }
            }

            CancelQuietly(targetCts);
        }

        [ExpectedTransientException(Reason = "Batch cancellation callback can race with batch scope disposal.")]
        private static void CancelQuietly(CancellationTokenSource targetCts)
        {
            try
            {
                targetCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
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
        byte[] bytes;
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

                    return ConvertToHalfBytes(halfVector);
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

        var cachedHalf = ConvertFromHalfBytes(bytes);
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

    private async ValueTask<byte[]?> TryGetFromL2Async(EmbeddingCacheKey key, CancellationToken cancellationToken)
    {
        if (_hybridCache is null)
        {
            return null;
        }

        return await _hybridCache.GetOrCreateAsync<byte[]?>(
            FormatL2Key(key),
            static _ => ValueTask.FromResult<byte[]?>(null),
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

    /// <summary>
    /// The L1 cache and in-flight table, shareable between decorator instances.
    /// </summary>
    internal sealed class SharedState(int capacity)
    {
        public ConcurrentLfu<EmbeddingCacheKey, Half[]> L1Cache { get; } = new(capacity);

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

    internal sealed class InflightEntry
    {
        private readonly Lock _gate = new();
        private readonly CancellationTokenSource _cts = new();
        private int _waiters = 1;
        private bool _disposed;

        public TaskCompletionSource<float[]> Completion { get; } =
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

        /// <summary>Releases one waiter and reports whether it was the last one.</summary>
        public bool ReleaseWaiter() => Interlocked.Decrement(ref _waiters) == 0;

        /// <summary>Cancels the upstream work; call after the flight has been detached.</summary>
        public void CancelUpstream()
        {
            lock (_gate)
            {
                if (!_disposed)
                {
                    _cts.Cancel();
                }
            }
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
