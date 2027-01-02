using System.Net;
using System.Numerics.Tensors;
using System.Text.Json;
using BitFaster.Caching.Scheduler;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Bifrost.Ontology.Embeddings.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public class CachingEmbeddingProviderTests
{
    [Test]
    public async Task SharedEmbeddingCacheUsesThreadPoolMaintenance()
    {
        var state = new CachingEmbeddingProvider.SharedState(16);
        var cache = state.L1Cache;
        await Assert.That(cache.GetType().GetProperty("Scheduler")?.GetValue(cache)).IsTypeOf<ThreadPoolScheduler>();
    }

    [Test]
    public async Task EmbedAsync_CacheHit_InvokesInnerOnceAndIsolatesReturnedArray()
    {
        var inner = Substitute.For<IEmbeddingProvider>();
        inner.Dimensions.Returns(4);
        inner.EmbedAsync("hello world", Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new[] { 0.25f, -0.5f, 0.75f, 0.125f }));

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "test-model" });

        var first = await sut.EmbedAsync("hello world");
        first[0] = 999f;
        var second = await sut.EmbedAsync("hello world");

        await inner.Received(1).EmbedAsync("hello world", Arg.Any<CancellationToken>());
        await Assert.That(second[0]).IsEqualTo(0.25f);
        await Assert.That(first).IsNotSameReferenceAs(second);
    }

    [Test]
    public async Task AProviderTimeoutFaultsSingleAndBatchRequestsWithoutPoisoningTheCache()
    {
        int singles = 0;
        var provider = new DelegateEmbeddingProvider(
            1,
            (_, _) => Interlocked.Increment(ref singles) == 1
                ? Task.FromException<float[]>(ProviderTimeout())
                : Task.FromResult(new[] { 0.5f }),
            static (_, _) => Task.FromException<IReadOnlyList<float[]>>(ProviderTimeout()));
        var cache = new CachingEmbeddingProvider(provider);
        await Assert.That(() => cache.EmbedAsync("first")).Throws<TimeoutException>();
        await Assert.That(() => cache.EmbedBatchAsync(["first", "second"])).Throws<TimeoutException>();
        await Assert.That(await cache.EmbedAsync("first")).IsEquivalentTo(new[] { 0.5f });
        await Assert.That(await cache.EmbedAsync("second")).IsEquivalentTo(new[] { 0.5f });
        await Assert.That(singles).IsEqualTo(3);

        static TaskCanceledException ProviderTimeout() =>
            new("HTTP operation timed out.", new TimeoutException("Provider deadline."), new CancellationToken(canceled: true));
    }

    [Test]
    public async Task EmbedAsync_UnicodeNfcEquivalentInputs_ShareCacheEntry()
    {
        var inner = Substitute.For<IEmbeddingProvider>();
        inner.Dimensions.Returns(3);
        inner.EmbedAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new[] { 0.5f, 0.5f, 0.5f }));

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m1" });

        var decomposed = "caf\u0065\u0301";
        var precomposed = "caf\u00e9";

        var v1 = await sut.EmbedAsync(decomposed);
        var v2 = await sut.EmbedAsync(precomposed);

        await inner.Received(1).EmbedAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
        await Assert.That(v2).IsEquivalentTo(v1);
    }

    [Test]
    public async Task EmbedAsync_DistinctModels_DoNotCollide()
    {
        var innerA = Substitute.For<IEmbeddingProvider>();
        innerA.Dimensions.Returns(2);
        innerA.EmbedAsync("same text", Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new[] { 1.0f, 0.0f }));

        var innerB = Substitute.For<IEmbeddingProvider>();
        innerB.Dimensions.Returns(2);
        innerB.EmbedAsync("same text", Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new[] { 0.0f, 1.0f }));

        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var providerA = new CachingEmbeddingProvider(innerA, new CachingEmbeddingOptions { Model = "model-a" }, hybridCache);
        var providerB = new CachingEmbeddingProvider(innerB, new CachingEmbeddingOptions { Model = "model-b" }, hybridCache);

        var vecA = await providerA.EmbedAsync("same text");
        var vecB = await providerB.EmbedAsync("same text");

        await Assert.That(vecA[0]).IsEqualTo(1.0f);
        await Assert.That(vecB[1]).IsEqualTo(1.0f);
    }

    [Test]
    public async Task EmbedAsync_LongText_UsesPooledHashBufferAndCaches()
    {
        var longText = new string('x', 3500);
        var inner = Substitute.For<IEmbeddingProvider>();
        inner.Dimensions.Returns(2);
        inner.EmbedAsync(longText, Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new[] { 0.6f, 0.8f }));

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 8, Model = "m" });

        var first = await sut.EmbedAsync(longText);
        var second = await sut.EmbedAsync(longText);

        await inner.Received(1).EmbedAsync(longText, Arg.Any<CancellationToken>());
        await Assert.That(second).IsEquivalentTo(first);
    }

    [Test]
    public async Task EmbedAsync_ConcurrentStampede_CoalescesToSingleUpstreamCall()
    {
        using var gate = new SemaphoreSlim(0, 1);
        var upstreamCalls = 0;

        var inner = new DelegateEmbeddingProvider(
            dimensions: 4,
            embedAsync: async (_, ct) =>
            {
                Interlocked.Increment(ref upstreamCalls);
                await gate.WaitAsync(ct);
                return [0.1f, 0.2f, 0.3f, 0.4f];
            });

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 64, Model = "m" });

        const int callerCount = 64;
        var tasks = Enumerable.Range(0, callerCount)
            .Select(_ => sut.EmbedAsync("stampede-key"))
            .ToArray();

        await Task.Delay(30);
        await Assert.That(Volatile.Read(ref upstreamCalls)).IsEqualTo(1);

        gate.Release();
        var results = await Task.WhenAll(tasks);

        await Assert.That(Volatile.Read(ref upstreamCalls)).IsEqualTo(1);
        for (var i = 0; i < callerCount; i++)
        {
            await Assert.That(results[i].Length).IsEqualTo(4);
            await Assert.That((double)results[i][0]).IsEqualTo(0.1).Within(0.002);
        }
    }

    [Test]
    public async Task EmbedAsync_FaultedUpstream_EvictsInflightSoRetrySucceeds()
    {
        var attempts = 0;
        var inner = new DelegateEmbeddingProvider(
            dimensions: 3,
            embedAsync: (_, _) =>
            {
                var attempt = Interlocked.Increment(ref attempts);
                if (attempt == 1)
                {
                    return Task.FromException<float[]>(new HttpRequestException("Upstream 503"));
                }

                return Task.FromResult(new[] { 0.5f, 0.5f, 0.5f });
            });

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });

        await Assert.That(async () => await sut.EmbedAsync("retry-me")).Throws<HttpRequestException>();

        var recovered = await sut.EmbedAsync("retry-me");
        var cached = await sut.EmbedAsync("retry-me");

        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(recovered).IsEquivalentTo(new[] { 0.5f, 0.5f, 0.5f });
        await Assert.That(cached).IsEquivalentTo(recovered);
    }

    [Test]
    public async Task EmbedAsync_OneOfTwoWaitersCancels_UpstreamContinuesForRemainingWaiter()
    {
        using var gate = new SemaphoreSlim(0, 1);
        var upstreamCalls = 0;
        var upstreamCancelled = false;

        var inner = new DelegateEmbeddingProvider(
            dimensions: 2,
            embedAsync: async (_, ct) =>
            {
                Interlocked.Increment(ref upstreamCalls);
                await using var reg = ct.Register(() => upstreamCancelled = true);
                await gate.WaitAsync(ct);
                return [0.25f, 0.75f];
            });

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });

        using var cts1 = new CancellationTokenSource();
        using var cts2 = new CancellationTokenSource();

        var task1 = sut.EmbedAsync("shared-key", cts1.Token);
        var task2 = sut.EmbedAsync("shared-key", cts2.Token);

        await Task.Delay(20);
        await cts1.CancelAsync();

        OperationCanceledException? cancelled1 = null;
        try
        {
            await task1;
        }
        catch (OperationCanceledException ex)
        {
            cancelled1 = ex;
        }

        await Assert.That(cancelled1).IsNotNull();
        await Assert.That(upstreamCancelled).IsFalse();

        gate.Release();
        var res2 = await task2;

        await Assert.That(upstreamCalls).IsEqualTo(1);
        await Assert.That(res2).IsEquivalentTo(new[] { 0.25f, 0.75f });
    }

    [Test]
    public async Task EmbedAsync_OnlyWaiterCancels_EvictsInflightAndAllowsRetry()
    {
        var upstreamCalls = 0;
        using var firstCancelled = new SemaphoreSlim(0, 1);

        var inner = new DelegateEmbeddingProvider(
            dimensions: 2,
            embedAsync: async (_, ct) =>
            {
                var call = Interlocked.Increment(ref upstreamCalls);
                if (call == 1)
                {
                    await WaitForCancellationAsync(ct, () => firstCancelled.Release());
                }

                return [0.5f, 0.25f];
            });

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });

        using var cts = new CancellationTokenSource();
        var cancelledTask = sut.EmbedAsync("cancel-solo", cts.Token);
        await Task.Delay(20);
        await cts.CancelAsync();

        OperationCanceledException? cancelled = null;
        try
        {
            await cancelledTask;
        }
        catch (OperationCanceledException ex)
        {
            cancelled = ex;
        }

        await Assert.That(cancelled).IsNotNull();
        await Assert.That(await firstCancelled.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(2)))).IsTrue();

        var retryResult = await sut.EmbedAsync("cancel-solo");
        await Assert.That(upstreamCalls).IsEqualTo(2);
        await Assert.That(retryResult).IsEquivalentTo(new[] { 0.5f, 0.25f });
    }

    [Test]
    public async Task EmbedAsync_HalfRoundTrip_Normalized1536Vector_PreservesCosineAbove09999()
    {
        const int dimensions = 1536;
        var rng = new Random(42);
        var original = new float[dimensions];
        for (var i = 0; i < dimensions; i++)
        {
            original[i] = (float)(rng.NextDouble() * 2.0 - 1.0);
        }

        var norm = TensorPrimitives.Norm(original);
        TensorPrimitives.Divide(original, norm, original);

        var inner = Substitute.For<IEmbeddingProvider>();
        inner.Dimensions.Returns(dimensions);
        inner.EmbedAsync("normalized", Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult((float[])original.Clone()));

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });

        var fromMiss = await sut.EmbedAsync("normalized");
        var fromHit = await sut.EmbedAsync("normalized");

        var cosineMiss = TensorPrimitives.CosineSimilarity(original, fromMiss);
        var cosineHit = TensorPrimitives.CosineSimilarity(original, fromHit);

        await Assert.That((double)cosineMiss).IsGreaterThan(0.9999);
        await Assert.That((double)cosineHit).IsGreaterThan(0.9999);
        await Assert.That(fromHit).IsEquivalentTo(fromMiss);
    }

    [Test]
    public async Task EmbedBatchAsync_DeduplicatesAndSkipsCachedItems()
    {
        var batchCalls = new List<string[]>();
        var inner = new DelegateEmbeddingProvider(
            dimensions: 2,
            embedAsync: (text, _) => Task.FromResult(new[] { (float)text.Length, 1.0f }),
            embedBatchAsync: (texts, _) =>
            {
                batchCalls.Add([.. texts]);
                IReadOnlyList<float[]> result = texts.Select(t => new[] { (float)t.Length, 1.0f }).ToArray();
                return Task.FromResult(result);
            });

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });

        await sut.EmbedAsync("alpha");

        var results = await sut.EmbedBatchAsync(["alpha", "bb", "ccc", "bb"]);

        await Assert.That(batchCalls.Count).IsEqualTo(1);
        await Assert.That(batchCalls[0]).IsEquivalentTo(new[] { "bb", "ccc" });
        await Assert.That(results.Count).IsEqualTo(4);
        await Assert.That(results[0][0]).IsEqualTo(5.0f);
        await Assert.That(results[1][0]).IsEqualTo(2.0f);
        await Assert.That(results[2][0]).IsEqualTo(3.0f);
        await Assert.That(results[3][0]).IsEqualTo(2.0f);
        await Assert.That(results[1]).IsNotSameReferenceAs(results[3]);

        var cachedAgain = await sut.EmbedBatchAsync(["alpha", "bb", "ccc"]);
        await Assert.That(batchCalls.Count).IsEqualTo(1);
        await Assert.That(cachedAgain.Count).IsEqualTo(3);
    }

    [Test]
    public async Task EmbedAsync_WithHybridCacheSeam_HitsL2AcrossInstances()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var upstreamCalls = 0;
        var inner = new DelegateEmbeddingProvider(
            dimensions: 4,
            embedAsync: (_, _) =>
            {
                Interlocked.Increment(ref upstreamCalls);
                return Task.FromResult(new[] { 0.125f, 0.25f, 0.5f, -0.75f });
            });

        var options = new CachingEmbeddingOptions { Capacity = 16, Model = "l2-model" };
        var instance1 = new CachingEmbeddingProvider(inner, options, hybridCache);
        var instance2 = new CachingEmbeddingProvider(inner, options, hybridCache);

        var first = await instance1.EmbedAsync("shared-across-l2");
        var second = await instance2.EmbedAsync("shared-across-l2");

        await Assert.That(upstreamCalls).IsEqualTo(1);
        await Assert.That(second).IsEquivalentTo(first);
    }

    [Test]
    public async Task EmbedBatchAsync_WithHybridCacheSeam_HitsL2AcrossInstances()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var upstreamCalls = 0;
        var inner = new DelegateEmbeddingProvider(
            dimensions: 4,
            embedAsync: (text, _) =>
            {
                Interlocked.Increment(ref upstreamCalls);
                return Task.FromResult(new[] { (float)text.Length, 0.25f, 0.5f, -0.75f });
            });

        var options = new CachingEmbeddingOptions { Capacity = 16, Model = "l2-batch-model" };
        var instance1 = new CachingEmbeddingProvider(inner, options, hybridCache);
        var instance2 = new CachingEmbeddingProvider(inner, options, hybridCache);

        var single = await instance1.EmbedAsync("warm-item");
        var batch = await instance2.EmbedBatchAsync(["warm-item", "cold-item"]);

        await Assert.That(upstreamCalls).IsEqualTo(2);
        await Assert.That(batch[0]).IsEquivalentTo(single);
        await Assert.That(batch[1][0]).IsEqualTo(9f);
    }

    [Test]
    public async Task AddEmbeddingCaching_DecoratesRegisteredProviderAndWiresOptions()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddOpenAiEmbeddings(o =>
        {
            o.Endpoint = "https://api.openai.com/v1";
            o.ApiKey = "test-key";
            o.Model = "text-embedding-3-large";
        });
        services.AddEmbeddingCaching(o => o.Capacity = 500);

        using var provider = services.BuildServiceProvider();
        var embeddingProvider = provider.GetRequiredService<IEmbeddingProvider>();
        var cachingOptions = provider.GetRequiredService<IOptions<CachingEmbeddingOptions>>().Value;

        await Assert.That(embeddingProvider).IsTypeOf<CachingEmbeddingProvider>();
        await Assert.That(cachingOptions.Capacity).IsEqualTo(500);
    }

    [Test]
    public async Task AddEmbeddingCaching_WithoutRegisteredProvider_ThrowsInvalidOperationException()
    {
        var services = new ServiceCollection();

        await Assert.That(() => services.AddEmbeddingCaching()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Constructor_CapacityBelowMinimum_ThrowsArgumentOutOfRangeException()
    {
        var inner = Substitute.For<IEmbeddingProvider>();

        await Assert.That(() => new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 2 }))
            .Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task EmbedAsync_ExceedsMaxCharacters_ThrowsArgumentExceptionBeforeUpstream()
    {
        var inner = Substitute.For<IEmbeddingProvider>();
        inner.Dimensions.Returns(4);
        var sut = new CachingEmbeddingProvider(inner);

        var oversized = new string('a', EmbeddingInput.MaxCharacters + 1);
        await Assert.That(async () => await sut.EmbedAsync(oversized)).Throws<ArgumentException>();
        await inner.DidNotReceive().EmbedAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task EmbedBatchAsync_CoalescedSlotFaultsWithNonCancellationException_CancelsOwnedMissesAndEvictsInflight()
    {
        using var aStarted = new SemaphoreSlim(0, 1);
        using var aGate = new SemaphoreSlim(0, 1);
        using var bStarted = new SemaphoreSlim(0, 1);
        using var bCancelled = new SemaphoreSlim(0, 1);
        var bBatchCalls = 0;

        var inner = new DelegateEmbeddingProvider(
            dimensions: 2,
            embedAsync: async (text, ct) =>
            {
                if (text == "A")
                {
                    aStarted.Release();
                    await aGate.WaitAsync(ct);
                    throw new HttpRequestException("Upstream failure on A");
                }

                return [0.25f, 0.75f];
            },
            embedBatchAsync: async (texts, ct) =>
            {
                if (texts.Count == 1 && texts[0] == "B")
                {
                    var call = Interlocked.Increment(ref bBatchCalls);
                    if (call == 1)
                    {
                        await SignalStartAndAwaitCancellationAsync(bStarted, bCancelled, ct);
                    }

                    return [[0.25f, 0.75f]];
                }

                return texts.Select(_ => new[] { 0.5f, 0.5f }).ToArray();
            });

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });

        var singleATask = sut.EmbedAsync("A");
        await Assert.That(await aStarted.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(2)))).IsTrue();

        var batchTask = sut.EmbedBatchAsync(["A", "B"]);
        await Assert.That(await bStarted.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(2)))).IsTrue();

        aGate.Release();

        HttpRequestException? singleEx = null;
        try
        {
            await singleATask;
        }
        catch (HttpRequestException ex)
        {
            singleEx = ex;
        }

        HttpRequestException? batchEx = null;
        try
        {
            await batchTask;
        }
        catch (HttpRequestException ex)
        {
            batchEx = ex;
        }

        await Assert.That(singleEx).IsNotNull();
        await Assert.That(batchEx).IsNotNull();

        await Assert.That(await bCancelled.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(2)))).IsTrue();

        var retryB = await sut.EmbedAsync("B");
        await Assert.That(retryB).IsEquivalentTo(new[] { 0.25f, 0.75f });

        static async ValueTask SignalStartAndAwaitCancellationAsync(SemaphoreSlim bStarted, SemaphoreSlim bCancelled, CancellationToken ct)
        {
            bStarted.Release();
            await WaitForCancellationAsync(ct, () => bCancelled.Release());
        }
    }

    [Test]
    public async Task EmbedBatchAsync_CoalescedSlotFaultsWithNonCancellationException_ReleasesWaiterForRemainingConcurrentWaiter()
    {
        using var aStarted = new SemaphoreSlim(0, 1);
        using var aGate = new SemaphoreSlim(0, 1);
        using var bStarted = new SemaphoreSlim(0, 1);
        using var bCancelled = new SemaphoreSlim(0, 1);
        var bWasCancelled = false;

        var inner = new DelegateEmbeddingProvider(
            dimensions: 2,
            embedAsync: async (text, ct) =>
            {
                if (text == "A")
                {
                    aStarted.Release();
                    await aGate.WaitAsync(ct);
                    throw new InvalidOperationException("Upstream failure on A");
                }

                return [0.5f, 0.5f];
            },
            embedBatchAsync: async (_, ct) =>
            {
                bStarted.Release();
                await WaitForCancellationAsync(ct, () =>
                {
                    Volatile.Write(ref bWasCancelled, true);
                    bCancelled.Release();
                });
                return [[0.5f, 0.5f]];
            });

        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });

        var singleATask = sut.EmbedAsync("A");
        await Assert.That(await aStarted.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(2)))).IsTrue();

        var batchTask = sut.EmbedBatchAsync(["A", "B"]);
        await Assert.That(await bStarted.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(2)))).IsTrue();

        using var ctsB = new CancellationTokenSource();
        var coalescedBTask = sut.EmbedAsync("B", ctsB.Token);

        aGate.Release();

        InvalidOperationException? singleEx = null;
        try
        {
            await singleATask;
        }
        catch (InvalidOperationException ex)
        {
            singleEx = ex;
        }

        InvalidOperationException? batchEx = null;
        try
        {
            await batchTask;
        }
        catch (InvalidOperationException ex)
        {
            batchEx = ex;
        }

        await Assert.That(singleEx).IsNotNull();
        await Assert.That(batchEx).IsNotNull();
        await Assert.That(Volatile.Read(ref bWasCancelled)).IsFalse();

        await ctsB.CancelAsync();

        OperationCanceledException? cancelledB = null;
        try
        {
            await coalescedBTask;
        }
        catch (OperationCanceledException ex)
        {
            cancelledB = ex;
        }

        await Assert.That(cancelledB).IsNotNull();
        await Assert.That(await bCancelled.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(2)))).IsTrue();
    }

    [Test]
    public async Task EmbedBatchAsync_PendingMissesUnderSynchronizationContext_DoesNotResumeOnIt()
    {
        var response = new TaskCompletionSource<IReadOnlyList<float[]>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var inner = Substitute.For<IEmbeddingProvider>();
        inner.Dimensions.Returns(2);
        inner.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>()).Returns(response.Task);
        var sut = new CachingEmbeddingProvider(inner, new CachingEmbeddingOptions { Capacity = 16, Model = "m" });
        var context = new PostCountingContext();
        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(context);
        var batch = sut.EmbedBatchAsync(["a", "b"]);
        SynchronizationContext.SetSynchronizationContext(previous);
        response.SetResult([[1f, 0f], [0f, 1f]]);

        var results = await batch;

        await Assert.That(results.Count).IsEqualTo(2);
        await Assert.That(context.Posts).IsEqualTo(0);
    }

    [Test]
    public async Task InflightEntry_TryAcquireWaiter_RejectsLateWaiterAfterSoleOwnerClaim()
    {
        using var soleEntry = new CachingEmbeddingProvider.InflightEntry(allocateOwnCts: false);
        float[] original = [1.0f, 2.0f];
        float[] claimed = soleEntry.MaterializeForCaller(original);

        await Assert.That(ReferenceEquals(claimed, original)).IsTrue();
        claimed[0] = 999.0f;
        await Assert.That(soleEntry.TryAcquireWaiter()).IsFalse();

        using var sharedEntry = new CachingEmbeddingProvider.InflightEntry(allocateOwnCts: false);
        await Assert.That(sharedEntry.TryAcquireWaiter()).IsTrue();
        float[] source = [3.0f, 4.0f];
        float[] firstCopy = sharedEntry.MaterializeForCaller(source);
        float[] secondCopy = sharedEntry.MaterializeForCaller(source);

        await Assert.That(ReferenceEquals(firstCopy, source)).IsFalse();
        await Assert.That(ReferenceEquals(secondCopy, source)).IsFalse();
        await Assert.That(ReferenceEquals(firstCopy, secondCopy)).IsFalse();
        firstCopy[0] = -1.0f;
        await Assert.That(secondCopy[0]).IsEqualTo(3.0f);
    }

    /// <summary>Observe cancellation in the delay itself so its continuation cannot dispose a competing callback.</summary>
    private static async Task WaitForCancellationAsync(CancellationToken token, Action observed)
    {
        try
        {
            await Task.Delay(TestTiming.Deadline(TimeSpan.FromSeconds(10)), token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            observed();
            throw;
        }
    }

    private sealed class PostCountingContext : SynchronizationContext
    {
        private int _posts;

        public int Posts => Volatile.Read(ref _posts);

        public override void Post(SendOrPostCallback d, object? state)
        {
            Interlocked.Increment(ref _posts);
            ThreadPool.QueueUserWorkItem(_ => d(state));
        }
    }

    private sealed class DelegateEmbeddingProvider(
        int dimensions,
        Func<string, CancellationToken, Task<float[]>> embedAsync,
        Func<IReadOnlyList<string>, CancellationToken, Task<IReadOnlyList<float[]>>>? embedBatchAsync = null) : IEmbeddingProvider
    {
        public int Dimensions => dimensions;

        public Task<float[]> EmbedAsync(string text, CancellationToken ct = default) => embedAsync(text, ct);

        public async Task<IReadOnlyList<float[]>> EmbedBatchAsync(IReadOnlyList<string> texts, CancellationToken ct = default)
        {
            if (embedBatchAsync is not null)
            {
                return await embedBatchAsync(texts, ct);
            }

            var results = new float[texts.Count][];
            for (var i = 0; i < texts.Count; i++)
            {
                results[i] = await embedAsync(texts[i], ct);
            }

            return results;
        }
    }
}
