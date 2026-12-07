// =============================================================================
// <copyright file="BifrostFusionCacheTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;

using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.Caching.StackExchangeRedis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using Bifrost.Abstractions;
using Bifrost.Infrastructure.ExecutionLedgers;
using Bifrost.Infrastructure.Extensions;
using Bifrost.Infrastructure.Selection;
using Bifrost.Ontology.Embeddings;
using Bifrost.Selection;

using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Backplane;
using ZiggyCreatures.Caching.Fusion.Backplane.StackExchangeRedis;
using ZiggyCreatures.Caching.Fusion.MicrosoftHybridCache;

namespace Bifrost.Caching.Fusion.Tests;

[Property("Category", "Unit")]
public sealed class BifrostFusionCacheTests
{
    [Test]
    public async Task AddBifrostFusionCache_ResolvesFusionHybridCacheAsDefaultHybridCache()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache();

        using var provider = services.BuildServiceProvider();
        var hybridCache = provider.GetRequiredService<HybridCache>();
        var fusionCache = provider.GetRequiredService<IFusionCache>();

        await Assert.That(hybridCache).IsTypeOf<FusionHybridCache>();
        await Assert.That(((FusionHybridCache)hybridCache).InnerFusionCache).IsSameReferenceAs(fusionCache);
    }

    [Test]
    public async Task AddBifrostFusionCache_ConfiguresJitterAndFailSafeDefaultsOnFusionCache()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache(options =>
        {
            options.DefaultDuration = TimeSpan.FromMinutes(10);
            options.LocalCacheDuration = TimeSpan.FromMinutes(2);
            options.JitterMaxDuration = TimeSpan.FromSeconds(12);
            options.EnableFailSafe = true;
            options.FailSafeMaxDuration = TimeSpan.FromMinutes(45);
            options.FailSafeThrottleDuration = TimeSpan.FromSeconds(4);
            options.FactorySoftTimeout = TimeSpan.FromMilliseconds(250);
            options.FactoryHardTimeout = TimeSpan.FromSeconds(8);
            options.CacheKeyPrefix = "test-bifrost:";
        });

        using var provider = services.BuildServiceProvider();
        var fusionCache = provider.GetRequiredService<IFusionCache>();
        var entry = fusionCache.DefaultEntryOptions;

        await Assert.That(entry.Duration).IsEqualTo(TimeSpan.FromMinutes(10));
        await Assert.That(entry.MemoryCacheDuration).IsEqualTo(TimeSpan.FromMinutes(2));
        await Assert.That(entry.JitterMaxDuration).IsEqualTo(TimeSpan.FromSeconds(12));
        await Assert.That(entry.IsFailSafeEnabled).IsTrue();
        await Assert.That(entry.FailSafeMaxDuration).IsEqualTo(TimeSpan.FromMinutes(45));
        await Assert.That(entry.FailSafeThrottleDuration).IsEqualTo(TimeSpan.FromSeconds(4));
        await Assert.That(entry.FactorySoftTimeout).IsEqualTo(TimeSpan.FromMilliseconds(250));
        await Assert.That(entry.FactoryHardTimeout).IsEqualTo(TimeSpan.FromSeconds(8));
    }

    [Test]
    public async Task AddBifrostFusionCache_WithMemoryCacheSizeLimit_SetsEntrySizeWithoutThrowing()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache(options =>
        {
            options.MemoryCacheSizeLimit = 100;
        });

        using var provider = services.BuildServiceProvider();
        var hybridCache = provider.GetRequiredService<HybridCache>();

        var value = await hybridCache.GetOrCreateAsync(
            "sized-key",
            static _ => ValueTask.FromResult("ok"));

        await Assert.That(value).IsEqualTo("ok");
    }

    [Test]
    public async Task AddBifrostFusionCache_WithMemoryCacheSizeLimit_LeavesSharedMemoryCacheUnsized()
    {
        var services = new ServiceCollection();
        services.AddMemoryCache();
        services.AddBifrostFusionCache(options =>
        {
            options.MemoryCacheSizeLimit = 100;
        });

        using var provider = services.BuildServiceProvider();
        _ = provider.GetRequiredService<HybridCache>();
        var shared = provider.GetRequiredService<Microsoft.Extensions.Caching.Memory.IMemoryCache>();

        // A host write without an entry size throws on a size-limited cache.
        Microsoft.Extensions.Caching.Memory.CacheExtensions.Set(shared, "host-key", "host-value");

        await Assert.That(Microsoft.Extensions.Caching.Memory.CacheExtensions.Get<string>(shared, "host-key")).IsEqualTo("host-value");
    }

    [Test]
    public async Task AddBifrostFusionCache_WithBackplaneConnectionStringAndFactory_UsesBackplaneEndpoint()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache(options =>
        {
            options.ConnectionMultiplexerFactory = static () => throw new InvalidOperationException("L2 only");
            options.BackplaneRedisConnectionString = "backplane:6379,abortConnect=false";
            options.EnableRedisBackplane = true;
        });

        using var provider = services.BuildServiceProvider();
        var backplane = provider.GetRequiredService<IOptions<RedisBackplaneOptions>>().Value;

        await Assert.That(backplane.Configuration).IsEqualTo("backplane:6379,abortConnect=false");
        await Assert.That(backplane.ConnectionMultiplexerFactory is null).IsTrue();
    }

    [Test]
    public async Task BifrostFusionCacheOptions_InvalidValues_ThrowArgumentOutOfRangeException()
    {
        var options = new BifrostFusionCacheOptions();

        await Assert.That(() => options.DefaultDuration = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.LocalCacheDuration = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.MemoryCacheSizeLimit = 0).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.JitterMaxDuration = TimeSpan.FromMilliseconds(-1)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.FailSafeMaxDuration = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.FailSafeThrottleDuration = TimeSpan.FromMilliseconds(-1)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.FactorySoftTimeout = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.FactoryHardTimeout = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.DistributedCacheSoftTimeout = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => options.DistributedCacheHardTimeout = TimeSpan.Zero).Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task AddBifrostFusionCache_WithRedisConnectionString_RegistersRedisL2AndBackplane()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache(options =>
        {
            options.RedisConnectionString = "localhost:6379,abortConnect=false";
            options.RedisInstanceName = "bifrost-test:";
            options.EnableRedisBackplane = true;
        });

        var distributedDescriptor = services.LastOrDefault(d => d.ServiceType == typeof(IDistributedCache));
        var backplaneDescriptor = services.LastOrDefault(d => d.ServiceType == typeof(IFusionCacheBackplane));

        await Assert.That(distributedDescriptor).IsNotNull();
        await Assert.That(typeof(RedisCache).IsAssignableFrom(distributedDescriptor!.ImplementationType)).IsTrue();
        await Assert.That(backplaneDescriptor).IsNotNull();
        await Assert.That(backplaneDescriptor!.ImplementationType).IsEqualTo(typeof(RedisBackplane));
    }

    [Test]
    public async Task HybridCache_FailSafe_ReturnsStaleValueWhenUpstreamThrowsAfterExpiry()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache(options =>
        {
            options.DefaultDuration = TimeSpan.FromMinutes(5);
            options.JitterMaxDuration = TimeSpan.Zero;
            options.EnableFailSafe = true;
            options.FailSafeMaxDuration = TimeSpan.FromMinutes(10);
            options.FailSafeThrottleDuration = TimeSpan.FromMilliseconds(10);
        });

        using var provider = services.BuildServiceProvider();
        var hybridCache = provider.GetRequiredService<HybridCache>();
        var fusionCache = provider.GetRequiredService<IFusionCache>();

        var calls = 0;
        var initial = await hybridCache.GetOrCreateAsync(
            "failsafe-key",
            _ =>
            {
                Interlocked.Increment(ref calls);
                return ValueTask.FromResult("healthy-v1");
            });

        await Assert.That(initial).IsEqualTo("healthy-v1");

        // Logically expire the entry: with fail-safe on it stays available as a fallback.
        await fusionCache.ExpireAsync("failsafe-key");

        var stale = await hybridCache.GetOrCreateAsync<string>(
            "failsafe-key",
            _ =>
            {
                Interlocked.Increment(ref calls);
                return ValueTask.FromException<string>(new InvalidOperationException("upstream down"));
            });

        await Assert.That(stale).IsEqualTo("healthy-v1");
        await Assert.That(calls).IsEqualTo(2);
    }

    [Test]
    public async Task HybridCache_SoftTimeout_ReturnsStaleValueWhileFactoryCompletesInBackground()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache(options =>
        {
            options.DefaultDuration = TimeSpan.FromMinutes(5);
            options.JitterMaxDuration = TimeSpan.Zero;
            options.EnableFailSafe = true;
            options.FailSafeMaxDuration = TimeSpan.FromMinutes(10);
            options.FailSafeThrottleDuration = TimeSpan.FromMilliseconds(5);
            options.FactorySoftTimeout = TimeSpan.FromMilliseconds(40);
            options.FactoryHardTimeout = TimeSpan.FromSeconds(5);
        });

        using var provider = services.BuildServiceProvider();
        var hybridCache = provider.GetRequiredService<HybridCache>();

        var fusionCache = provider.GetRequiredService<IFusionCache>();

        var seeded = await hybridCache.GetOrCreateAsync(
            "soft-timeout-key",
            static _ => ValueTask.FromResult("stale-v1"));
        await Assert.That(seeded).IsEqualTo("stale-v1");

        await fusionCache.ExpireAsync("soft-timeout-key");

        using var releaseSlowFactory = new ManualResetEventSlim(false);
        using var backgroundCompleted = new SemaphoreSlim(0, 1);

        var fastStale = await hybridCache.GetOrCreateAsync(
            "soft-timeout-key",
            async ct =>
            {
                await Task.Run(() => releaseSlowFactory.Wait(ct), ct);
                backgroundCompleted.Release();
                return "fresh-v2";
            });

        await Assert.That(fastStale).IsEqualTo("stale-v1");

        releaseSlowFactory.Set();
        await Assert.That(await backgroundCompleted.WaitAsync(TimeSpan.FromSeconds(2))).IsTrue();

        // The factory signals before FusionCache publishes its result; wait for the publication
        // itself (a condition, not a fixed delay). The refreshed entry lives for minutes.
        var published = await WaitUntilAsync(async () =>
        {
            var current = await fusionCache.TryGetAsync<string>("soft-timeout-key");
            return current.HasValue && current.Value == "fresh-v2";
        });
        await Assert.That(published).IsTrue();

        var refreshed = await hybridCache.GetOrCreateAsync(
            "soft-timeout-key",
            static _ => ValueTask.FromResult("should-not-run"));

        await Assert.That(refreshed).IsEqualTo("fresh-v2");
    }

    [Test]
    public async Task HybridCache_ConcurrentStampede_ExecutesFactoryOnce()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache();

        using var provider = services.BuildServiceProvider();
        var hybridCache = provider.GetRequiredService<HybridCache>();

        using var gate = new SemaphoreSlim(0, 1);
        var factoryCalls = 0;

        const int callers = 64;
        var tasks = Enumerable.Range(0, callers)
            .Select(_ => hybridCache.GetOrCreateAsync(
                "stampede-key",
                async ct =>
                {
                    Interlocked.Increment(ref factoryCalls);
                    await gate.WaitAsync(ct);
                    return "coalesced-result";
                }).AsTask())
            .ToArray();

        var factoryEntered = await WaitUntilAsync(() => ValueTask.FromResult(Volatile.Read(ref factoryCalls) >= 1));
        await Assert.That(factoryEntered).IsTrue();
        await Assert.That(Volatile.Read(ref factoryCalls)).IsEqualTo(1);

        gate.Release();
        var results = await Task.WhenAll(tasks);

        await Assert.That(Volatile.Read(ref factoryCalls)).IsEqualTo(1);
        foreach (var item in results)
        {
            await Assert.That(item).IsEqualTo("coalesced-result");
        }
    }

    [Test]
    public async Task HybridCache_WithCustomDistributedCache_RoundTripsAcrossL1Miss()
    {
        var distributedStore = new InMemoryTestDistributedCache();

        var services1 = new ServiceCollection();
        services1.AddSingleton<IDistributedCache>(distributedStore);
        services1.AddBifrostFusionCache(options =>
        {
            options.JitterMaxDuration = TimeSpan.Zero;
        });

        var services2 = new ServiceCollection();
        services2.AddSingleton<IDistributedCache>(distributedStore);
        services2.AddBifrostFusionCache(options =>
        {
            options.JitterMaxDuration = TimeSpan.Zero;
        });

        using var sp1 = services1.BuildServiceProvider();
        using var sp2 = services2.BuildServiceProvider();
        var cache1 = sp1.GetRequiredService<HybridCache>();
        var cache2 = sp2.GetRequiredService<HybridCache>();

        var calls = 0;
        var first = await cache1.GetOrCreateAsync(
            "shared-l2-key",
            _ =>
            {
                Interlocked.Increment(ref calls);
                return ValueTask.FromResult(new SamplePayload("alpha", 42));
            });

        var second = await cache2.GetOrCreateAsync(
            "shared-l2-key",
            _ =>
            {
                Interlocked.Increment(ref calls);
                return ValueTask.FromResult(new SamplePayload("beta", 99));
            });

        await Assert.That(calls).IsEqualTo(1);
        await Assert.That(second).IsEqualTo(first);
    }

    [Test]
    public async Task CachingEmbeddingProvider_WithFusionHybridCache_SharesEmbeddingsAcrossInstancesAndBatches()
    {
        var services = new ServiceCollection();
        services.AddBifrostFusionCache(options =>
        {
            options.JitterMaxDuration = TimeSpan.Zero;
        });

        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var upstreamCalls = 0;
        var inner = new DelegateEmbeddingProvider(
            dimensions: 4,
            embedAsync: (text, _) =>
            {
                Interlocked.Increment(ref upstreamCalls);
                return Task.FromResult(new[] { (float)text.Length, 0.5f, -0.25f, 0.125f });
            });

        var opts = new CachingEmbeddingOptions
        {
            Capacity = 16,
            Model = "fusion-embed",
            L2Expiration = TimeSpan.FromMinutes(5),
        };

        var instance1 = new CachingEmbeddingProvider(inner, opts, hybridCache);
        var instance2 = new CachingEmbeddingProvider(inner, opts, hybridCache);

        var single = await instance1.EmbedAsync("hello");
        var batch = await instance2.EmbedBatchAsync(["hello", "world!"]);

        await Assert.That(upstreamCalls).IsEqualTo(2);
        await Assert.That(batch[0]).IsEquivalentTo(single);
        await Assert.That(batch[1][0]).IsEqualTo(6f);

        // Subsequent batch on instance1 hits Fusion L2 for "world!" without upstream call.
        var batchFromInstance1 = await instance1.EmbedBatchAsync(["hello", "world!"]);
        await Assert.That(upstreamCalls).IsEqualTo(2);
        await Assert.That(batchFromInstance1[1][0]).IsEqualTo(6f);
    }

    [Test]
    public async Task InfrastructureAdapters_WithFusionHybridCache_ShareLedgerAndBeliefsAcrossInstances()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddBifrostFusionCache(options =>
        {
            options.JitterMaxDuration = TimeSpan.Zero;
        });
        services.AddHybridStepExecutionLedger();
        services.AddHybridBeliefStore();

        using var sp = services.BuildServiceProvider();
        var ledger = sp.GetRequiredService<IStepExecutionLedger>();
        var beliefStore = sp.GetRequiredService<IBeliefStore>();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        await Assert.That(ledger).IsTypeOf<HybridStepExecutionLedger>();
        await Assert.That(beliefStore).IsTypeOf<HybridBeliefStore>();

        var inputHash = ledger.ComputeInputHash(new SamplePayload("step-input", 7));
        await ledger.CacheResultAsync("step-a", inputHash, new SamplePayload("step-output", 7), TimeSpan.FromMinutes(1), CancellationToken.None);

        var secondaryLedger = new HybridStepExecutionLedger(hybridCache, NullLogger<HybridStepExecutionLedger>.Instance);
        var cachedResult = await secondaryLedger.TryGetCachedResultAsync<SamplePayload>("step-a", inputHash, CancellationToken.None);
        await Assert.That(cachedResult).IsEqualTo(new SamplePayload("step-output", 7));

        await beliefStore.UpdateBeliefAsync("agent-x", "Reasoning", success: true);
        using var secondaryBeliefStore = new HybridBeliefStore(hybridCache, NullLogger<HybridBeliefStore>.Instance);
        var beliefResult = await secondaryBeliefStore.GetBeliefAsync("agent-x", "Reasoning");
        await Assert.That(beliefResult.IsSuccess).IsTrue();
        await Assert.That(beliefResult.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 1.0);
    }

    private sealed record SamplePayload(string Name, int Count);

    private static async Task<bool> WaitUntilAsync(Func<ValueTask<bool>> condition)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (await condition())
            {
                return true;
            }

            await Task.Yield();
        }

        return await condition();
    }

    private sealed class InMemoryTestDistributedCache : IDistributedCache
    {
        private readonly ConcurrentDictionary<string, byte[]> _entries = new(StringComparer.Ordinal);

        public byte[]? Get(string key) => _entries.TryGetValue(key, out var val) ? val : null;

        public Task<byte[]?> GetAsync(string key, CancellationToken token = default) =>
            Task.FromResult(Get(key));

        public void Refresh(string key)
        {
        }

        public Task RefreshAsync(string key, CancellationToken token = default) => Task.CompletedTask;

        public void Remove(string key) => _entries.TryRemove(key, out _);

        public Task RemoveAsync(string key, CancellationToken token = default)
        {
            Remove(key);
            return Task.CompletedTask;
        }

        public void Set(string key, byte[] value, DistributedCacheEntryOptions options) =>
            _entries[key] = value;

        public Task SetAsync(string key, byte[] value, DistributedCacheEntryOptions options, CancellationToken token = default)
        {
            Set(key, value, options);
            return Task.CompletedTask;
        }
    }

    private sealed class DelegateEmbeddingProvider(
        int dimensions,
        Func<string, CancellationToken, Task<float[]>> embedAsync) : IEmbeddingProvider
    {
        public int Dimensions => dimensions;

        public Task<float[]> EmbedAsync(string text, CancellationToken ct = default) => embedAsync(text, ct);

        public async Task<IReadOnlyList<float[]>> EmbedBatchAsync(IReadOnlyList<string> texts, CancellationToken ct = default)
        {
            var results = new float[texts.Count][];
            for (var i = 0; i < texts.Count; i++)
            {
                results[i] = await embedAsync(texts[i], ct);
            }

            return results;
        }
    }
}
