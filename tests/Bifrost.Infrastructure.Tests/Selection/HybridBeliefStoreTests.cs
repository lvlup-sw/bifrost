// =============================================================================
// <copyright file="HybridBeliefStoreTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Abstractions;
using Bifrost.Infrastructure.Extensions;
using Bifrost.Infrastructure.Selection;
using Bifrost.Selection;

using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Infrastructure.Tests.Selection;

[Property("Category", "Unit")]
public sealed class HybridBeliefStoreTests
{
    [Test]
    public async Task HybridBeliefStore_PersistsUpdatesAndSecondaryIndicesAcrossInstances()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        using var store1 = new HybridBeliefStore(hybridCache, NullLogger<HybridBeliefStore>.Instance);
        using var store2 = new HybridBeliefStore(hybridCache, NullLogger<HybridBeliefStore>.Instance);

        await store1.UpdateBeliefAsync("agent-1", "CodeGen", success: true);
        await store1.UpdateBeliefAsync("agent-1", "CodeGen", success: false);
        await store1.SaveBeliefAsync(new AgentBelief
        {
            AgentId = "agent-2",
            TaskCategory = "CodeGen",
            Alpha = 10.0,
            Beta = 2.0,
            ObservationCount = 8,
        });

        var fetched = await store2.GetBeliefAsync("agent-1", "CodeGen");
        await Assert.That(fetched.IsSuccess).IsTrue();
        await Assert.That(fetched.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 1.0);
        await Assert.That(fetched.Value.Beta).IsEqualTo(AgentBelief.DefaultPriorBeta + 1.0);
        await Assert.That(fetched.Value.ObservationCount).IsEqualTo(2);

        var byAgent = await store2.GetBeliefsForAgentAsync("agent-1");
        await Assert.That(byAgent.Value.Count).IsEqualTo(1);

        var byCategory = await store2.GetBeliefsForCategoryAsync("CodeGen");
        await Assert.That(byCategory.Value.Count).IsEqualTo(2);
    }

    [Test]
    public async Task HybridBeliefStore_UnderscoreAndColonKeys_NeverCollide()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        using var store = new HybridBeliefStore(hybridCache, NullLogger<HybridBeliefStore>.Instance);

        await store.UpdateBeliefAsync("a:b", "c", success: true);
        await store.UpdateBeliefAsync("a", "b:c", success: false);

        var first = await store.GetBeliefAsync("a:b", "c");
        var second = await store.GetBeliefAsync("a", "b:c");

        await Assert.That(first.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 1.0);
        await Assert.That(first.Value.Beta).IsEqualTo(AgentBelief.DefaultPriorBeta);
        await Assert.That(second.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha);
        await Assert.That(second.Value.Beta).IsEqualTo(AgentBelief.DefaultPriorBeta + 1.0);
    }

    [Test]
    public async Task InMemoryBeliefStore_WithHybridCacheSeam_HydratesAcrossInstances()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var store1 = new InMemoryBeliefStore(
            NullLogger<InMemoryBeliefStore>.Instance,
            Options.Create(new InMemoryBeliefStoreOptions()),
            hybridCache);
        var store2 = new InMemoryBeliefStore(
            NullLogger<InMemoryBeliefStore>.Instance,
            Options.Create(new InMemoryBeliefStoreOptions()),
            hybridCache);

        await store1.UpdateBeliefAsync("agent-h", "Analysis", success: true);

        var hydrated = await store2.GetBeliefAsync("agent-h", "Analysis");
        await Assert.That(hydrated.IsSuccess).IsTrue();
        await Assert.That(hydrated.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 1.0);

        var syncHit = store2.GetBeliefAsync("agent-h", "Analysis");
        await Assert.That(syncHit.IsCompletedSuccessfully).IsTrue();

        await store2.UpdateBeliefAsync("agent-h", "Analysis", success: true);
        var updated = await store2.GetBeliefAsync("agent-h", "Analysis");
        await Assert.That(updated.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 2.0);
    }

    [Test]
    public async Task ServiceCollectionExtensions_RegisterInMemoryAndHybridBeliefStores()
    {
        var inMemoryServices = new ServiceCollection();
        inMemoryServices.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        inMemoryServices.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        inMemoryServices.AddInMemoryBeliefStore(o => o.MaxCapacity = 256);
        using var inMemorySp = inMemoryServices.BuildServiceProvider();
        await Assert.That(inMemorySp.GetRequiredService<IBeliefStore>()).IsTypeOf<InMemoryBeliefStore>();

        var hybridServices = new ServiceCollection();
        hybridServices.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        hybridServices.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        hybridServices.AddHybridCache();
        hybridServices.AddHybridBeliefStore();
        using var hybridSp = hybridServices.BuildServiceProvider();
        await Assert.That(hybridSp.GetRequiredService<IBeliefStore>()).IsTypeOf<HybridBeliefStore>();
    }

    /// <remarks>Each call makes two index writes and one belief write; none may fall back to the cache default.</remarks>
    [Test]
    public async Task HybridBeliefStore_WritesBeliefsAndIndexesWithAnExplicitLongExpiration()
    {
        var services = new ServiceCollection();
        services.AddHybridCache(options => options.DefaultEntryOptions = new HybridCacheEntryOptions { Expiration = TimeSpan.FromMinutes(15) });
        using var sp = services.BuildServiceProvider();
        var recording = new RecordingHybridCache(sp.GetRequiredService<HybridCache>());
        using var store = new HybridBeliefStore(recording, NullLogger<HybridBeliefStore>.Instance);

        await store.UpdateBeliefAsync("agent-ttl", "Planning", success: true);
        await store.SaveBeliefAsync(new AgentBelief { AgentId = "agent-ttl", TaskCategory = "Review", Alpha = 3, Beta = 4 });

        await Assert.That(recording.Writes.Count).IsEqualTo(6);
        await Assert.That(recording.Writes.All(static w => w.Options?.Expiration == HybridBeliefStore.EntryExpiration)).IsTrue();
        await Assert.That(HybridBeliefStore.EntryExpiration).IsGreaterThanOrEqualTo(TimeSpan.FromDays(365));
    }

    /// <remarks>
    /// The documented guarantee: updates are exact when one instance owns all writes. Across
    /// instances they are last-writer-wins (see the class remarks and <c>PostgresBeliefStore</c>).
    /// </remarks>
    [Test]
    public async Task HybridBeliefStore_ConcurrentUpdatesThroughOneInstance_AreExact()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        using var store = new HybridBeliefStore(sp.GetRequiredService<HybridCache>(), NullLogger<HybridBeliefStore>.Instance);
        const int Workers = 8;
        const int UpdatesPerWorker = 50;

        await Task.WhenAll(Enumerable.Range(0, Workers).Select(worker => Task.Run(async () =>
        {
            await ProcessUpdatesPerWorkerAsync(store, worker);
        })));

        var beliefs = (await store.GetBeliefsForAgentAsync("agent-hot")).Value;
        await Assert.That(beliefs.Count).IsEqualTo(2);
        await Assert.That(beliefs.Sum(static b => b.ObservationCount)).IsEqualTo(Workers * UpdatesPerWorker);
        await Assert.That(beliefs.All(static b => b.Alpha == AgentBelief.DefaultPriorAlpha + (Workers / 2 * UpdatesPerWorker))).IsTrue();

        static async ValueTask ProcessUpdatesPerWorkerAsync(HybridBeliefStore store, int worker)
        {
            for (var i = 0; i < UpdatesPerWorker; i++)
            {
                await store.UpdateBeliefAsync("agent-hot", $"cat-{worker % 2}", success: true);
            }
        }
    }

    [Test]
    public async Task HybridBeliefStore_DecodesPreUpgradeStringArrayIndexesAndRefreshesIndexTtlOnFirstProcessWrite()
    {
        var sharedL2 = new SharedBytesDistributedCache();

        var legacyServices = new ServiceCollection();
        legacyServices.AddSingleton<Microsoft.Extensions.Caching.Distributed.IDistributedCache>(sharedL2);
        legacyServices.AddHybridCache();
        using (var legacySp = legacyServices.BuildServiceProvider())
        {
            var legacyCache = legacySp.GetRequiredService<HybridCache>();
            await legacyCache.SetAsync<string[]>("belief:idx:agent:12:agent-legacy", ["Planning"], HybridBeliefStore.WriteOptions);
            await legacyCache.SetAsync<string[]>("belief:idx:cat:8:Planning", ["agent-legacy"], HybridBeliefStore.WriteOptions);
            await legacyCache.SetAsync(
                "belief:12:agent-legacy:Planning",
                new AgentBelief { AgentId = "agent-legacy", TaskCategory = "Planning", Alpha = 2, Beta = 1, ObservationCount = 1 },
                HybridBeliefStore.WriteOptions);
        }

        var upgradedServices = new ServiceCollection();
        upgradedServices.AddSingleton<Microsoft.Extensions.Caching.Distributed.IDistributedCache>(sharedL2);
        upgradedServices.AddHybridCache();
        using var upgradedSp = upgradedServices.BuildServiceProvider();
        var recording = new RecordingHybridCache(upgradedSp.GetRequiredService<HybridCache>());
        using var restartedStore = new HybridBeliefStore(recording, NullLogger<HybridBeliefStore>.Instance);

        await restartedStore.UpdateBeliefAsync("agent-legacy", "Planning", success: true);
        await Assert.That(recording.Writes.Count(static w => w.Key.StartsWith("belief:idx:", StringComparison.Ordinal))).IsEqualTo(2);

        await restartedStore.UpdateBeliefAsync("agent-legacy", "Review", success: true);
        var byAgent = (await restartedStore.GetBeliefsForAgentAsync("agent-legacy")).Value;
        await Assert.That(byAgent.Select(static b => b.TaskCategory)).IsEquivalentTo(["Planning", "Review"]);
    }

    private sealed class SharedBytesDistributedCache : Microsoft.Extensions.Caching.Distributed.IDistributedCache
    {
        private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte[]> entries = new(StringComparer.Ordinal);

        public byte[]? Get(string key) => this.entries.TryGetValue(key, out var bytes) ? bytes : null;

        public Task<byte[]?> GetAsync(string key, CancellationToken token = default) => Task.FromResult(this.Get(key));

        public void Refresh(string key)
        {
        }

        public Task RefreshAsync(string key, CancellationToken token = default) => Task.CompletedTask;

        public void Remove(string key) => this.entries.TryRemove(key, out _);

        public Task RemoveAsync(string key, CancellationToken token = default)
        {
            this.Remove(key);
            return Task.CompletedTask;
        }

        public void Set(string key, byte[] value, Microsoft.Extensions.Caching.Distributed.DistributedCacheEntryOptions options) =>
            this.entries[key] = value.ToArray();

        public Task SetAsync(string key, byte[] value, Microsoft.Extensions.Caching.Distributed.DistributedCacheEntryOptions options, CancellationToken token = default)
        {
            this.Set(key, value, options);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingHybridCache(HybridCache inner) : HybridCache
    {
        public List<(string Key, HybridCacheEntryOptions? Options)> Writes { get; } = [];

        public override ValueTask<T> GetOrCreateAsync<TState, T>(
            string key,
            TState state,
            Func<TState, CancellationToken, ValueTask<T>> factory,
            HybridCacheEntryOptions? options = null,
            IEnumerable<string>? tags = null,
            CancellationToken cancellationToken = default) =>
            inner.GetOrCreateAsync(key, state, factory, options, tags, cancellationToken);

        public override ValueTask SetAsync<T>(
            string key,
            T value,
            HybridCacheEntryOptions? options = null,
            IEnumerable<string>? tags = null,
            CancellationToken cancellationToken = default)
        {
            lock (Writes)
            {
                Writes.Add((key, options));
            }

            return inner.SetAsync(key, value, options, tags, cancellationToken);
        }

        public override ValueTask RemoveAsync(string key, CancellationToken cancellationToken = default) =>
            inner.RemoveAsync(key, cancellationToken);

        public override ValueTask RemoveByTagAsync(string tag, CancellationToken cancellationToken = default) =>
            inner.RemoveByTagAsync(tag, cancellationToken);
    }
}
