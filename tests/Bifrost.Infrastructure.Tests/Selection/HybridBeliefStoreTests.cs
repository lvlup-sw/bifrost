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

        // store2 misses L1 and hydrates from HybridCache L2.
        var hydrated = await store2.GetBeliefAsync("agent-h", "Analysis");
        await Assert.That(hydrated.IsSuccess).IsTrue();
        await Assert.That(hydrated.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 1.0);

        // Subsequent lookup on store2 hits L1 synchronously.
        var syncHit = store2.GetBeliefAsync("agent-h", "Analysis");
        await Assert.That(syncHit.IsCompletedSuccessfully).IsTrue();

        // Update on store2 increments from the hydrated belief rather than a fresh prior.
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
}
