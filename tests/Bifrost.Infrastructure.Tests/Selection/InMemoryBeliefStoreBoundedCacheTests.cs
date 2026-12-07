// =============================================================================
// <copyright file="InMemoryBeliefStoreBoundedCacheTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Infrastructure.Selection;
using Bifrost.Selection;

namespace Bifrost.Infrastructure.Tests.Selection;

/// <summary>
/// Tests for bounded BitFaster eviction and options configuration in <see cref="InMemoryBeliefStore"/>.
/// </summary>
[Property("Category", "Unit")]
public sealed class InMemoryBeliefStoreBoundedCacheTests
{
    /// <summary>
    /// Verifies that <see cref="InMemoryBeliefStoreOptions"/> enables bounded caching by default
    /// with the expected generous default capacity.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Options_DefaultSettings_EnableBoundedCacheWithGenerousCapacity()
    {
        var options = new InMemoryBeliefStoreOptions();

        await Assert.That(options.UseBoundedCache).IsTrue();
        await Assert.That(options.MaxCapacity).IsEqualTo(InMemoryBeliefStoreOptions.DefaultMaxCapacity);
        await Assert.That(options.MaxCapacity).IsEqualTo(100_000);
    }

    /// <summary>
    /// Verifies that setting a non-positive <see cref="InMemoryBeliefStoreOptions.MaxCapacity"/> throws.
    /// </summary>
    /// <param name="capacity">The invalid capacity value.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    public async Task Options_NonPositiveCapacity_ThrowsArgumentOutOfRangeException(int capacity)
    {
        var options = new InMemoryBeliefStoreOptions();

        await Assert.That(() => options.MaxCapacity = capacity)
            .Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>
    /// Verifies that <see cref="InMemoryBeliefStore"/> enforces bounded capacity by default
    /// and evicts cold entries while pruning secondary indices.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Store_WhenCapacityExceeded_EvictsEntriesAndPrunesSecondaryIndices()
    {
        var options = new InMemoryBeliefStoreOptions
        {
            UseBoundedCache = true,
            MaxCapacity = 4,
        };
        var store = new InMemoryBeliefStore(
            NullLogger<InMemoryBeliefStore>.Instance,
            Options.Create(options));

        for (var i = 0; i < 10; i++)
        {
            await store.UpdateBeliefAsync($"agent-{i}", $"cat-{i}", success: true);
        }

        await Assert.That(store.CachedBeliefCount).IsLessThanOrEqualTo(4);

        var totalIndexedBeliefs = 0;
        for (var i = 0; i < 10; i++)
        {
            var byAgent = await store.GetBeliefsForAgentAsync($"agent-{i}");
            var byCategory = await store.GetBeliefsForCategoryAsync($"cat-{i}");
            await Assert.That(byAgent.Value.Count).IsEqualTo(byCategory.Value.Count);
            totalIndexedBeliefs += byAgent.Value.Count;
        }

        await Assert.That(totalIndexedBeliefs).IsLessThanOrEqualTo(4);
    }

    /// <summary>
    /// Verifies that <see cref="InMemoryBeliefStore"/> supports explicit opt-out to unbounded storage.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Store_WhenBoundedCacheDisabled_RetainsEntriesBeyondMaxCapacity()
    {
        var options = new InMemoryBeliefStoreOptions
        {
            UseBoundedCache = false,
            MaxCapacity = 3,
        };
        var store = new InMemoryBeliefStore(
            NullLogger<InMemoryBeliefStore>.Instance,
            Options.Create(options));

        for (var i = 0; i < 10; i++)
        {
            await store.UpdateBeliefAsync($"agent-{i}", "CodeGeneration", success: true);
        }

        await Assert.That(store.CachedBeliefCount).IsEqualTo(10);
        var byCategory = await store.GetBeliefsForCategoryAsync("CodeGeneration");
        await Assert.That(byCategory.Value.Count).IsEqualTo(10);
    }

    /// <summary>
    /// Verifies that <see cref="InMemoryBeliefStore"/> continues to support concurrent updates
    /// and subsequent queries when evictions occur under bounded capacity.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Store_ConcurrentUpdatesWithSmallCapacity_MaintainsBoundedInvariant()
    {
        var options = new InMemoryBeliefStoreOptions
        {
            UseBoundedCache = true,
            MaxCapacity = 8,
        };
        var store = new InMemoryBeliefStore(
            NullLogger<InMemoryBeliefStore>.Instance,
            Options.Create(options));

        var tasks = Enumerable.Range(0, 64)
            .Select(async i =>
            {
                await store.UpdateBeliefAsync($"agent-{i}", $"cat-{i % 4}", success: i % 2 == 0);
                await store.SaveBeliefAsync(AgentBelief.CreatePrior($"saved-{i}", "cat-0"));
            });

        await Task.WhenAll(tasks);

        await Assert.That(store.CachedBeliefCount).IsLessThanOrEqualTo(8);
    }
}
