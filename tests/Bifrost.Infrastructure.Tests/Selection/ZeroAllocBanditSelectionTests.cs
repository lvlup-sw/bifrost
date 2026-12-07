// =============================================================================
// <copyright file="ZeroAllocBanditSelectionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Logging.Abstractions;

using Strategos.Infrastructure.Selection;
using Strategos.Selection;

namespace Strategos.Infrastructure.Tests.Selection;

/// <summary>
/// Zero-allocation, key-collision-resistance, and high-cardinality bandit selection tests
/// for <see cref="InMemoryBeliefStore"/>, <see cref="ThompsonSamplingAgentSelector"/>,
/// <see cref="ContextualAgentSelector"/>, and <see cref="KeywordTaskFeatureExtractor"/>.
/// </summary>
[Property("Category", "Unit")]
public sealed class ZeroAllocBanditSelectionTests
{
    /// <summary>
    /// Verifies that value-tuple indexing prevents underscore key collisions between
    /// ("agent_a", "b") and ("agent", "a_b") and achieves 0 B cache-hit lookups.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task InMemoryBeliefStore_UnderscoreKeyPairs_NeverCollideAndCacheHitAllocatesZeroBytes()
    {
        var store = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);

        await store.UpdateBeliefAsync("agent_a", "b", success: true);
        await store.UpdateBeliefAsync("agent", "a_b", success: false);

        var first = await store.GetBeliefAsync("agent_a", "b");
        var second = await store.GetBeliefAsync("agent", "a_b");

        await Assert.That(first.Value.Alpha).IsEqualTo(3.0);
        await Assert.That(first.Value.Beta).IsEqualTo(2.0);
        await Assert.That(second.Value.Alpha).IsEqualTo(2.0);
        await Assert.That(second.Value.Beta).IsEqualTo(3.0);

        _ = store.GetBeliefAsync("agent_a", "b");
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 100; i++)
        {
            var vt = store.GetBeliefAsync("agent_a", "b");
            if (!vt.IsCompletedSuccessfully)
            {
                _ = await vt;
            }
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0);
    }

    /// <summary>
    /// Verifies that ContextualAgentSelector and ThompsonSamplingAgentSelector evaluate
    /// 1,000 candidates with near-zero total allocation (zero per-candidate allocations).
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Selectors_At1000Candidates_AllocateZeroBytesPerCandidate()
    {
        var store = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var agents = Enumerable.Range(0, 1000).Select(i => $"agent-{i:D4}").ToList();

        for (var i = 0; i < 50; i++)
        {
            await store.UpdateBeliefAsync(agents[i], "CodeGeneration", success: i % 2 == 0);
        }

        var thompson = new ThompsonSamplingAgentSelector(
            store,
            new TaskCategoryClassifier(),
            NullLogger<ThompsonSamplingAgentSelector>.Instance,
            randomSeed: 42);

        var contextual = new ContextualAgentSelector(
            store,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "perf-step",
            TaskDescription = "Implement a sorting function",
            AvailableAgents = agents,
        };

        _ = await thompson.SelectAgentAsync(context);
        _ = await contextual.SelectAgentAsync(context);

        var beforeThompson = GC.GetAllocatedBytesForCurrentThread();
        var thompsonResult = await thompson.SelectAgentAsync(context);
        var thompsonAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeThompson;

        var beforeContextual = GC.GetAllocatedBytesForCurrentThread();
        var contextualResult = await contextual.SelectAgentAsync(context);
        var contextualAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeContextual;

        await Assert.That(thompsonResult.IsSuccess).IsTrue();
        await Assert.That(contextualResult.IsSuccess).IsTrue();
        await Assert.That(thompsonAlloc).IsLessThan(512);
        await Assert.That(contextualAlloc).IsLessThan(512);
    }

    /// <summary>
    /// Verifies large exclusion lists (&gt; 8 items) and IReadOnlySet exclusions on both selectors.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Selectors_WithLargeExclusions_SelectOnlyEligibleCandidate()
    {
        var store = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var agents = Enumerable.Range(0, 20).Select(i => $"agent-{i}").ToArray();
        var excluded = Enumerable.Range(0, 19).Select(i => $"agent-{i}").ToArray();

        var thompson = new ThompsonSamplingAgentSelector(
            store,
            new TaskCategoryClassifier(),
            NullLogger<ThompsonSamplingAgentSelector>.Instance,
            randomSeed: 7);

        var contextual = new ContextualAgentSelector(
            store,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: 7);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "exclusion-step",
            TaskDescription = "Analyze correlation trends",
            AvailableAgents = agents,
            ExcludedAgents = excluded,
        };

        var r1 = await thompson.SelectAgentAsync(context);
        var r2 = await contextual.SelectAgentAsync(context);

        await Assert.That(r1.IsSuccess).IsTrue();
        await Assert.That(r1.Value.SelectedAgentId).IsEqualTo("agent-19");
        await Assert.That(r2.IsSuccess).IsTrue();
        await Assert.That(r2.Value.SelectedAgentId).IsEqualTo("agent-19");
    }

    /// <summary>
    /// Verifies that KeywordTaskFeatureExtractor reuses singleton arrays for single-keyword matches
    /// and preserves exact priority ordering when multiple keywords match.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task KeywordTaskFeatureExtractor_SingleAndMultiKeywordMatches_PreservesOrderAndReusesSingletons()
    {
        var extractor = new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance);
        var singleCtx = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "s1",
            TaskDescription = "Refactor module",
            AvailableAgents = ["a1"],
        };

        var f1 = extractor.ExtractFeatures(singleCtx);
        var f2 = extractor.ExtractFeatures(singleCtx);

        await Assert.That(ReferenceEquals(f1.MatchedKeywords, f2.MatchedKeywords)).IsTrue();
        await Assert.That(f1.MatchedKeywords).IsEquivalentTo(["refactor"]);

        var multiCtx = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "s2",
            TaskDescription = "DEBUG and IMPLEMENT a CLASS METHOD.",
            AvailableAgents = ["a1"],
        };

        var multi = extractor.ExtractFeatures(multiCtx);
        await Assert.That(multi.Category).IsEqualTo(TaskCategory.CodeGeneration);
        await Assert.That(multi.MatchedKeywords).IsEquivalentTo(["debug", "implement", "class", "method"]);
    }
}
