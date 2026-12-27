// =============================================================================
// <copyright file="AgentSelectorConcurrencyTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Abstractions;
using Bifrost.Infrastructure.Selection;
using Bifrost.Primitives;
using Bifrost.Selection;

namespace Bifrost.Infrastructure.Tests.Selection;

/// <summary>
/// Concurrent stress, non-hanging, reproducibility, and async belief-fetch tests
/// for <see cref="ThompsonSamplingAgentSelector"/> and <see cref="ContextualAgentSelector"/>.
/// </summary>
[Property("Category", "Unit")]
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class AgentSelectorConcurrencyTests
{
    private const int DefaultIterationsPerWorker = 20_000;
    private static readonly TimeSpan StressTimeout = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Verifies that concurrent calls against a single seeded or unseeded
    /// <see cref="ThompsonSamplingAgentSelector"/> instance complete within timeout
    /// without PRNG corruption hangs and return valid finite theta samples.
    /// </summary>
    /// <param name="seed">Optional RNG seed; null exercises the unseeded path.</param>
    /// <param name="concurrency">Number of concurrent worker tasks.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(42, 8)]
    [Arguments(1337, 16)]
    [Arguments(null, 8)]
    public async Task ThompsonSamplingAgentSelector_ConcurrentSelect_CompletesWithoutHanging(int? seed, int concurrency)
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ThompsonSamplingAgentSelector(
            beliefStore,
            new TaskCategoryClassifier(),
            NullLogger<ThompsonSamplingAgentSelector>.Instance,
            randomSeed: seed);

        await RunConcurrentStressAsync(selector, seed, concurrency, DefaultIterationsPerWorker);
    }

    /// <summary>
    /// Verifies that concurrent calls against a single seeded or unseeded
    /// <see cref="ContextualAgentSelector"/> instance complete within timeout
    /// without PRNG corruption hangs and return valid finite theta samples.
    /// </summary>
    /// <param name="seed">Optional RNG seed; null exercises the unseeded path.</param>
    /// <param name="concurrency">Number of concurrent worker tasks.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(42, 8)]
    [Arguments(1337, 16)]
    [Arguments(null, 8)]
    public async Task ContextualAgentSelector_ConcurrentSelect_CompletesWithoutHanging(int? seed, int concurrency)
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var selector = new ContextualAgentSelector(
            beliefStore,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: seed);

        await RunConcurrentStressAsync(selector, seed, concurrency, DefaultIterationsPerWorker);
    }

    /// <summary>
    /// Verifies that concurrent calls against a single seeded selector backed by an
    /// asynchronous <see cref="IBeliefStore"/> complete without hanging.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Selectors_ConcurrentAsyncBeliefStore_CompleteWithoutHanging()
    {
        var asyncStore = new YieldingBeliefStore();
        var thompson = new ThompsonSamplingAgentSelector(
            asyncStore,
            new TaskCategoryClassifier(),
            NullLogger<ThompsonSamplingAgentSelector>.Instance,
            randomSeed: 42);
        var contextual = new ContextualAgentSelector(
            asyncStore,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: 42);

        await RunConcurrentStressAsync(thompson, 42, 8, 2_000);
        await RunConcurrentStressAsync(contextual, 42, 8, 2_000);
    }

    /// <summary>
    /// Verifies that two <see cref="ContextualAgentSelector"/> instances created with the same seed
    /// produce identical sequential selection sequences.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ContextualAgentSelector_SameSeed_ProducesIdenticalSequentialResults()
    {
        var store = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var extractor = new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance);
        var priorFactory = new DefaultBeliefPriorFactory();

        var selector1 = new ContextualAgentSelector(store, extractor, priorFactory, randomSeed: 42);
        var selector2 = new ContextualAgentSelector(store, extractor, priorFactory, randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "repro-step",
            TaskDescription = "Implement a parser for binary data",
            AvailableAgents = ["agent-1", "agent-2", "agent-3", "agent-4"],
        };

        for (var i = 0; i < 20; i++)
        {
            var r1 = await selector1.SelectAgentAsync(context);
            var r2 = await selector2.SelectAgentAsync(context);
            await Assert.That(r1.IsSuccess).IsTrue();
            await Assert.That(r2.IsSuccess).IsTrue();
            await Assert.That(r1.Value.SelectedAgentId).IsEqualTo(r2.Value.SelectedAgentId);
            await Assert.That(r1.Value.SampledTheta).IsEqualTo(r2.Value.SampledTheta);
        }
    }

    /// <summary>
    /// Verifies that <see cref="ContextualAgentSelector"/> batches pending asynchronous
    /// belief fetches concurrently across candidates.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ContextualAgentSelector_MultipleCandidates_FetchesBeliefsConcurrently()
    {
        string[] agents = ["agent-1", "agent-2", "agent-3", "agent-4", "agent-5"];
        var gatedStore = new ConcurrencyTrackingBeliefStore(expectedConcurrentFetches: agents.Length, TimeSpan.FromSeconds(5));
        var selector = new ContextualAgentSelector(
            gatedStore,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: 42);

        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "parallel-fetch-step",
            TaskDescription = "Implement a sorting algorithm",
            AvailableAgents = agents,
        };

        var selectTask = selector.SelectAgentAsync(context);
        try
        {
            await gatedStore.AllStarted.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(gatedStore.MaxConcurrentFetches).IsEqualTo(agents.Length);
        }
        finally
        {
            gatedStore.Release();
        }

        var result = await selectTask.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(result.IsSuccess).IsTrue();
    }

    private static async Task RunConcurrentStressAsync(
        IAgentSelector selector,
        int? seed,
        int concurrency,
        int iterationsPerWorker)
    {
        var context = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "stress-step",
            TaskDescription = "Implement a concurrent data structure",
            AvailableAgents = ["agent-1", "agent-2", "agent-3", "agent-4", "agent-5", "agent-6", "agent-7", "agent-8"],
        };

        long completedIterations = 0;
        long invalidSamples = 0;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var token = cts.Token;

        var workers = new Task[concurrency];
        for (var w = 0; w < concurrency; w++)
        {
            workers[w] = Task.Run(async () =>
            {
                await gate.Task.WaitAsync(token);
                for (var i = 0; i < iterationsPerWorker; i++)
                {
                    token.ThrowIfCancellationRequested();
                    var selection = await selector.SelectAgentAsync(context, token);
                    if (!selection.IsSuccess
                        || !double.IsFinite(selection.Value.SampledTheta)
                        || selection.Value.SampledTheta < 0.0
                        || selection.Value.SampledTheta > 1.0)
                    {
                        Interlocked.Increment(ref invalidSamples);
                    }

                    Interlocked.Increment(ref completedIterations);
                }
            });
        }

        var allTask = Task.WhenAll(workers);
        var timeout = TestTiming.Deadline(StressTimeout);
        var sw = Stopwatch.StartNew();
        gate.SetResult();
        var finished = await Task.WhenAny(allTask, Task.Delay(timeout, token));
        sw.Stop();
        await cts.CancelAsync();

        var expectedTotal = (long)concurrency * iterationsPerWorker;
        var observed = Interlocked.Read(ref completedIterations);
        await Assert.That(finished == allTask)
            .IsTrue()
            .Because(
                $"{selector.GetType().Name} hung under concurrency={concurrency}, seed={seed?.ToString() ?? "null"}: "
                + $"completed {observed}/{expectedTotal} iterations in {sw.ElapsedMilliseconds}ms.");

        await allTask;
        await Assert.That(Interlocked.Read(ref invalidSamples)).IsEqualTo(0);
        await Assert.That(observed).IsEqualTo(expectedTotal);
    }

    private sealed class YieldingBeliefStore : IBeliefStore
    {
        public async ValueTask<Result<AgentBelief>> GetBeliefAsync(
            string agentId,
            string taskCategory,
            CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            return Result<AgentBelief>.Success(AgentBelief.CreatePrior(agentId, taskCategory));
        }

        public ValueTask<Result<Unit>> UpdateBeliefAsync(
            string agentId,
            string taskCategory,
            bool success,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<Unit>.Success(Unit.Value));

        public ValueTask<Result<Unit>> SaveBeliefAsync(
            AgentBelief belief,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<Unit>.Success(Unit.Value));

        public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
            string taskCategory,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));

        public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
            string agentId,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
    }

    private sealed class ConcurrencyTrackingBeliefStore(int expectedConcurrentFetches, TimeSpan timeout) : IBeliefStore
    {
        private readonly TaskCompletionSource allStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource releaseGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int currentFetches;
        private int maxFetches;

        public Task AllStarted => this.allStarted.Task;

        public int MaxConcurrentFetches => Volatile.Read(ref this.maxFetches);

        public void Release() => this.releaseGate.TrySetResult();

        public async ValueTask<Result<AgentBelief>> GetBeliefAsync(
            string agentId,
            string taskCategory,
            CancellationToken cancellationToken = default)
        {
            var current = Interlocked.Increment(ref this.currentFetches);
            int observed;
            do
            {
                observed = Volatile.Read(ref this.maxFetches);
                if (current <= observed)
                {
                    break;
                }
            }
            while (Interlocked.CompareExchange(ref this.maxFetches, current, observed) != observed);

            if (current >= expectedConcurrentFetches)
            {
                this.allStarted.TrySetResult();
            }

            try
            {
                await this.releaseGate.Task.WaitAsync(timeout, cancellationToken);
                return Result<AgentBelief>.Success(AgentBelief.CreatePrior(agentId, taskCategory));
            }
            finally
            {
                Interlocked.Decrement(ref this.currentFetches);
            }
        }

        public ValueTask<Result<Unit>> UpdateBeliefAsync(
            string agentId,
            string taskCategory,
            bool success,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<Unit>.Success(Unit.Value));

        public ValueTask<Result<Unit>> SaveBeliefAsync(
            AgentBelief belief,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<Unit>.Success(Unit.Value));

        public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
            string taskCategory,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));

        public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
            string agentId,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
    }
}
