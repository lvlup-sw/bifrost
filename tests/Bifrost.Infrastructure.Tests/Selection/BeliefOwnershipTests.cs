// =============================================================================
// <copyright file="BeliefOwnershipTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Abstractions;
using Bifrost.Infrastructure.Selection;
using Bifrost.Primitives;
using Bifrost.Selection;

using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

using NSubstitute;

namespace Bifrost.Infrastructure.Tests.Selection;

public sealed class BeliefOwnershipTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SynchronousLaunchFailureDrainsEarlierQueriesAndKeepsItsPrecedence(bool contextual)
    {
        var pending = new TaskCompletionSource<Result<AgentBelief>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var store = Substitute.For<IBeliefStore>();
        store.GetBeliefAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => call.ArgAt<string>(0) == "first"
                ? new ValueTask<Result<AgentBelief>>(pending.Task)
                : throw new InvalidOperationException("launch failed"));

        IAgentSelector selector = contextual
            ? new ContextualAgentSelector(
                store,
                new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
                new DefaultBeliefPriorFactory())
            : new ThompsonSamplingAgentSelector(
                store,
                new TaskCategoryClassifier(),
                NullLogger<ThompsonSamplingAgentSelector>.Instance);

        var selection = selector.SelectAgentAsync(new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "select",
            TaskDescription = "Implement sorting",
            AvailableAgents = ["first", "second"],
        });
        var waitingForFirst = !selection.IsCompleted;
        pending.SetException(new IOException("earlier request failed while draining"));

        var error = await Assert.That(() => selection.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5))))
            .Throws<InvalidOperationException>();
        await Assert.That(error!.Message).IsEqualTo("launch failed");
        await Assert.That(waitingForFirst).IsTrue();
    }

    [Test]
    public async Task CanceledWaiterDoesNotReleaseTheActiveWriterOrBlockTheNextUpdate()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var provider = services.BuildServiceProvider();
        var cache = new PendingFirstWriteCache(provider.GetRequiredService<HybridCache>());
        var store = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance, null, cache);
        var first = store.UpdateBeliefAsync("agent", "category", true).AsTask();
        await cache.FirstWriteStarted.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));

        using var source = new CancellationTokenSource();
        var waiter = store.UpdateBeliefAsync("agent", "category", false, source.Token).AsTask();
        await source.CancelAsync();
        var next = store.UpdateBeliefAsync("agent", "category", true).AsTask();
        var waitingForFirst = !next.IsCompleted;
        cache.AllowFirstWrite.SetResult();

        await Task.WhenAll(first, next).WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        await ((Task)waiter).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await Assert.That(waiter.IsCanceled).IsTrue();
        await Assert.That(waitingForFirst).IsTrue();
        var belief = await store.GetBeliefAsync("agent", "category");
        await Assert.That(belief.Value.ObservationCount).IsEqualTo(2);
        await Assert.That(belief.Value.Alpha).IsEqualTo(AgentBelief.DefaultPriorAlpha + 2);
    }

    private sealed class PendingFirstWriteCache(HybridCache inner) : HybridCache
    {
        public TaskCompletionSource FirstWriteStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowFirstWrite { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ValueTask<T> GetOrCreateAsync<TState, T>(
            string key,
            TState state,
            Func<TState, CancellationToken, ValueTask<T>> factory,
            HybridCacheEntryOptions? options = null,
            IEnumerable<string>? tags = null,
            CancellationToken cancellationToken = default) =>
            inner.GetOrCreateAsync(key, state, factory, options, tags, cancellationToken);

        public override async ValueTask SetAsync<T>(
            string key,
            T value,
            HybridCacheEntryOptions? options = null,
            IEnumerable<string>? tags = null,
            CancellationToken cancellationToken = default)
        {
            if (FirstWriteStarted.TrySetResult())
            {
                await AllowFirstWrite.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)), cancellationToken);
            }

            await inner.SetAsync(key, value, options, tags, cancellationToken);
        }

        public override ValueTask RemoveAsync(string key, CancellationToken cancellationToken = default) =>
            inner.RemoveAsync(key, cancellationToken);

        public override ValueTask RemoveByTagAsync(string tag, CancellationToken cancellationToken = default) =>
            inner.RemoveByTagAsync(tag, cancellationToken);
    }
}
