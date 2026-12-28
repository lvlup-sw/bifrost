// =============================================================================
// <copyright file="LifecycleAndDrainTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;
using Bifrost.Durable.Workflow;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Verifies Layer 4 <see cref="TrackedLoopOwner"/> generation-fenced lifecycle management
/// and <see cref="BatchDrainRunner.ForEachIsolatedAsync{T}"/> per-item poison isolation.
/// </summary>
public sealed class LifecycleAndDrainTests
{
    [Test]
    public async Task TrackedLoopOwner_IncrementsGeneration_AndAwaitsCompletionOnStopAndDispose()
    {
        await using var owner = new TrackedLoopOwner();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);

        _ = owner.StartLoop(async ct =>
        {
            long gen = owner.Generation;
            started.TrySetResult();
            try
            {
                await WaitUntilCanceledAsync(ct);
            }
            catch (OperationCanceledException)
            {
                canceled.TrySetResult(gen);
            }
        });

        await started.Task;
        await Assert.That(owner.Generation).IsEqualTo(1L);
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(1);

        await owner.StopAsync();
        await Assert.That(await canceled.Task).IsEqualTo(1L);
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(0);

        await owner.StartLoop(_ => Task.CompletedTask);
        await Assert.That(owner.Generation).IsEqualTo(2L);
        await owner.StopAsync();
    }

    [Test]
    public async Task TrackedLoopOwner_StopAsync_CancelsAllConcurrentLoopsInSameGeneration()
    {
        await using var owner = new TrackedLoopOwner();
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int canceledCount = 0;

        _ = owner.StartLoop(async ct =>
        {
            firstEntered.TrySetResult();
            try
            {
                await WaitUntilCanceledAsync(ct);
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref canceledCount);
            }
        });

        _ = owner.StartLoop(async ct =>
        {
            secondEntered.TrySetResult();
            try
            {
                await WaitUntilCanceledAsync(ct);
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref canceledCount);
            }
        });

        await Task.WhenAll(firstEntered.Task, secondEntered.Task);
        await Assert.That(owner.Generation).IsEqualTo(1L);
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(2);

        await owner.StopAsync();
        await Assert.That(canceledCount).IsEqualTo(2);
    }

    [Test]
    public async Task BatchDrainRunner_IsolatesPoisonItems_AndContinuesProcessingHealthyItems()
    {
        var items = new[] { 1, 2, 3, 4, 5 };
        var succeeded = new List<int>();
        var faults = new List<(int Item, string Message)>();

        var (okCount, failCount) = await BatchDrainRunner.ForEachIsolatedAsync(
            items,
            (item, _) =>
            {
                if (item == 3)
                {
                    throw new InvalidOperationException("poison item 3");
                }

                succeeded.Add(item);
                return ValueTask.CompletedTask;
            },
            (item, ex) => faults.Add((item, ex.Message)),
            CancellationToken.None);

        await Assert.That(okCount).IsEqualTo(4);
        await Assert.That(failCount).IsEqualTo(1);
        await Assert.That(succeeded).IsEquivalentTo([1, 2, 4, 5]);
        await Assert.That(faults).HasCount().EqualTo(1);
        await Assert.That(faults[0].Item).IsEqualTo(3);
        await Assert.That(faults[0].Message).IsEqualTo("poison item 3");
    }

    [Test]
    public async Task BatchDrainRunner_PropagatesCallerCancellation_WithoutSwallowingAsItemFault()
    {
        using var cts = new CancellationTokenSource();
        var items = new[] { 1, 2, 3 };
        var faults = new List<int>();

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await BatchDrainRunner.ForEachIsolatedAsync(
                items,
                (item, ct) =>
                {
                    if (item == 2)
                    {
                        cts.Cancel();
                        ct.ThrowIfCancellationRequested();
                    }

                    return ValueTask.CompletedTask;
                },
                (item, _) => faults.Add(item),
                cts.Token));

        await Assert.That(faults).IsEmpty();
    }

    private static Task WaitUntilCanceledAsync(CancellationToken ct)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ct.Register(() => tcs.TrySetCanceled(ct));
        return tcs.Task;
    }
}
