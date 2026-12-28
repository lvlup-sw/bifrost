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
/// Verifies <see cref="TrackedLoopOwner"/> generation-fenced lifecycle management
/// and <see cref="BatchDrainRunner.ForEachIsolatedAsync{T}"/> per-item poison isolation.
/// </summary>
public sealed class LifecycleAndDrainTests
{
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(30);

    [Test]
    public async Task RepeatedShutdownPreservesTheProducersCancellationToken()
    {
        using var source = new CancellationTokenSource();
        await source.CancelAsync();
        TaskCompletionSource? shutdown = null;
        var first = TrackedLoopOwner.StopOnceAsync(ref shutdown, source.Token, static token => Task.FromCanceled(token));
        var second = TrackedLoopOwner.StopOnceAsync(ref shutdown, 0, static _ => throw new InvalidOperationException());

        await Assert.That(ReferenceEquals(first, second)).IsTrue();
        var error = await Assert.That(() => second.WaitAsync(WaitLimit)).Throws<OperationCanceledException>();
        await Assert.That(error!.CancellationToken).IsEqualTo(source.Token);
        await Assert.That(first.IsCanceled).IsTrue();
    }

    [Test]
    public async Task RepeatedShutdownRetainsEveryExceptionFromTheDrain()
    {
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource? shutdown = null;
        var first = TrackedLoopOwner.StopOnceAsync(ref shutdown, pending, static signal => signal.Task);
        var second = TrackedLoopOwner.StopOnceAsync(ref shutdown, 0, static _ => throw new InvalidOperationException());
        var fault = new ArgumentException("first");
        var other = new InvalidOperationException("second");
        pending.SetException([fault, other]);

        await Assert.That(ReferenceEquals(first, second)).IsTrue();
        var thrown = await Assert.That(() => second.WaitAsync(WaitLimit)).Throws<ArgumentException>();
        await Assert.That(ReferenceEquals(fault, thrown)).IsTrue();
        var failures = first.Exception ?? throw new InvalidOperationException("Missing drain failures.");
        await Assert.That(failures.InnerExceptions.Count).IsEqualTo(2);
        await Assert.That(ReferenceEquals(failures.InnerExceptions[1], other)).IsTrue();
    }

    [Test]
    public async Task AShutdownPublishesItsWaitBeforeItEntersUserCode()
    {
        TaskCompletionSource? stopping = null;
        Task? reentrant = null;
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = TrackedLoopOwner.StopOnceAsync(ref stopping, pending, signal =>
        {
            reentrant = TrackedLoopOwner.StopOnceAsync(ref stopping, signal, static _ => throw new InvalidOperationException());
            return signal.Task;
        });
        var second = TrackedLoopOwner.StopOnceAsync(ref stopping, pending, static _ => throw new InvalidOperationException());
        await Assert.That(ReferenceEquals(first, reentrant)).IsTrue();
        await Assert.That(ReferenceEquals(first, second)).IsTrue();
        await Assert.That(first.IsCompleted).IsFalse();
        pending.SetException(new ArgumentException("shutdown failure"));
        await Assert.That(() => first.WaitAsync(WaitLimit)).Throws<ArgumentException>();
        await Assert.That(() => second.WaitAsync(WaitLimit)).Throws<ArgumentException>();
    }

    [Test]
    public async Task InlineStartPublishesBeforeAReentrantStopAndPreservesAProducerFault()
    {
        var owner = new TrackedLoopOwner();
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? stopped = null;
        bool admitted = owner.TryStartInline(completion, pending =>
        {
            stopped = owner.DisposeAsync().AsTask();
            return pending.Task;
        }, CancellationToken.None);
        var stopping = stopped ?? throw new InvalidOperationException("The producer should have started inline.");
        bool wasWaiting = !stopping.IsCompleted;
        bool acceptedLate = owner.TryStartInline(0, static _ => Task.CompletedTask, CancellationToken.None);
        completion.SetException(new ArgumentException("grant failure"));
        await Assert.That(admitted).IsTrue();
        await Assert.That(wasWaiting).IsTrue();
        await Assert.That(acceptedLate).IsFalse();
        await Assert.That(() => stopping.WaitAsync(WaitLimit)).Throws<ArgumentException>();
        await Assert.That(() => owner.DisposeAsync().AsTask()).Throws<ArgumentException>();
    }

    [Test]
    public async Task CancelledInlineWorkCannotEnterOrCreateAGeneration()
    {
        await using var owner = new TrackedLoopOwner();
        bool admitted = owner.TryStartInline(0, static _ => throw new InvalidOperationException(), new CancellationToken(true));
        await Assert.That(admitted).IsFalse();
        await Assert.That(owner.Generation).IsEqualTo(0L);
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(0);
    }

    [Test]
    public async Task EveryKernelStopWaitsForTheRetryRegisteredAfterCancellation()
    {
        await using var generation = new EmbeddedWorkflowKernelService.KernelGeneration();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var retry = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        generation.Track(first.Task);
        var stopping = generation.BeginStop();
        var concurrent = generation.DisposeAsync().AsTask();
        bool cancelled = generation.Token.IsCancellationRequested;
        bool rejected = !generation.Run(static () => Task.CompletedTask);
        generation.Track(retry.Task);
        first.SetResult();
        bool allWaiting = !stopping.IsCompleted && !concurrent.IsCompleted && !generation.DrainAsync().IsCompleted;
        retry.SetResult();
        await Task.WhenAll(stopping, concurrent, generation.DrainAsync());
        await Assert.That(allWaiting).IsTrue();
        await Assert.That(cancelled).IsTrue();
        await Assert.That(rejected).IsTrue();
        await Assert.That(generation.DetachedCount).IsEqualTo(0);
    }

    [Test]
    public async Task ADrainIncludesTheRetryRegisteredByItsLastOperation()
    {
        await using var owner = new TrackedLoopOwner();
        var initial = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var retry = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        owner.TrackPending(initial.Task);
        await Assert.That(ReferenceEquals(initial.Task, owner.WhenAllAsync())).IsTrue();
        var drain = owner.DrainAsync();
        owner.TrackPending(retry.Task);
        initial.SetResult();
        await Assert.That(drain.IsCompleted).IsFalse();
        retry.SetResult();
        await drain;
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(0);
    }

    [Test]
    public async Task DrainReportsAFailedRetryThatFinishedBeforeItsParent()
    {
        var owner = new TrackedLoopOwner();
        var parent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        owner.TrackPending(parent.Task);
        var drain = owner.DrainAsync();
        owner.TrackPending(Task.FromException(new InvalidOperationException("retry failed")));
        parent.SetResult();
        await Assert.That(() => drain.WaitAsync(WaitLimit)).Throws<InvalidOperationException>();
        await Assert.That(() => owner.DisposeAsync().AsTask()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task SynchronousDisposalFailureDoesNotSkipOrAbandonLaterOwners()
    {
        var last = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var drain = TrackedLoopOwner.DisposeAllAsync<DisposableProbe>([new(null), new(last)]);
        await Assert.That(drain.IsCompleted).IsFalse();
        last.SetResult();
        await Assert.That(() => drain.WaitAsync(WaitLimit)).Throws<InvalidOperationException>();
    }

    private sealed class DisposableProbe(TaskCompletionSource? close) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => close is null
            ? throw new InvalidOperationException("synchronous disposal failure")
            : new ValueTask(close.Task);
    }

    [Test]
    public async Task PublishedRunKeepsTheProducersCancellationAndFailures()
    {
        using var source = new CancellationTokenSource();
        await source.CancelAsync();
        var cancelled = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        TrackedLoopOwner.Publish(cancelled, Task.FromCanceled<int>(source.Token));
        var error = await Assert.That(() => cancelled.Task.WaitAsync(WaitLimit)).Throws<OperationCanceledException>();
        await Assert.That(error!.CancellationToken).IsEqualTo(source.Token);

        var pending = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var observed = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        TrackedLoopOwner.Publish(observed, pending.Task);
        pending.SetException(new InvalidOperationException("child failed"));
        await Assert.That(() => observed.Task.WaitAsync(WaitLimit)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task TrackedLoopOwner_ReclaimsSuccessesAndDrainsPendingWork()
    {
        await using var owner = new TrackedLoopOwner();
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        owner.TrackPending(pending.Task);
        for (int i = 0; i < 200; i++)
        {
            owner.TrackPending(Task.CompletedTask);
        }

        await owner.StartLoop(static _ => Task.CompletedTask);
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(1);
        var draining = owner.StopAsync();
        await Assert.That(draining.IsCompleted).IsFalse();
        pending.SetResult();
        await draining;
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(0);
    }

    [Test]
    public async Task TrackedLoopOwner_ARetainedFaultStopsAdmissionBelowCapacity()
    {
        var admission = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);

        await Assert.That(() => AdmitAfterFaultAsync(admission)).Throws<InvalidOperationException>()
            .Because("the disposal still reports the fault");

        await Assert.That((await admission.Task).Exception?.InnerException).IsTypeOf<InvalidOperationException>()
            .Because("a free slot must not hide the retained fault");
    }

    /// <summary>Reports the outcome of the admission on its own, so only the disposal of the owner can fail the returned task.</summary>
    private static async Task AdmitAfterFaultAsync(TaskCompletionSource<Task> admission)
    {
        await using var owner = new TrackedLoopOwner();
        var active = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        owner.TrackPending(active.Task);
        owner.TrackPending(Task.CompletedTask);
        await owner.WaitForCapacityAsync(3);
        owner.TrackPending(Task.FromException(new InvalidOperationException("retained")));
        var next = owner.WaitForCapacityAsync(3).AsTask();
        await next.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        active.SetResult();
        admission.SetResult(next);
    }

    [Test]
    public async Task TrackedLoopOwner_PruningRetainsFaultsForEveryDrain()
    {
        var stopped = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);

        await Assert.That(() => DrainFaultedGenerationAsync(stopped)).Throws<InvalidOperationException>()
            .Because("the disposal drains the same generation and reports its fault again");

        await Assert.That(stopped.Task.IsCompletedSuccessfully).IsTrue();
        await Assert.That(await stopped.Task).IsTypeOf<InvalidOperationException>()
            .Because("the stop reports the fault that the pruning retained");
    }

    /// <summary>Reports the outcome of the stop on its own, so only the disposal of the owner can fail the returned task.</summary>
    private static async Task DrainFaultedGenerationAsync(TaskCompletionSource<Exception?> stopped)
    {
        await using var owner = new TrackedLoopOwner();
        owner.TrackPending(Task.FromException(new InvalidOperationException("drain failure")));
        for (int i = 0; i < 200; i++)
        {
            owner.TrackPending(Task.CompletedTask);
        }

        var stopping = owner.StopAsync();
        await stopping.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        stopped.SetResult(stopping.Exception?.InnerException);
    }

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
    public async Task TrackedLoopOwner_ConcurrentStopAndDisposeAwaitTheSameWorkers()
    {
        await using var owner = new TrackedLoopOwner();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var leave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = owner.StartLoop((Entered: entered, Leave: leave), static async (state, token) =>
        {
            state.Entered.TrySetResult();
            await state.Leave.Task.WaitAsync(WaitLimit);
            if (!token.IsCancellationRequested)
            {
                throw new InvalidOperationException("Stop did not cancel the admitted generation.");
            }
        });

        await entered.Task;
        var firstStop = owner.StopAsync();
        var secondStop = owner.DisposeAsync();
        bool stoppedEarly = firstStop.IsCompleted || secondStop.IsCompleted;
        leave.TrySetResult();
        await Task.WhenAll(worker, firstStop, secondStop.AsTask());
        await Assert.That(stoppedEarly).IsFalse();
        await Assert.That(owner.ActiveLoopCount).IsEqualTo(0);
        await Assert.That(() => owner.StartLoop(static _ => Task.CompletedTask)).Throws<ObjectDisposedException>();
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
        await Assert.That(faults).Count().IsEqualTo(1);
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

    private static async Task WaitUntilCanceledAsync(CancellationToken ct)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = ct.Register(static state => ((TaskCompletionSource)state!).TrySetCanceled(), tcs);
        await tcs.Task;
    }
}
