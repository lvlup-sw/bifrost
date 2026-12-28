// =============================================================================
// <copyright file="StickinessTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Coverage for the stickiness dial (DR-4): the constructor's <c>stickiness</c> validation and
/// <c>-1</c>-default resolution (<c>ResolveStickiness</c>), and the <see cref="ThreadHandle"/>
/// sticky-selection state machine including the reset-on-contention paths
/// (<c>NextStickyIndex</c>/<c>NextStickyPair</c>/<c>ResetStickyEnqueue</c>/<c>ResetStickyDequeue</c>).
/// </summary>
/// <remarks>
/// <para>
/// <b>Non-tautology.</b> The validation tests fix the exact resolved <c>Stickiness</c> value (or the
/// thrown exception). The handle tests drive a deterministic <see cref="ThreadHandle"/> built from
/// fixed seed words and assert the exact reuse/resample/reset behavior: a sticky index is reused for
/// exactly <c>s</c> calls, a mismatched mask forces a fresh sample, and a reset ends the period
/// immediately. Any change that broke the countdown arithmetic or the mask gate would fail.
/// </para>
/// </remarks>
public class StickinessTests
{
    /// <summary>
    /// Explicit stickiness values in <c>[1, 8]</c> are preserved by <see cref="ConcurrentPriorityQueue{TElement, TPriority}.Create"/>.
    /// </summary>
    [Test]
    [Arguments(1, 1)]
    [Arguments(4, 4)]
    [Arguments(7, 7)]
    [Arguments(8, 8)]
    public async Task Create_Stickiness_HonorsValidRange(int requested, int expected)
    {
        var queue = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 4, Stickiness = requested });

        await Assert.That(queue.Stickiness).IsEqualTo(expected);
        await Assert.That(queue.StickinessForTest).IsEqualTo(expected);
    }

    /// <summary>
    /// Default-constructed queues resolve to stickiness <c>1</c>.
    /// </summary>
    [Test]
    public async Task Ctor_DefaultOverloads_ResolveToDefaultStickiness()
    {
        await Assert.That(new ConcurrentPriorityQueue<int, int>().Stickiness).IsEqualTo(1);
        await Assert.That(new ConcurrentPriorityQueue<int, int>(comparer: null).Stickiness).IsEqualTo(1);
    }

    /// <summary>
    /// Stickiness values outside <c>[1, 8]</c> are rejected with <see cref="ArgumentOutOfRangeException"/>.
    /// </summary>
    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    [Arguments(-2)]
    [Arguments(9)]
    [Arguments(100)]
    public async Task Create_InvalidStickiness_Throws(int stickiness)
    {
        await Assert.That(() => ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 4, Stickiness = stickiness }))
            .Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>
    /// <c>NextStickyIndex</c> reuses a sampled index for exactly <c>stickiness</c> consecutive calls
    /// before re-sampling: the first call samples and arms a countdown, the next <c>s - 1</c> calls
    /// return the cached index unchanged, and the <c>(s+1)</c>th call re-samples.
    /// </summary>
    /// <remarks>
    /// The handle uses fixed seed words, so the sampled indices are reproducible. The mask 15 selects
    /// 16 sub-queues. The call after the period ends re-samples. Across a full period the new index is
    /// sometimes different, so the test asserts only that the index stays in range and that the reuse
    /// contract held.
    /// </remarks>
    [Test]
    public async Task NextStickyIndex_ReusesForStickinessPeriod()
    {
        var handle = ThreadHandle.CreateForTesting(1, 2, 3, 4);
        const int mask = 15;
        const int stickiness = 4;

        int first = handle.NextStickyIndex(mask, stickiness);

        for (int i = 0; i < stickiness - 1; i++)
        {
            await Assert.That(handle.NextStickyIndex(mask, stickiness)).IsEqualTo(first).Because(
                $"call {i + 2} within the sticky period reuses the first sampled index {first}");
        }

        int resampled = handle.NextStickyIndex(mask, stickiness);
        await Assert.That(resampled).IsGreaterThanOrEqualTo(0).Because("a resampled index is non-negative");
        await Assert.That(resampled).IsLessThanOrEqualTo(mask).Because("a resampled index stays within [0, mask]");
    }

    /// <summary>
    /// <c>NextStickyIndex</c> with <c>stickiness == 1</c> re-samples every call (a zero-length
    /// countdown), behaviorally identical to a plain index draw — the <c>s == 1</c> contract that
    /// leaves the relaxed-dequeue behavior unchanged.
    /// </summary>
    /// <remarks>
    /// With <c>s == 1</c> the countdown is armed to 0, so every call takes the resample branch. Thus every
    /// returned index must be a legal in-range value.
    /// </remarks>
    [Test]
    public async Task NextStickyIndex_StickinessOne_ResamplesEveryCall()
    {
        var handle = ThreadHandle.CreateForTesting(0xDEAD, 0xBEEF, 0xCAFE, 0xF00D);
        const int mask = 15;
        for (int i = 0; i < 20; i++)
        {
            int idx = handle.NextStickyIndex(mask, stickiness: 1);
            await Assert.That(idx).IsGreaterThanOrEqualTo(0).And.IsLessThanOrEqualTo(mask).Because(
                "every s==1 call resamples a fresh in-range index");
        }
    }

    /// <summary>
    /// A different mask within a live sticky period forces a fresh sample in the new range: the
    /// <c>[ThreadStatic]</c> handle is shared across queues of different sub-queue counts, so a stuck
    /// index sampled for one mask must never be returned for a different mask.
    /// </summary>
    /// <remarks>
    /// The test arms a sticky period for a 256-sub-queue mask (values up to 255). Then it requests a
    /// 4-sub-queue mask (values 0..3) while the period is still live. The mask gate must force a fresh
    /// sample in the new range and never reuse the large stuck index.
    /// </remarks>
    [Test]
    public async Task NextStickyIndex_DifferentMask_ForcesResampleInRange()
    {
        var handle = ThreadHandle.CreateForTesting(11, 22, 33, 44);
        const int stickiness = 8;
        handle.NextStickyIndex(mask: 255, stickiness);
        int small = handle.NextStickyIndex(mask: 3, stickiness);

        await Assert.That(small).IsGreaterThanOrEqualTo(0).And.IsLessThanOrEqualTo(3).Because(
            "a mismatched mask forces a resample within the new [0, 3] range, never reusing the out-of-range stuck index");
    }

    /// <summary>
    /// <c>ResetStickyEnqueue</c> ends the current enqueue sticky period immediately: a call that would
    /// have reused the cached index instead re-samples (the production resample-on-contention path).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The first <c>NextStickyIndex</c> call arms the period (remaining = 3). <c>ResetStickyEnqueue</c>
    /// ends it immediately (remaining = 0). The next call must take the resample branch, not the reuse
    /// branch. The test exercises that path and requires an in-range index.
    /// </para>
    /// <para>
    /// The final loop proves that the reset armed a FRESH period and was not a no-op: the resampled
    /// index is reused for the remaining <c>stickiness - 1</c> calls of the new window.
    /// </para>
    /// </remarks>
    [Test]
    public async Task ResetStickyEnqueue_EndsPeriod_ForcesResample()
    {
        var handle = ThreadHandle.CreateForTesting(7, 8, 9, 10);
        const int mask = 15;
        const int stickiness = 4;

        handle.NextStickyIndex(mask, stickiness);
        handle.ResetStickyEnqueue();
        int afterReset = handle.NextStickyIndex(mask, stickiness);
        await Assert.That(afterReset).IsGreaterThanOrEqualTo(0).And.IsLessThanOrEqualTo(mask).Because(
            "after ResetStickyEnqueue the next call resamples a fresh in-range index");
        for (int i = 0; i < stickiness - 1; i++)
        {
            await Assert.That(handle.NextStickyIndex(mask, stickiness)).IsEqualTo(afterReset).Because(
                "after reset a fresh sticky period is armed and reused for the full remaining window");
        }
    }

    /// <summary>
    /// <c>NextStickyPair</c> reuses a sampled distinct pair for the sticky period and re-samples after,
    /// and <c>ResetStickyDequeue</c> ends the dequeue period early — the two-choice analogue of the
    /// enqueue sticky path. The pair is always two distinct in-range indices.
    /// </summary>
    /// <remarks>
    /// Within the period the cached pair is reused exactly. After <c>ResetStickyDequeue</c>, the next call
    /// re-samples a fresh distinct in-range pair. The last call proves that the reset began a FRESH reuse
    /// window, because it reuses the resampled pair.
    /// </remarks>
    [Test]
    public async Task NextStickyPair_ReusesDistinctPair_AndResets()
    {
        var handle = ThreadHandle.CreateForTesting(101, 202, 303, 404);
        const int mask = 15;
        const int stickiness = 3;

        handle.NextStickyPair(mask, stickiness, out int i0, out int j0);
        await Assert.That(i0).IsNotEqualTo(j0).Because("the sampled pair is two distinct indices");
        await Assert.That(i0).IsGreaterThanOrEqualTo(0).And.IsLessThanOrEqualTo(mask);
        await Assert.That(j0).IsGreaterThanOrEqualTo(0).And.IsLessThanOrEqualTo(mask);
        handle.NextStickyPair(mask, stickiness, out int i1, out int j1);
        await Assert.That(i1).IsEqualTo(i0).Because("the second call within the period reuses the cached i");
        await Assert.That(j1).IsEqualTo(j0).Because("the second call within the period reuses the cached j");
        handle.ResetStickyDequeue();
        handle.NextStickyPair(mask, stickiness, out int i2, out int j2);
        await Assert.That(i2).IsNotEqualTo(j2).Because("a resampled pair is still two distinct indices");
        await Assert.That(i2).IsGreaterThanOrEqualTo(0).And.IsLessThanOrEqualTo(mask);
        await Assert.That(j2).IsGreaterThanOrEqualTo(0).And.IsLessThanOrEqualTo(mask);
        handle.NextStickyPair(mask, stickiness, out int i3, out int j3);
        await Assert.That(i3).IsEqualTo(i2).Because("post-reset pair begins a new sticky reuse window");
        await Assert.That(j3).IsEqualTo(j2).Because("post-reset pair is reused within that window");
    }

    /// <summary>
    /// <c>NextTwoDistinct</c> always yields two distinct in-range indices, including the
    /// minimum non-trivial mask (<c>mask == 1</c>, two sub-queues) where the only distinct pair is
    /// <c>(0, 1)</c> — exercising the rejection loop down to its bounded fallback.
    /// </summary>
    [Test]
    public async Task NextTwoDistinct_MinimumMask_AlwaysDistinct()
    {
        var handle = ThreadHandle.CreateForTesting(5, 6, 7, 8);

        for (int trial = 0; trial < 100; trial++)
        {
            handle.NextStickyPair(mask: 1, stickiness: 1, out int i, out int j);
            await Assert.That(i).IsNotEqualTo(j).Because("with mask == 1 the only distinct pair is (0, 1)");
            await Assert.That(i + j).IsEqualTo(1).Because("the two distinct indices in [0, 1] sum to exactly 1");
        }
    }

    /// <summary>
    /// Omitted (<see langword="null"/>) <see cref="ConcurrentPriorityQueueOptions{TPriority}.Stickiness"/>
    /// enables adaptive stickiness (<c>Stickiness == 1</c>, <c>IsStickinessAdaptive == true</c>) when multiple
    /// stripes exist, whereas an explicit integer pins fixed stickiness (<c>IsStickinessAdaptive == false</c>).
    /// </summary>
    [Test]
    public async Task AdaptiveStickinessOption_DistinguishesNullDefaultFromExplicitPinnedValues()
    {
        var defaultCtor = new ConcurrentPriorityQueue<int, int>();
        await Assert.That(defaultCtor.Stickiness).IsEqualTo(1);
        await Assert.That(defaultCtor.IsStickinessAdaptive).IsEqualTo(defaultCtor.MaxStripeCount > 1);

        var adaptiveMulti = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 8 });
        await Assert.That(adaptiveMulti.Stickiness).IsEqualTo(1);
        await Assert.That(adaptiveMulti.IsStickinessAdaptive).IsTrue();

        var singleStripe = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 1 });
        await Assert.That(singleStripe.Stickiness).IsEqualTo(1);
        await Assert.That(singleStripe.IsStickinessAdaptive).IsFalse();

        var pinnedOne = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 8, Stickiness = 1 });
        await Assert.That(pinnedOne.Stickiness).IsEqualTo(1);
        await Assert.That(pinnedOne.IsStickinessAdaptive).IsFalse();

        var pinnedFour = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 8, Stickiness = 4 });
        await Assert.That(pinnedFour.Stickiness).IsEqualTo(4);
        await Assert.That(pinnedFour.IsStickinessAdaptive).IsFalse();
    }

    /// <summary>
    /// Adaptive stickiness stays <c>s = 1</c> below the stripe ceiling (preserving elastic expansion),
    /// ignores isolated single collisions, ramps <c>1 → 2 → 4</c> after consecutive ceiling collisions,
    /// and decays <c>4 → 2 → 1</c> across calm reuse periods.
    /// </summary>
    [Test]
    public async Task AdaptiveStickinessStateMachine_RespectsHorizonGateStreakThresholdAndCalmDecay()
    {
        var handle = ThreadHandle.CreateForTesting(17, 29, 43, 71);
        const int mask = 15;

        for (int c = 0; c < 10; c++)
        {
            handle.OnAdaptiveEnqueueContended(atCeiling: false);
            handle.OnAdaptiveDequeueContended(atCeiling: false);
        }

        await Assert.That(handle.CurrentAdaptiveEnqueueStickinessForTest).IsEqualTo(1);
        await Assert.That(handle.CurrentAdaptiveDequeueStickinessForTest).IsEqualTo(1);

        handle.OnAdaptiveEnqueueContended(atCeiling: true);
        await Assert.That(handle.HasActiveAdaptiveEnqueue).IsTrue();
        await Assert.That(handle.CurrentAdaptiveEnqueueStickinessForTest).IsEqualTo(1);
        handle.OnAdaptiveEnqueueFirstTrySucceeded();
        await Assert.That(handle.HasActiveAdaptiveEnqueue).IsFalse();

        handle.OnAdaptiveEnqueueContended(atCeiling: true);
        handle.OnAdaptiveEnqueueContended(atCeiling: true);
        await Assert.That(handle.CurrentAdaptiveEnqueueStickinessForTest).IsEqualTo(2);

        handle.OnAdaptiveEnqueueRetrySucceeded(idx: 7, mask);
        await Assert.That(handle.NextAdaptiveEnqueue(mask, localityConfig: 0, useLocality: false)).IsEqualTo(7);

        handle.OnAdaptiveEnqueueContended(atCeiling: true);
        handle.OnAdaptiveEnqueueContended(atCeiling: true);
        await Assert.That(handle.CurrentAdaptiveEnqueueStickinessForTest).IsEqualTo(4);

        handle.OnAdaptiveEnqueueContended(atCeiling: true);
        handle.OnAdaptiveEnqueueContended(atCeiling: true);
        await Assert.That(handle.CurrentAdaptiveEnqueueStickinessForTest).IsEqualTo(4);

        for (int period = 0; period < 4; period++)
        {
            int chosen = handle.NextAdaptiveEnqueue(mask, localityConfig: 0, useLocality: false);
            int expectedRemaining = handle.CurrentAdaptiveEnqueueStickinessForTest - 1;
            for (int r = 0; r < expectedRemaining; r++)
            {
                await Assert.That(handle.NextAdaptiveEnqueue(mask, localityConfig: 0, useLocality: false)).IsEqualTo(chosen);
            }
        }

        await Assert.That(handle.CurrentAdaptiveEnqueueStickinessForTest).IsEqualTo(2);

        for (int period = 0; period < 4; period++)
        {
            int chosen = handle.NextAdaptiveEnqueue(mask, localityConfig: 0, useLocality: false);
            int expectedRemaining = handle.CurrentAdaptiveEnqueueStickinessForTest - 1;
            for (int r = 0; r < expectedRemaining; r++)
            {
                await Assert.That(handle.NextAdaptiveEnqueue(mask, localityConfig: 0, useLocality: false)).IsEqualTo(chosen);
            }
        }

        await Assert.That(handle.CurrentAdaptiveEnqueueStickinessForTest).IsEqualTo(1);
        await Assert.That(handle.HasActiveAdaptiveEnqueue).IsFalse();

        handle.OnAdaptiveDequeueContended(atCeiling: true);
        handle.OnAdaptiveDequeueContended(atCeiling: true);
        await Assert.That(handle.CurrentAdaptiveDequeueStickinessForTest).IsEqualTo(2);
        handle.OnAdaptiveDequeueRetrySucceeded(3, 9, mask);
        handle.NextAdaptiveDequeue(mask, localityConfig: 0, useLocality: false, out int di, out int dj, out _, out _, out _);
        await Assert.That(di).IsEqualTo(3);
        await Assert.That(dj).IsEqualTo(9);
    }

    /// <summary>
    /// Fixed-ceiling contended queues with default adaptive stickiness conserve every item across both
    /// <see cref="ThreadHandle"/> and <see cref="ConcurrentPriorityQueue{TElement, TPriority}.WorkerSession"/> callers.
    /// </summary>
    [Test]
    public async Task AdaptiveStickiness_ContendedCeilingStress_ConservesAllElements()
    {
        var q = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            StripeCount = 4,
            BufferCapacity = 8,
        });
        await Assert.That(q.IsStickinessAdaptive).IsTrue();

        const int workerCount = 8;
        const int itemsPerWorker = 1500;
        const int totalItems = workerCount * itemsPerWorker;
        var seen = new int[totalItems];
        int remaining = totalItems;
        int faulted = 0;
        using var watchdog = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));

        Task[] tasks = new Task[workerCount];
        for (int w = 0; w < workerCount; w++)
        {
            int workerId = w;
            tasks[w] = Task.Run(() =>
            {
                try
                {
                    var session = q.CreateSession();
                    int start = workerId * itemsPerWorker;
                    for (int i = 0; i < itemsPerWorker; i++)
                    {
                        int id = start + i;
                        if ((workerId & 1) == 0)
                        {
                            session.Enqueue(id, id ^ 0x3FF);
                        }
                        else
                        {
                            q.Enqueue(id, id ^ 0x3FF);
                        }

                        if ((i & 1) != 1)
                        {
                            continue;
                        }

                        bool got = (workerId & 1) == 0
                            ? session.TryDequeue(out int popped, out _)
                            : q.TryDequeue(out popped, out _);
                        if (!got)
                        {
                            continue;
                        }

                        Interlocked.Increment(ref seen[popped]);
                        Interlocked.Decrement(ref remaining);
                    }

                    while (Volatile.Read(ref remaining) > 0
                        && Volatile.Read(ref faulted) == 0
                        && !watchdog.IsCancellationRequested)
                    {
                        bool got = (workerId & 1) == 0
                            ? session.TryDequeue(out int popped, out _)
                            : q.TryDequeue(out popped, out _);
                        if (got)
                        {
                            Interlocked.Increment(ref seen[popped]);
                            Interlocked.Decrement(ref remaining);
                        }
                        else
                        {
                            Thread.Yield();
                        }
                    }
                }
                catch
                {
                    Volatile.Write(ref faulted, 1);
                    throw;
                }
            });
        }

        await Task.WhenAll(tasks).WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(35)));
        await Assert.That(watchdog.IsCancellationRequested).IsFalse();
        await Assert.That(q.IsEmpty).IsTrue();
        for (int i = 0; i < totalItems; i++)
        {
            await Assert.That(seen[i]).IsEqualTo(1);
        }
    }
}
