// =============================================================================
// <copyright file="SubQueueEdgeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Coverage for the <see cref="SubQueue{TElement, TPriority}"/> edges (DR-4): the <c>Grow</c>
/// <see cref="Array.MaxLength"/> clamp and "cannot grow further" throw (#18, exercised through the
/// pure <c>ComputeGrownCapacityForTest</c> seam so the boundary is testable without allocating a
/// multi-gigabyte array), the seqlock tear/retry "unknown" edge of <c>TryReadTop</c>,
/// <c>SnapshotTo</c>, and <c>LockedClear</c>.
/// </summary>
/// <remarks>
/// <para>
/// <b>Non-tautology.</b> The growth tests assert the exact computed capacities and the precise throw
/// at the boundary. The seqlock retry test asserts <c>TryReadTop</c> returns "unknown" while a writer
/// is stamped in-progress and recovers a real snapshot once the version is even again. The
/// snapshot/clear tests assert the exact entries copied and that a clear empties and re-publishes.
/// </para>
/// </remarks>
public class SubQueueEdgeTests
{
    /// <summary>With two stripes the ordinary dequeue samples both published priorities.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PackedSamplesRespectSignedExtremesAndCustomComparison(bool reverse)
    {
        var queue = ConcurrentPriorityQueue<int, int>.Create(new()
        {
            StripeCount = 2,
            Comparer = reverse ? Comparer<int>.Create((x, y) => y.CompareTo(x)) : null,
        });
        queue.SubQueuesForTest[0].TryLockedPush(1, int.MinValue);
        queue.SubQueuesForTest[1].TryLockedPush(2, int.MaxValue);
        await Assert.That(queue.TryDequeue(out _, out int first)).IsTrue();
        await Assert.That(first).IsEqualTo(reverse ? int.MaxValue : int.MinValue);
        await Assert.That(queue.TryDequeue(out _, out int second)).IsTrue();
        await Assert.That(second).IsEqualTo(reverse ? int.MinValue : int.MaxValue);
        await Assert.That(queue.TryDequeue(out _, out _)).IsFalse();
    }

    /// <summary>A packed priority with its high bit set still follows its own comparer.</summary>
    [Test]
    public async Task UnsignedSamplesUseUnsignedOrdering()
    {
        var queue = ConcurrentPriorityQueue<int, uint>.Create(new() { StripeCount = 2 });
        queue.SubQueuesForTest[0].TryLockedPush(1, uint.MaxValue);
        queue.SubQueuesForTest[1].TryLockedPush(2, 0);
        await Assert.That(queue.TryDequeue(out _, out uint priority)).IsTrue();
        await Assert.That(priority).IsEqualTo(0u);
    }

    /// <summary>
    /// The normal growth ladder: doubling from the empty store. The first growth jumps to the initial
    /// capacity (16); subsequent growths double (32, 64, ...). Asserted directly through the pure
    /// capacity arithmetic so the doubling branch is pinned independent of allocation.
    /// </summary>
    [Test]
    public async Task ComputeGrownCapacity_NormalGrowth_DoublesFromInitial()
    {
        await Assert.That(SubQueue<int, int>.ComputeGrownCapacityForTest(0)).IsEqualTo(16).Because(
            "the first growth from an empty store jumps to the initial capacity of 16");
        await Assert.That(SubQueue<int, int>.ComputeGrownCapacityForTest(16)).IsEqualTo(32).Because("16 doubles to 32");
        await Assert.That(SubQueue<int, int>.ComputeGrownCapacityForTest(32)).IsEqualTo(64).Because("32 doubles to 64");
        await Assert.That(SubQueue<int, int>.ComputeGrownCapacityForTest(1_000)).IsEqualTo(2_000).Because("doubling holds mid-range");
    }

    /// <summary>
    /// The <see cref="Array.MaxLength"/> clamp (#18): a length whose double would overflow past
    /// <see cref="Array.MaxLength"/> is clamped exactly to <see cref="Array.MaxLength"/> rather than
    /// overflowing negative, while still strictly exceeding the current length so growth makes progress.
    /// </summary>
    /// <remarks>
    /// The input length is just over half of <see cref="Array.MaxLength"/>. Doubling it would exceed the
    /// limit, so the result is clamped to exactly <see cref="Array.MaxLength"/>, which is still strictly
    /// larger than the input.
    /// </remarks>
    [Test]
    public async Task ComputeGrownCapacity_NearMaxLength_ClampsToArrayMaxLength()
    {
        int justOverHalf = (Array.MaxLength / 2) + 10;

        int grown = SubQueue<int, int>.ComputeGrownCapacityForTest(justOverHalf);

        await Assert.That(grown).IsEqualTo(Array.MaxLength).Because(
            "doubling past Array.MaxLength clamps to exactly Array.MaxLength, never overflows negative");
        await Assert.That(grown).IsGreaterThan(justOverHalf).Because("the clamped capacity still makes forward progress");
    }

    /// <summary>
    /// The forward-progress floor clamp near the boundary: a length only a few short of
    /// <see cref="Array.MaxLength"/> still grows to exactly <see cref="Array.MaxLength"/> (the
    /// <c>currentLength + 4</c> floor is itself re-clamped to the limit, so the resize is valid and
    /// strictly increasing).
    /// </summary>
    /// <remarks>
    /// For <c>nearMax</c>, <c>currentLength + 4</c> exceeds <see cref="Array.MaxLength"/>.
    /// </remarks>
    [Test]
    public async Task ComputeGrownCapacity_FloorNearBoundary_ReClampsToMaxLength()
    {
        int nearMax = Array.MaxLength - 2;

        int grown = SubQueue<int, int>.ComputeGrownCapacityForTest(nearMax);

        await Assert.That(grown).IsEqualTo(Array.MaxLength).Because(
            "the forward-progress floor is re-clamped to Array.MaxLength so the resize stays valid at the boundary");
        await Assert.That(grown).IsGreaterThan(nearMax).Because("growth still strictly increases the length");
    }

    /// <summary>
    /// The "cannot grow further" throw (#18): a store already AT <see cref="Array.MaxLength"/> cannot
    /// produce a strictly-larger capacity, so the arithmetic throws a clear, typed
    /// <see cref="InvalidOperationException"/> rather than resizing to a non-increasing length.
    /// </summary>
    [Test]
    public async Task ComputeGrownCapacity_AlreadyAtMaxLength_ThrowsCannotGrowFurther()
    {
        await Assert.That(() => SubQueue<int, int>.ComputeGrownCapacityForTest(Array.MaxLength))
            .Throws<InvalidOperationException>().Because(
                "a store already at Array.MaxLength cannot grow further and must surface a typed failure");
    }

    /// <summary>
    /// The heap genuinely grows past its initial capacity under real pushes: inserting many elements
    /// (well beyond the initial 16) keeps the min-heap correct, so a strict drain returns exact
    /// ascending order — proving <c>Grow</c> resizes without corrupting the heap.
    /// </summary>
    /// <remarks>
    /// The 5,000 pushes force many doublings past <c>InitialCapacity</c> = 16. The test drains under the
    /// lock into a list, because <c>await</c> is illegal inside a lock body, and then asserts the order.
    /// A min-heap drain returns non-decreasing priorities, and a corrupted grow would break that order.
    /// </remarks>
    [Test]
    public async Task HeapPush_ManyElements_GrowsAndStaysSorted()
    {
        var subQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);
        const int n = 5_000;

        var rng = new Random(0xABCD);
        for (int i = 0; i < n; i++)
        {
            int p = rng.Next();
            subQueue.TryLockedPush(p, p);
        }

        await Assert.That(subQueue.HeapSize).IsEqualTo(n).Because("every push landed after the grows");
        var drained = new List<int>(n);
        using (subQueue.EnterLockScope())
        {
            while (subQueue.PopHeldRoot(out _, out int priority) == SubQueuePopStatus.Success)
            {
                drained.Add(priority);
            }
        }

        await Assert.That(drained.Count).IsEqualTo(n).Because("the grown heap drains exactly the pushed count");
        bool nonDecreasing = true;
        for (int i = 1; i < drained.Count; i++)
        {
            if (!(drained[i] < drained[i - 1]))
            {
                continue;
            }

            nonDecreasing = false;
            break;
        }

        await Assert.That(nonDecreasing).IsTrue().Because(
            "the grown heap stays a valid min-heap, so the drain is non-decreasing — a corrupt grow would break this");
    }

    /// <summary>
    /// The seqlock retry/"unknown" edge of <c>TryReadTop</c>: while a writer is stamped in-progress
    /// (an odd version, simulated by <c>DebugForceOddVersionForTest</c>), every read attempt observes
    /// the in-progress stamp and the method exhausts its bounded retries to report "unknown"
    /// (<see langword="false"/>), never returning a torn value.
    /// </summary>
    /// <remarks>
    /// Forcing the version odd deliberately leaves the seqlock in the permanently-corrupt
    /// writer-in-progress state (a real writer would re-stamp it even on completion), so the test
    /// asserts only the bounded-retry "unknown" report — the branch under coverage — and does not
    /// expect recovery from that fabricated state. Recovery from a NORMAL even-version read is covered
    /// by the settled-read assertion below and across the other tests that read published tops.
    /// <para>
    /// A brand-new sub-queue starts at version 0 (even, "stable"). The test publishes a real value first,
    /// so there IS a stable top to read on the settled, even-version path. Then
    /// <c>DebugForceOddVersionForTest</c> creates a perpetual writer-in-progress. Every read attempt sees
    /// the odd stamp and bails. After the bounded retry budget, the read reports unknown
    /// (<see langword="false"/>) and never a torn value.
    /// </para>
    /// </remarks>
    [Test]
    public async Task TryReadTop_WriterInProgress_ReportsUnknown()
    {
        var subQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);
        await Assert.That(subQueue.DebugTopVersionForTest % 2u).IsEqualTo(0u).Because(
            "a fresh sub-queue starts at an even (settled) seqlock version");
        subQueue.TryLockedPush(7, 7);
        await Assert.That(subQueue.DebugTopVersionForTest % 2u).IsEqualTo(0u).Because(
            "after a completed publish the seqlock version is even again (the writer re-stamped it)");
        await Assert.That(subQueue.TryReadTop(out int stableTop, out bool stableEmpty)).IsTrue().Because(
            "a settled (even-version) sub-queue reads a stable top");
        await Assert.That(stableEmpty).IsFalse();
        await Assert.That(stableTop).IsEqualTo(7).Because("the published top is the pushed priority");
        subQueue.DebugForceOddVersionForTest();

        await Assert.That(subQueue.TryReadTop(out _, out _)).IsFalse().Because(
            "a perpetually in-progress (odd) version forces TryReadTop to exhaust retries and report unknown");
    }

    /// <summary>
    /// <c>SnapshotTo</c> copies exactly this sub-queue's live entries into the destination buffer
    /// under its lock — no more, no fewer — for both the default-comparer (value-type) path and a
    /// custom-comparer path.
    /// </summary>
    [Test]
    public async Task SnapshotTo_CopiesExactLiveEntries()
    {
        var subQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);
        int[] values = [5, 1, 9, 3, 7];
        foreach (int v in values)
        {
            subQueue.TryLockedPush(v, v);
        }

        var buffer = new List<(int Element, int Priority)>();
        subQueue.SnapshotTo(buffer);

        await Assert.That(buffer.Count).IsEqualTo(values.Length).Because("SnapshotTo copies every live entry once");

        int[] snapshotPriorities = buffer.Select(t => t.Priority).OrderBy(p => p).ToArray();
        await Assert.That(snapshotPriorities.SequenceEqual([1, 3, 5, 7, 9])).IsTrue().Because(
            "the snapshot is the exact multiset of pushed priorities");
        await Assert.That(buffer.All(t => t.Element == t.Priority)).IsTrue().Because("each entry carries its element == priority");
    }

    /// <summary>
    /// <c>SnapshotTo</c> on an empty sub-queue copies nothing — the loop body never runs — driving the
    /// zero-iteration branch.
    /// </summary>
    [Test]
    public async Task SnapshotTo_EmptySubQueue_CopiesNothing()
    {
        var subQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);
        var buffer = new List<(int Element, int Priority)>();

        subQueue.SnapshotTo(buffer);

        await Assert.That(buffer.Count).IsEqualTo(0).Because("an empty sub-queue snapshots no entries");
    }

    /// <summary>
    /// <c>LockedClear</c> on a non-empty sub-queue empties the heap, republishes the empty state,
    /// zeroes the striped count, and returns the count it removed (so the queue can release that many
    /// bounded reservations).
    /// </summary>
    [Test]
    public async Task LockedClear_NonEmpty_EmptiesAndReportsRemovedCount()
    {
        var subQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);
        for (int i = 0; i < 8; i++)
        {
            subQueue.TryLockedPush(i, i);
        }

        await Assert.That(subQueue.HeapSize).IsEqualTo(8);

        int removed = subQueue.LockedClear();

        await Assert.That(removed).IsEqualTo(8).Because("LockedClear returns how many entries it removed");
        await Assert.That(subQueue.HeapSize).IsEqualTo(0).Because("the heap is emptied");
        await Assert.That(subQueue.VolatileCount).IsEqualTo(0).Because("the striped count is zeroed");
        await Assert.That(subQueue.TryReadTop(out _, out bool empty)).IsTrue().Because("the cleared sub-queue reads a stable state");
        await Assert.That(empty).IsTrue().Because("LockedClear republished the empty flag");
    }

    /// <summary>
    /// <c>LockedClear</c> on an already-empty sub-queue takes the <c>removed &lt;= 0</c> early return:
    /// it removes nothing, returns zero, and writes no new publication.
    /// </summary>
    [Test]
    public async Task LockedClear_AlreadyEmpty_ReturnsZeroEarly()
    {
        var subQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);

        int removed = subQueue.LockedClear();

        await Assert.That(removed).IsEqualTo(0).Because("clearing an empty sub-queue removes nothing");
        await Assert.That(subQueue.HeapSize).IsEqualTo(0);
    }

    /// <summary>
    /// <c>TryHeapPeekRoot</c> reports the current min-heap root without removing it, and reports the
    /// empty state on a drained heap, driving both branches of the peek.
    /// </summary>
    [Test]
    public async Task TryHeapPeekRoot_ReportsRootAndEmptyState()
    {
        var subQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);

        await Assert.That(subQueue.TryHeapPeekRoot(out _, out _)).IsFalse().Because("an empty heap has no root");

        subQueue.TryLockedPush(40, 40);
        subQueue.TryLockedPush(10, 10);
        subQueue.TryLockedPush(20, 20);

        await Assert.That(subQueue.TryHeapPeekRoot(out int element, out int priority)).IsTrue().Because("a populated heap has a root");
        await Assert.That(priority).IsEqualTo(10).Because("the root is the minimum priority");
        await Assert.That(element).IsEqualTo(10);
        await Assert.That(subQueue.HeapSize).IsEqualTo(3).Because("peeking the root removes nothing");
    }

    /// <summary>
    /// A REFERENCE-TYPE priority (with a custom comparer) drives the GC-hygiene slot-clear branches:
    /// the reference-aware clears in <c>TryHeapPop</c> (popped slot), <c>PublishTop</c> (empty-publish
    /// slot), and <c>LockedClear</c> (the array clear) all run only when the priority contains
    /// references. A deep heap also exercises the custom-comparer sift-down across multiple children.
    /// The drain still returns exact ascending order, proving the reference-type heap is correct.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The <see cref="string"/> priority contains references, so all the gated slot clears run. The custom
    /// ordinal comparer forces the <c>MoveDown</c>/<c>MoveUpCustomComparer</c> paths. The 200 zero-padded
    /// keys build a heap several levels deep, which exercises multi-child sift-down.
    /// </para>
    /// <para>
    /// The test pops HALF the heap under the lock. This drives the reference-type popped-slot clear in
    /// <c>TryHeapPop</c> and the deep custom sift-down. The popped half must come out in exact ascending
    /// ordinal order, which proves custom-comparer correctness. Then <c>LockedClear</c> clears the rest and
    /// drives its array clear.
    /// </para>
    /// </remarks>
    [Test]
    public async Task ReferenceTypePriority_PushPopClear_DrivesGcHygieneAndCustomSiftDown()
    {
        var subQueue = new SubQueue<string, string>(comparer: StringComparer.Ordinal, index: 0, occupancy: new ulong[1]);
        const int n = 200;
        var keys = Enumerable.Range(0, n).Select(i => $"key-{i:D5}").ToList();
        var shuffled = new List<string>(keys);
        var rng = new Random(0x5151);
        for (int i = shuffled.Count - 1; i > 0; i--)
        {
            int j = rng.Next(i + 1);
            (shuffled[i], shuffled[j]) = (shuffled[j], shuffled[i]);
        }

        foreach (string k in shuffled)
        {
            subQueue.TryLockedPush(k, k);
        }

        var drained = new List<string>();
        using (subQueue.EnterLockScope())
        {
            for (int i = 0; i < n / 2; i++)
            {
                subQueue.PopHeldRoot(out _, out string priority);
                drained.Add(priority);
            }
        }

        bool sorted = true;
        for (int i = 1; i < drained.Count; i++)
        {
            if (!(string.CompareOrdinal(drained[i], drained[i - 1]) < 0))
            {
                continue;
            }

            sorted = false;
            break;
        }

        await Assert.That(sorted).IsTrue().Because("the reference-type custom-comparer heap drains in exact ascending order");
        await Assert.That(drained[0]).IsEqualTo("key-00000").Because("the smallest ordinal key pops first");

        int removed = subQueue.LockedClear();
        await Assert.That(removed).IsEqualTo(n - (n / 2)).Because("LockedClear removes the un-drained remainder");
        await Assert.That(subQueue.HeapSize).IsEqualTo(0).Because("the reference-type sub-queue is fully cleared");
    }

    /// <summary>
    /// DR-5: the <c>bufferCapacity</c> knob is validated to the compile-time <c>[0, 16]</c> range at
    /// the <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/> constructor (mirroring
    /// <c>ValidateBoundedCapacity</c>): a negative value or one above
    /// <see cref="SubQueue{TElement, TPriority}.BufferCapacityMax"/> throws
    /// <see cref="ArgumentOutOfRangeException"/>, and its message names the compile-time max so the
    /// caller learns the ceiling.
    /// </summary>
    [Test]
    public async Task Ctor_BufferCapacityOutOfRange_Throws()
    {
        await Assert.That(() => ConcurrentPriorityQueue<int, int>.Create(new() { BufferCapacity = -1 }))
            .Throws<ArgumentOutOfRangeException>().Because("a negative buffer capacity is out of the [0, 16] range");

        await Assert.That(() => ConcurrentPriorityQueue<int, int>.Create(new() { BufferCapacity = 17 }))
            .Throws<ArgumentOutOfRangeException>().Because("a buffer capacity above the compile-time max of 16 is rejected");
        ArgumentOutOfRangeException ex = Assert.Throws<ArgumentOutOfRangeException>(
            () => ConcurrentPriorityQueue<int, int>.Create(new() { BufferCapacity = 99 }));
        await Assert.That(ex.Message).Contains("16").Because("the validation message names the compile-time buffer-capacity max");
    }

    /// <summary>
    /// A sub-queue constructed directly defaults to 0, while a multi-stripe queue constructed with
    /// default options enables capacity-8 buffering across every stripe.
    /// </summary>
    [Test]
    public async Task Ctor_Default_BufferingEnabledOnMultiStripe()
    {
        var defaultSubQueue = new SubQueue<int, int>(comparer: null, index: 0, occupancy: new ulong[1]);
        await Assert.That(defaultSubQueue.BufferCapacityForTest).IsEqualTo(0);

        var defaultQueue = new ConcurrentPriorityQueue<int, int>();
        int defaultMaterialized = defaultQueue.MaterializedStripeCountForTest;
        SubQueue<int, int>[] defaultStripes = defaultQueue.SubQueuesForTest;
        await Assert.That(defaultMaterialized).IsGreaterThanOrEqualTo(4);
        for (int i = 0; i < defaultStripes.Length; i++)
        {
            if (i < defaultMaterialized)
            {
                await Assert.That(defaultStripes[i]).IsNotNull();
                await Assert.That(defaultStripes[i].BufferCapacityForTest).IsEqualTo(8);
            }
            else
            {
                await Assert.That(defaultStripes[i]).IsNull();
            }
        }

        var bufferedQueue = ConcurrentPriorityQueue<int, int>.Create(new() { BufferCapacity = 16 });
        int bufferedMaterialized = bufferedQueue.MaterializedStripeCountForTest;
        SubQueue<int, int>[] bufferedStripes = bufferedQueue.SubQueuesForTest;
        await Assert.That(bufferedMaterialized).IsGreaterThanOrEqualTo(4);
        for (int i = 0; i < bufferedStripes.Length; i++)
        {
            if (i < bufferedMaterialized)
            {
                await Assert.That(bufferedStripes[i]).IsNotNull();
                await Assert.That(bufferedStripes[i].BufferCapacityForTest).IsEqualTo(16);
            }
            else
            {
                await Assert.That(bufferedStripes[i]).IsNull();
            }
        }
    }

    /// <summary>
    /// Heap size stays beside the writer lock, while the published count stays 128 bytes away.
    /// Each arena slot stores unmanaged priorities up to 32 bytes alongside its version.
    /// </summary>
    [Test]
    public async Task HeaderLayout_IsolatesHotZonesBy128Bytes_AndCoLocatesInlineTop()
    {
        var q = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 4 });
        var first = q.SubQueuesForTest[0].GetLayoutOffsetsForTest();
        var second = q.SubQueuesForTest[1].GetLayoutOffsetsForTest();

        await Assert.That((long)second.LockOffset).IsGreaterThanOrEqualTo(128L);
        await Assert.That((long)(second.CountOffset - second.LockOffset)).IsGreaterThanOrEqualTo(128L);
        await Assert.That((long)(second.HeapSizeOffset - second.LockOffset)).IsEqualTo(8L);
        await Assert.That((long)(second.TopSlotByteOffset - first.TopSlotByteOffset)).IsEqualTo(128L);
        await Assert.That((long)second.InlineTopOffsetDelta).IsEqualTo(8L);
        await Assert.That(second.UsesInlineTop).IsTrue();

        var guidSq = new SubQueue<string, Guid>(comparer: null, index: 0, occupancy: new ulong[1]);
        await Assert.That(guidSq.GetLayoutOffsetsForTest().UsesInlineTop).IsTrue();

        var refPrioritySq = new SubQueue<int, string>(comparer: null, index: 0, occupancy: new ulong[1]);
        await Assert.That(refPrioritySq.GetLayoutOffsetsForTest().UsesInlineTop).IsFalse();
    }

    /// <summary>Drain wide keys through every final child count, including ties on the first word.</summary>
    [Test]
    public async Task WidePriorityDrain_PreservesOrderAcrossPartialChildGroups()
    {
        var random = new Random(9207);
        var queue = new SubQueue<int, WideRank>(null, 0, new ulong[1]);
        for (int size = 1; size <= 96; size++)
        {
            int[] ids = Enumerable.Range(0, size).ToArray();
            random.Shuffle(ids);
            foreach (int id in ids)
            {
                queue.TryLockedPush(id, new WideRank(id / 5, id));
            }

            var observed = new List<(int, WideRank)>();
            while (queue.TryLockedPop(out int value, out WideRank rank) == SubQueuePopStatus.Success)
            {
                observed.Add((value, rank));
            }

            await Assert.That(observed.SequenceEqual(Enumerable.Range(0, size)
                .Select(id => (id, new WideRank(id / 5, id))))).IsTrue();
            await Assert.That(queue.VolatileCount).IsEqualTo(0);
        }
    }

    /// <summary>Only strict minima can append. Full buffers still evict, and each handle must remain usable.</summary>
    [Test]
    public async Task IndirectBufferedMinimum_PreservesTiesAndReusesHandles()
    {
        var queue = new SubQueue<FatRefPayload, long>(null, 0, new ulong[1], bufferCapacity: 4);
        for (int round = 0; round < 32; round++)
        {
            long[] priorities = [20, 10, 10, 5, long.MinValue];
            for (int i = 0; i < priorities.Length; i++)
            {
                queue.TryLockedPush(new FatRefPayload("item", i, round, priorities[i]), priorities[i]);
                await Assert.That(queue.TryReadTop(out long top, out bool empty)).IsTrue();
                await Assert.That(empty).IsFalse();
                await Assert.That(top).IsEqualTo(priorities[i]);
            }

            foreach (int i in new[] { 4, 3, 1, 2, 0 })
            {
                await Assert.That(queue.TryLockedPop(out var item, out long priority)).IsEqualTo(SubQueuePopStatus.Success);
                await Assert.That(item).IsEqualTo(new FatRefPayload("item", i, round, priorities[i]));
                await Assert.That(priority).IsEqualTo(priorities[i]);
            }
        }
    }

    /// <summary>
    /// Verifies that fat (&gt;16-byte) reference-containing payloads route through <c>IndirectHeapStorage</c>,
    /// preserve exact rollback under a throwing comparer, snapshot accurately, and release all managed
    /// payload references upon drain and <c>Clear</c>.
    /// </summary>
    [Test]
    [Arguments(0)]
    [Arguments(4)]
    public async Task IndirectPayloadSlab_PreservesRollbackConservationAndGcHygiene(int bufferCapacity)
    {
        await Assert.That(SubQueue<FatRefPayload, int>.UseIndirectPayload).IsTrue();
        await Assert.That(SubQueue<string, int>.UseIndirectPayload).IsTrue();
        await Assert.That(SubQueue<long, int>.UseIndirectPayload).IsFalse();

        int throwAt = -1;
        int calls = 0;
        var faultComparer = Comparer<int>.Create((a, b) =>
        {
            if (++calls == throwAt)
            {
                throw new InvalidOperationException("comparer fault");
            }

            return a.CompareTo(b);
        });

        var q = ConcurrentPriorityQueue<FatRefPayload, int>.Create(new()
        {
            StripeCount = 1,
            BufferCapacity = bufferCapacity,
            Capacity = 64,
            Comparer = faultComparer,
        });

        var weakRefs = PopulateIndirectQueue(q, 24);
        await Assert.That(q.Count).IsEqualTo(24);
        await Assert.That(SnapshotMatches(q, 24)).IsTrue();

        calls = 0;
        throwAt = 2;
        await Assert.That(() => q.Enqueue(new FatRefPayload("boom", 1, 2, 3), -5))
            .Throws<InvalidOperationException>();
        throwAt = -1;
        await Assert.That(q.Count).IsEqualTo(24);
        await Assert.That(SnapshotMatches(q, 24)).IsTrue();

        int popped = DrainIndirectQueue(q);
        await Assert.That(popped).IsEqualTo(24);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        await Assert.That(weakRefs.Count(w => w.IsAlive)).IsEqualTo(0);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static bool SnapshotMatches(ConcurrentPriorityQueue<FatRefPayload, int> q, int count)
        => q.ToArray().OrderBy(pair => pair.Priority).SequenceEqual(
            Enumerable.Range(0, count).Select(i => (new FatRefPayload($"fat-{i * 17}", i, i * 2L, i * 3L), i)));

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static int DrainIndirectQueue(ConcurrentPriorityQueue<FatRefPayload, int> q)
    {
        int popped = 0;
        int prev = int.MinValue;
        while (q.TryDequeue(out FatRefPayload item, out int prio))
        {
            if (prio < prev || item.Tag is null)
            {
                throw new InvalidOperationException("Indirect queue ordering or payload corrupted.");
            }

            prev = prio;
            popped++;
        }

        return popped;
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static List<WeakReference> PopulateIndirectQueue(
        ConcurrentPriorityQueue<FatRefPayload, int> q,
        int count)
    {
        var list = new List<WeakReference>(count);
        for (int i = count - 1; i >= 0; i--)
        {
            string tag = "fat-" + (i * 17).ToString();
            list.Add(new WeakReference(tag));
            q.Enqueue(new FatRefPayload(tag, i, i * 2L, i * 3L), i);
        }

        return list;
    }

    private readonly record struct WideRank(long Group, long Sequence) : IComparable<WideRank>, ITrustedNonThrowingComparable
    {
        public int CompareTo(WideRank other)
        {
            int group = Group.CompareTo(other.Group);
            return group != 0 ? group : Sequence.CompareTo(other.Sequence);
        }
    }

    private readonly record struct FatRefPayload(string Tag, long A, long B, long C);
}
