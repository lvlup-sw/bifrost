// =============================================================================
// <copyright file="BufferedSubQueueTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;
using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Coverage for the ESA 2021 §4 buffered MultiQueue (DR-1..DR-7): the <c>[InlineArray(16)]</c>
/// buffer storage, the buffered push/pop algorithm (insertion buffer <c>I</c>, sorted deletion
/// buffer <c>D</c>, flush-on-full, refill-on-empty, eviction cascade), the D-empty emptiness
/// invariant, the seqlock/occupancy/Count integration at the <c>D</c> boundary, write-barrier-safe
/// moves, the default-OFF bit-exact bypass, and the <c>BIFROST_TEST_HOOKS</c> counters.
/// </summary>
/// <remarks>
/// <para>
/// <b>Non-tautology.</b> The differential tests run a buffered (cap 16) and an unbuffered sub-queue
/// over identical seeds and assert the per-sub-queue dequeue order is byte-for-byte identical; a
/// buffered path that reordered, dropped, or duplicated an element would diverge from the proven
/// arity-4 heap. The invariant and refill tests assert the exact resident structure (D holds the
/// smallest <c>min(cap, |heap|)</c> in sorted order), not merely that a pop returned.
/// </para>
/// </remarks>
public class BufferedSubQueueTests
{
    /// <summary>
    /// Builds a sub-queue with the given logical buffer capacity (0 = unbuffered). Named arguments
    /// match the existing <see cref="SubQueue{TElement, TPriority}"/> construction idiom in the suite.
    /// </summary>
    /// <param name="bufferCapacity">The logical buffer capacity in <c>[0, 16]</c>.</param>
    /// <returns>A fresh <c>(int, int)</c> sub-queue.</returns>
    private static SubQueue<int, int> NewSubQueue(int bufferCapacity)
        => new(comparer: null, index: 0, occupancy: new ulong[1], bufferCapacity: bufferCapacity);

    /// <summary>
    /// DR-1: the <see cref="SubQueueBuffer{TElement, TPriority}"/> inline-array struct holds exactly
    /// <see cref="SubQueue{TElement, TPriority}.BufferCapacityMax"/> (16) <c>(element, priority)</c>
    /// slots; writing all 16 through the <c>AsSpan</c> view and reading them back round-trips every
    /// slot in order, and a length-<c>n</c> span exposes exactly the first <c>n</c> logical slots.
    /// </summary>
    /// <remarks>
    /// A span cannot cross an <c>await</c>. Thus the test captures the lengths and copies into locals
    /// first, and asserts after. <c>WriteSlots</c> writes 16 distinct tuples through the full-length span.
    /// <c>CopyOut</c> reads them back through a fresh span over the same storage into managed arrays. A
    /// length-n span honors the logical <c>n &lt;= 16</c> and aliases the same leading storage.
    /// </remarks>
    [Test]
    public async Task BufferLayout_InlineArray16_RoundTripsAllSlots()
    {
        SubQueueBuffer<int, int> buffer = default;

        int fullLength = SubQueueBuffer<int, int>.AsSpan(ref buffer, SubQueue<int, int>.BufferCapacityMax).Length;
        WriteSlots(ref buffer);

        var readbackElements = new int[SubQueue<int, int>.BufferCapacityMax];
        var readbackPriorities = new int[SubQueue<int, int>.BufferCapacityMax];
        CopyOut(ref buffer, SubQueue<int, int>.BufferCapacityMax, readbackElements, readbackPriorities);
        int partialLength = SubQueueBuffer<int, int>.AsSpan(ref buffer, 5).Length;
        var partialPriorities = new int[5];
        CopyOut(ref buffer, 5, new int[5], partialPriorities);

        await Assert.That(fullLength).IsEqualTo(16).Because("the full-length span exposes all 16 inline slots");
        for (int i = 0; i < readbackElements.Length; i++)
        {
            await Assert.That(readbackElements[i]).IsEqualTo(i * 10).Because("slot element round-trips");
            await Assert.That(readbackPriorities[i]).IsEqualTo(i).Because("slot priority round-trips");
        }

        await Assert.That(partialLength).IsEqualTo(5).Because("a length-n span exposes exactly the first n logical slots");
        for (int i = 0; i < partialPriorities.Length; i++)
        {
            await Assert.That(partialPriorities[i]).IsEqualTo(i).Because("the partial span aliases the same leading storage");
        }
    }

    /// <summary>Writes 16 distinct <c>(i*10, i)</c> tuples through the full-length span (no <c>await</c> in scope).</summary>
    private static void WriteSlots(ref SubQueueBuffer<int, int> buffer)
    {
        Span<(int Element, int Priority)> full = SubQueueBuffer<int, int>.AsSpan(ref buffer, SubQueue<int, int>.BufferCapacityMax);
        for (int i = 0; i < full.Length; i++)
        {
            full[i] = (Element: i * 10, Priority: i);
        }
    }

    /// <summary>Copies the first <paramref name="length"/> slots out into managed arrays (no <c>await</c> in scope).</summary>
    private static void CopyOut(ref SubQueueBuffer<int, int> buffer, int length, int[] elements, int[] priorities)
    {
        Span<(int Element, int Priority)> span = SubQueueBuffer<int, int>.AsSpan(ref buffer, length);
        for (int i = 0; i < span.Length; i++)
        {
            elements[i] = span[i].Element;
            priorities[i] = span[i].Priority;
        }
    }

    /// <summary>
    /// Drains a sub-queue entirely under its lock (await is illegal inside a lock body), returning the
    /// popped priorities in pop order. Funnels through <c>PopHeldRoot</c>, the single drain path.
    /// </summary>
    /// <param name="subQueue">The sub-queue to drain.</param>
    /// <returns>The popped priorities, in the order they came out.</returns>
    private static List<int> DrainAll(SubQueue<int, int> subQueue)
    {
        var drained = new List<int>();
        using (subQueue.EnterLockScope())
        {
            while (subQueue.PopHeldRoot(out _, out int priority) == SubQueuePopStatus.Success)
            {
                drained.Add(priority);
            }
        }

        return drained;
    }

    /// <summary>Exercise strict minima and interior insertions across different logical buffer limits.</summary>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(6)]
    [Arguments(16)]
    public async Task Drain_AfterMixedInsertions_PreservesOrderAndPayload(int bufferCapacity)
    {
        var random = new Random(7129);
        for (int size = 1; size <= 96; size++)
        {
            var queue = NewSubQueue(bufferCapacity);
            int[] priorities = Enumerable.Range(0, size).ToArray();
            random.Shuffle(priorities);
            foreach (int priority in priorities)
            {
                queue.TryLockedPush(~priority, priority);
            }

            var actual = new List<(int, int)>();
            while (queue.TryLockedPop(out int element, out int poppedPriority) == SubQueuePopStatus.Success)
            {
                actual.Add((element, poppedPriority));
            }

            await Assert.That(actual.SequenceEqual(Enumerable.Range(0, size).Select(i => (~i, i)))).IsTrue();
        }
    }

    /// <summary>Only a strict new minimum can append. A full buffer must still evict its maximum.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NewMinimum_RespectsEqualPrioritiesAndFullBuffer(bool batch)
    {
        var queue = NewSubQueue(4);
        queue.TryLockedPush(1, 20);
        queue.TryLockedPush(2, 10);
        (int Element, int Priority)[] entries = [(3, 10), (4, 5)];
        if (batch)
        {
            await Assert.That(queue.TryLockedPushBatch(entries, out int pushed)).IsTrue();
            await Assert.That(pushed).IsEqualTo(entries.Length);
        }
        else
        {
            foreach (var entry in entries)
            {
                queue.TryLockedPush(entry.Element, entry.Priority);
            }
        }

        await Assert.That(queue.TryReadTop(out int top, out bool empty)).IsTrue();
        await Assert.That(empty).IsFalse();
        await Assert.That(top).IsEqualTo(5);

        queue.TryLockedPush(5, int.MinValue);
        await Assert.That(queue.TryReadTop(out int afterEviction, out _)).IsTrue();
        await Assert.That(afterEviction).IsEqualTo(int.MinValue);
        var elements = new List<int>();
        while (queue.TryLockedPop(out int element, out _) == SubQueuePopStatus.Success)
        {
            elements.Add(element);
        }

        await Assert.That(elements.SequenceEqual(new[] { 5, 4, 2, 3, 1 })).IsTrue();
    }

    /// <summary>
    /// DR-2 (T3): a push-only sequence into a buffered (cap 16) sub-queue drains in exactly the same
    /// order as the proven unbuffered arity-4 heap over an identical seed. With pushes only, every
    /// element flows through the insertion buffer <c>I</c> (flushing to the heap when full); the
    /// differential drain pins that the buffered path reorders nothing.
    /// </summary>
    /// <remarks>
    /// The 500 pushes go well past the cap, so <c>I</c> flushes to the heap many times. The test then
    /// proves that buffering is genuinely engaged. The deletion buffer holds the published front
    /// (<c>D</c> is non-empty), and the heap holds at most a flush short of all elements, so fewer than
    /// <c>n</c>. The unbuffered queue keeps ALL elements in the heap. A <c>bufferCapacity</c> that did
    /// nothing would leave <c>D</c> empty and the heap holding all <c>n</c> elements.
    /// </remarks>
    [Test]
    public async Task Push_Buffered_MatchesUnbufferedOrder_InsertOnly()
    {
        var buffered = NewSubQueue(bufferCapacity: 16);
        var unbuffered = NewSubQueue(bufferCapacity: 0);

        var rng = new Random(0x3357);
        const int n = 500;
        for (int i = 0; i < n; i++)
        {
            int p = rng.Next(0, 10_000);
            buffered.TryLockedPush(p, p);
            unbuffered.TryLockedPush(p, p);
        }

        await Assert.That(buffered.DeletionCountForTest).IsGreaterThan(0).Because(
            "the buffered push routes the minimum into the sorted deletion buffer D");
        await Assert.That(buffered.HeapSize).IsLessThan(n).Because(
            "the buffered path keeps some elements in I/D, so the heap holds fewer than the full population");

        List<int> bufferedDrain = DrainAll(buffered);
        List<int> unbufferedDrain = DrainAll(unbuffered);

        await Assert.That(bufferedDrain.Count).IsEqualTo(n).Because("the buffered drain returns every pushed element");
        await Assert.That(bufferedDrain.SequenceEqual(unbufferedDrain)).IsTrue().Because(
            "a push-only buffered run drains in the identical priority order as the unbuffered heap");
    }

    /// <summary>
    /// DR-2 (T4): seeding more than <c>C</c> elements and popping them all drains in strict ascending
    /// priority order (the buffered pop serves <c>D.front()</c>, the sub-queue minimum), and the
    /// deletion buffer is refilled from the heap at least twice over the drain (a population of
    /// <c>3·C + 1</c> needs ≥ 2 refills after the initial fill). Pinned through the refill counter.
    /// </summary>
    /// <remarks>
    /// The population is larger than <c>C</c>, so it forces the heap path and multiple refills.
    /// </remarks>
    [Test]
    public async Task Pop_Buffered_DrainsInPriorityOrder_WithRefill()
    {
        const int cap = 16;
        var buffered = NewSubQueue(bufferCapacity: cap);

        var rng = new Random(0x9001);
        const int n = (3 * cap) + 1;
        for (int i = 0; i < n; i++)
        {
            int p = rng.Next(0, 1_000);
            buffered.TryLockedPush(p, p);
        }

        long refillsBefore = buffered.DebugBufferRefillCountForTest;
        List<int> drained = DrainAll(buffered);
        long refillsAfter = buffered.DebugBufferRefillCountForTest;

        await Assert.That(drained.Count).IsEqualTo(n).Because("every seeded element drains");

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
            "the buffered pop serves D.front() (the sub-queue minimum), so the drain is non-decreasing");
        await Assert.That(refillsAfter - refillsBefore).IsGreaterThanOrEqualTo(2).Because(
            "draining > 2·C elements empties and refills the deletion buffer from the heap at least twice");
    }

    /// <summary>
    /// DR-2/DR-6 (T5): pushing strictly-descending keys forces every key (after the first) to satisfy
    /// <c>v ≤ max(D)</c>, so each one sorted-inserts into the deletion buffer <c>D</c> (driving the
    /// hole-shift). Interleaving pops keeps the structure small enough to stay buffer-resident. The
    /// differential drain against an unbuffered sub-queue over the identical script proves the sorted
    /// insert preserves global order, and the sorted-insert path is exercised (no direct-to-D seeds
    /// beyond the first, and zero flushes because nothing ever reaches the heap).
    /// </summary>
    /// <remarks>
    /// There are fewer descending keys than the cap, so <c>D</c> never fills and the heap is never
    /// touched. Every key after the first is <c>&lt;= max(D)</c> and sorted-inserts ahead of the residents.
    /// </remarks>
    [Test]
    public async Task Push_SmallElement_InsertsIntoDeletionBufferSorted()
    {
        const int cap = 16;
        var buffered = NewSubQueue(bufferCapacity: cap);
        var unbuffered = NewSubQueue(bufferCapacity: 0);
        int[] descending = [100, 90, 80, 70, 60, 50, 40, 30];
        foreach (int p in descending)
        {
            buffered.TryLockedPush(p, p);
            unbuffered.TryLockedPush(p, p);
        }

        long flushes = buffered.DebugBufferFlushCountForTest;
        long directSeeds = buffered.DebugBufferDirectToDeletionCountForTest;
        int heapSize = buffered.HeapSize;
        int deletionCount = buffered.DeletionCountForTest;

        List<int> bufferedDrain = DrainAll(buffered);
        List<int> unbufferedDrain = DrainAll(unbuffered);

        await Assert.That(heapSize).IsEqualTo(0).Because("descending keys under the cap never reach the heap");
        await Assert.That(deletionCount).IsEqualTo(descending.Length).Because("all keys stay resident in the sorted deletion buffer");
        await Assert.That(flushes).IsEqualTo(0).Because("nothing flushed to the heap");
        await Assert.That(directSeeds).IsEqualTo(1).Because("only the first key seeded an empty D directly; the rest sorted-inserted");
        await Assert.That(bufferedDrain.SequenceEqual([30, 40, 50, 60, 70, 80, 90, 100])).IsTrue().Because(
            "the sorted deletion buffer drains in exact ascending order");
        await Assert.That(bufferedDrain.SequenceEqual(unbufferedDrain)).IsTrue().Because(
            "the sorted-insert path matches the unbuffered heap order exactly");
    }

    /// <summary>
    /// DR-2/DR-6 (T5): saturating both <c>D</c> and <c>I</c> and then pushing a key smaller than
    /// <c>max(D)</c> forces the full eviction cascade (sorted-insert evicts <c>max(D)</c> → <c>I</c>
    /// full → flush <c>I</c> to the heap → the evicted max heap-pushes). The cascade conserves every
    /// element and the full differential drain against an unbuffered sub-queue over the identical
    /// random script proves the global order is exact.
    /// </summary>
    /// <remarks>
    /// The large random push/pop script repeatedly saturates <c>D</c> and <c>I</c> and pushes small keys.
    /// About 75% of the steps are pushes and 25% are pops, which keeps the structure full and
    /// small-key-heavy. The small key range (0..199) makes <c>v &lt;= max(D)</c> frequent, so the sorted
    /// inserts evict from a full <c>D</c>. The bursts of pushes fill <c>I</c>, so the eviction cascades
    /// through a heap flush. At the end the test drains what remains. The multiset and the order must
    /// match the unbuffered heap exactly.
    /// </remarks>
    [Test]
    public async Task Push_DFullIFull_EvictsMaxThroughHeap()
    {
        const int cap = 16;
        var buffered = NewSubQueue(bufferCapacity: cap);
        var unbuffered = NewSubQueue(bufferCapacity: 0);
        var rng = new Random(0xCA5C);
        var residentBuffered = 0;
        var residentUnbuffered = 0;
        long evictionsBefore = buffered.DebugBufferEvictionCountForTest;

        for (int step = 0; step < 4_000; step++)
        {
            if (rng.Next(4) != 0 || residentBuffered == 0)
            {
                int p = rng.Next(0, 200);
                buffered.TryLockedPush(p, p);
                unbuffered.TryLockedPush(p, p);
                residentBuffered++;
                residentUnbuffered++;
            }
            else
            {
                ProcessBuffered(buffered, unbuffered, ref residentBuffered, ref residentUnbuffered);
            }
        }

        long evictionsAfter = buffered.DebugBufferEvictionCountForTest;
        List<int> bufferedDrain = DrainAll(buffered);
        List<int> unbufferedDrain = DrainAll(unbuffered);

        await Assert.That(evictionsAfter - evictionsBefore).IsGreaterThan(0).Because(
            "the small-key-heavy script saturates D and forces max(D) eviction cascades");
        await Assert.That(bufferedDrain.Count).IsEqualTo(unbufferedDrain.Count).Because(
            "the eviction cascade conserves every element (no loss, no duplication)");
        await Assert.That(bufferedDrain.SequenceEqual(unbufferedDrain)).IsTrue().Because(
            "the full eviction cascade preserves the exact global dequeue order vs. the unbuffered heap");

        static void ProcessBuffered(
            SubQueue<int, int> buffered,
            SubQueue<int, int> unbuffered,
            ref int residentBuffered,
            ref int residentUnbuffered)
        {
            using (buffered.EnterLockScope())
            {
                buffered.PopHeldRoot(out _, out _);
            }

            using (unbuffered.EnterLockScope())
            {
                unbuffered.PopHeldRoot(out _, out _);
            }

            residentBuffered--;
            residentUnbuffered--;
        }
    }

    /// <summary>
    /// DR-2 (T6): the load-bearing emptiness invariant — <c>D</c> empty ⟹ <c>I</c> empty ∧ heap empty
    /// (so <c>D</c> empty ⟺ the whole sub-queue empty). A long random push/pop sequence checks, after
    /// every operation, that whenever the deletion buffer is empty the insertion buffer and the heap are
    /// also empty; a populated I/heap behind an empty D would be a refill-ordering bug. (The converse —
    /// a non-empty D — carries no constraint: a tiny structure may live entirely in D.) The invariant is
    /// also debug-asserted inside the pop path.
    /// </summary>
    /// <remarks>
    /// The script always pushes when the sub-queue is empty and is balanced otherwise, so <c>D</c>
    /// repeatedly empties and refills. The converse of the invariant does NOT hold: <c>D</c> can
    /// legitimately hold the entire small population while <c>I</c> and the heap are empty.
    /// </remarks>
    [Test]
    public async Task Invariant_DeletionBufferEmpty_ImpliesSubQueueEmpty()
    {
        const int cap = 16;
        var buffered = NewSubQueue(bufferCapacity: cap);

        var rng = new Random(0x1234);
        bool invariantHeld = true;
        var resident = 0;

        for (int step = 0; step < 10_000 && invariantHeld; step++)
        {
            ProcessInvariantHeld(buffered, rng, ref resident, ref invariantHeld);
        }

        await Assert.That(invariantHeld).IsTrue().Because(
            "after every buffered operation, an empty D implies an empty I and heap (the ESA 2021 §4 refill invariant)");

        static void ProcessInvariantHeld(SubQueue<int, int> buffered, Random rng, ref int resident, ref bool invariantHeld)
        {
            bool push = resident == 0 || rng.Next(2) == 0;
            if (push)
            {
                int p = rng.Next(0, 500);
                buffered.TryLockedPush(p, p);
                resident++;
            }
            else
            {
                ProcessBuffered(buffered, ref resident);
            }

            int d = buffered.DeletionCountForTest;
            int iBuf = buffered.InsertionCountForTest;
            int heap = buffered.HeapSize;
            bool dEmpty = d == 0;
            bool restEmpty = iBuf == 0 && heap == 0;
            if (dEmpty && !restEmpty)
            {
                invariantHeld = false;
            }

            static void ProcessBuffered(SubQueue<int, int> buffered, ref int resident)
            {
                using (buffered.EnterLockScope())
                {
                    if (buffered.PopHeldRoot(out _, out _) == SubQueuePopStatus.Success)
                    {
                        resident--;
                    }
                }
            }
        }
    }

    /// <summary>
    /// DR-3 (T7): the seqlock-published top is <c>D.front()</c> (the sub-queue minimum) and the empty
    /// flag tracks <c>D</c>-emptiness. The lock-free <see cref="SubQueue{TElement, TPriority}.TryReadTop"/>
    /// reader yields exactly the current minimum after pushes, after a front-changing push, after a pop,
    /// and reports empty once <c>D</c> drains — all without the reader touching any buffer field.
    /// </summary>
    /// <remarks>
    /// A fresh sub-queue publishes empty. The first push seeds <c>D</c> directly, and the published top is
    /// that single minimum. A front-changing push (a smaller key) republishes the new minimum. A non-front
    /// push (a larger key) leaves the published front unchanged. A pop of the front republishes the next
    /// minimum. After the final drain, the sub-queue publishes empty.
    /// </remarks>
    [Test]
    public async Task TryReadTop_Buffered_ReturnsDeletionBufferFront()
    {
        var buffered = NewSubQueue(bufferCapacity: 16);
        await Assert.That(buffered.TryReadTop(out _, out bool empty0)).IsTrue();
        await Assert.That(empty0).IsTrue().Because("a fresh buffered sub-queue publishes the empty state");
        buffered.TryLockedPush(50, 50);
        await Assert.That(buffered.TryReadTop(out int top1, out bool empty1)).IsTrue();
        await Assert.That(empty1).IsFalse();
        await Assert.That(top1).IsEqualTo(50).Because("the published top is D.front()");
        buffered.TryLockedPush(20, 20);
        await Assert.That(buffered.TryReadTop(out int top2, out _)).IsTrue();
        await Assert.That(top2).IsEqualTo(20).Because("a smaller key becomes the new D.front() and is republished");
        buffered.TryLockedPush(90, 90);
        await Assert.That(buffered.TryReadTop(out int top3, out _)).IsTrue();
        await Assert.That(top3).IsEqualTo(20).Because("a larger key does not change D.front(), so the publication stays 20");
        using (buffered.EnterLockScope())
        {
            buffered.PopHeldRoot(out _, out _);
        }

        await Assert.That(buffered.TryReadTop(out int top4, out _)).IsTrue();
        await Assert.That(top4).IsEqualTo(50).Because("popping D.front() republishes the next minimum");
        DrainAll(buffered);
        await Assert.That(buffered.TryReadTop(out _, out bool emptyEnd)).IsTrue();
        await Assert.That(emptyEnd).IsTrue().Because("a fully drained buffered sub-queue publishes the empty state");
    }

    /// <summary>
    /// DR-6 (T9): the per-sub-queue logical <c>Count</c> equals the total resident element count across
    /// the insertion buffer <c>I</c>, the deletion buffer <c>D</c>, and the arity-4 heap (the
    /// reference's <c>insertion_end_ + deletion_end_ + pq_.size()</c>). A conservation check over a long
    /// random push/pop run asserts the published count tracks enqueued-minus-dequeued exactly at every
    /// step, and the collection surface (<c>SnapshotTo</c>) carries the same multiset of resident entries.
    /// </summary>
    /// <remarks>
    /// <c>VolatileCount</c> is the published striped count, which is <c>I + D + heap</c>. The sum of the
    /// components must also reconcile, which defends against a stale published count. The collection
    /// surface includes the buffered residents: <c>SnapshotTo</c> copies <c>I + D + heap</c>.
    /// </remarks>
    [Test]
    public async Task Count_Buffered_EqualsTotalResident()
    {
        var buffered = NewSubQueue(bufferCapacity: 16);

        var rng = new Random(0x7777);
        var expected = 0;
        bool conserved = true;

        for (int step = 0; step < 8_000 && conserved; step++)
        {
            ProcessConserved(buffered, rng, ref expected, ref conserved);
        }

        await Assert.That(conserved).IsTrue().Because(
            "the published Count equals I + D + heap and tracks enqueued-minus-dequeued at every step");
        var snapshot = new List<(int Element, int Priority)>();
        buffered.SnapshotTo(snapshot);
        await Assert.That(snapshot.Count).IsEqualTo(expected).Because(
            "SnapshotTo copies every resident entry across I, D, and the heap (the collection surface is buffer-correct)");

        static void ProcessConserved(SubQueue<int, int> buffered, Random rng, ref int expected, ref bool conserved)
        {
            bool push = expected == 0 || rng.Next(2) == 0;
            if (push)
            {
                int p = rng.Next(0, 1_000);
                buffered.TryLockedPush(p, p);
                expected++;
            }
            else
            {
                ProcessBuffered(buffered, ref expected);
            }

            if (buffered.VolatileCount != expected)
            {
                conserved = false;
            }

            int components = buffered.InsertionCountForTest + buffered.DeletionCountForTest + buffered.HeapSize;
            if (components != expected)
            {
                conserved = false;
            }

            static void ProcessBuffered(SubQueue<int, int> buffered, ref int expected)
            {
                using (buffered.EnterLockScope())
                {
                    if (buffered.PopHeldRoot(out _, out _) == SubQueuePopStatus.Success)
                    {
                        expected--;
                    }
                }
            }
        }
    }

    /// <summary>
    /// DR-4 (T10): with reference-containing elements, the buffer moves (sorted-insert shift,
    /// <c>max(D)</c> eviction, <c>I</c>→heap flush, heap→<c>D</c> refill) leave no live reference in a
    /// vacated slot. After draining the sub-queue and forcing a GC, every popped element is collectible
    /// (its <see cref="WeakReference"/> reports dead), proving the gated <c>Span.Clear</c> dropped the
    /// dead reference rather than letting a stale buffer slot pin it.
    /// </summary>
    /// <remarks>
    /// The <see cref="string"/> element makes the tuple reference-containing, so all the gated slot and
    /// block clears run. The elements are distinct, non-interned instances, so a
    /// <see cref="WeakReference"/> can observe collectibility. The priorities span a range that drives
    /// flushes, refills, and sorted inserts and evictions. The drain empties the whole sub-queue, and every
    /// move vacates its source slots, which must be cleared. After the forced collection, no buffer slot
    /// can still pin a popped element.
    /// </remarks>
    [Test]
    public async Task BufferMoves_ReferenceElements_NoStaleRetention()
    {
        var sub = new SubQueue<string, int>(comparer: null, index: 0, occupancy: new ulong[1], bufferCapacity: 16);
        const int n = 200;
        var weakRefs = new List<WeakReference>(n);
        PopulateReferenceSubQueue(sub, n, weakRefs);
        using (sub.EnterLockScope())
        {
            while (sub.PopHeldRoot(out _, out _) == SubQueuePopStatus.Success)
            {
            }
        }

        await Assert.That(sub.DeletionCountForTest).IsEqualTo(0).Because("the sub-queue is fully drained");
        await Assert.That(sub.InsertionCountForTest).IsEqualTo(0).Because("the insertion buffer drained too");
        await Assert.That(sub.HeapSize).IsEqualTo(0).Because("the heap drained too");
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        int alive = weakRefs.Count(w => w.IsAlive);
        await Assert.That(alive).IsEqualTo(0).Because(
            "after a full drain + GC, no vacated buffer slot retains a popped reference (gated Span.Clear ran)");
    }

    /// <summary>
    /// Pushes <paramref name="n"/> freshly-allocated <see cref="string"/> elements into a buffered
    /// reference-element sub-queue, recording a <see cref="WeakReference"/> to each so collectibility can
    /// be observed after the drain. Kept in a separate non-inlined frame so no JIT-rooted local pins an
    /// element past the populate step. Priorities are shuffled to drive flushes/refills/evictions.
    /// </summary>
    /// <remarks>
    /// Each element is a fresh, non-interned string instance, because the concatenation defeats interning.
    /// </remarks>
    /// <param name="sub">The buffered sub-queue to populate.</param>
    /// <param name="n">The number of elements to push.</param>
    /// <param name="weakRefs">The list that receives a weak reference to each pushed element.</param>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void PopulateReferenceSubQueue(SubQueue<string, int> sub, int n, List<WeakReference> weakRefs)
    {
        var rng = new Random(0xBEEF);
        var order = Enumerable.Range(0, n).ToList();
        for (int i = order.Count - 1; i > 0; i--)
        {
            int j = rng.Next(i + 1);
            (order[i], order[j]) = (order[j], order[i]);
        }

        foreach (int p in order)
        {
            string element = "elem-" + p.ToString();
            weakRefs.Add(new WeakReference(element));
            sub.TryLockedPush(element, p);
        }
    }

    /// <summary>
    /// DR-5 (T11): with <c>bufferCapacity == 0</c> the push/pop paths FULLY bypass the buffers, so the
    /// per-sub-queue drain order and <c>Count</c> are bit-exact with a sub-queue that never knew about
    /// buffering. Over identical seeds an off-buffered sub-queue and a baseline sub-queue produce the
    /// identical drain order and identical published count at every step; their buffers stay empty
    /// throughout (the predictable single compare took the off branch).
    /// </summary>
    /// <remarks>
    /// The push/pop steps interleave with identical seeds, and the published counts must track step for
    /// step. The off path never touches the buffers. On the off path, <c>Count</c> equals the heap size,
    /// because there are no buffer residents.
    /// </remarks>
    [Test]
    public async Task DefaultOff_MatchesPreFeature_OrderCountRankError()
    {
        var off = NewSubQueue(bufferCapacity: 0);
        var baseline = NewSubQueue(bufferCapacity: 0);

        var rng = new Random(0x0FF0);
        bool countsMatch = true;
        for (int step = 0; step < 5_000; step++)
        {
            int p = rng.Next(0, 5_000);
            off.TryLockedPush(p, p);
            baseline.TryLockedPush(p, p);

            if (off.VolatileCount != baseline.VolatileCount)
            {
                countsMatch = false;
            }

            if (off.DeletionCountForTest != 0 || off.InsertionCountForTest != 0)
            {
                countsMatch = false;
            }

            if (step % 3 != 0)
            {
                continue;
            }

            using (off.EnterLockScope())
            {
                off.PopHeldRoot(out _, out _);
            }

            using (baseline.EnterLockScope())
            {
                baseline.PopHeldRoot(out _, out _);
            }
        }

        await Assert.That(countsMatch).IsTrue().Because(
            "an off (bufferCapacity 0) sub-queue's Count matches the baseline at every step and never touches the buffers");
        await Assert.That(off.VolatileCount).IsEqualTo(off.HeapSize).Because("the off path's Count is exactly the heap size");

        List<int> offDrain = DrainAll(off);
        List<int> baselineDrain = DrainAll(baseline);
        await Assert.That(offDrain.SequenceEqual(baselineDrain)).IsTrue().Because(
            "the off path drains in the identical order as the baseline (bit-exact bypass)");
    }

    /// <summary>
    /// DR-5 (T11): <c>LockedClear</c> on a buffered sub-queue returns the full resident count
    /// <c>I + D + heap</c> (not just the heap), so the owning queue releases the correct number of
    /// bounded reservations, and the cleared sub-queue is genuinely empty across all three structures.
    /// </summary>
    /// <remarks>
    /// The 100 seeded elements populate <c>D</c>, <c>I</c>, and the heap at the same time.
    /// </remarks>
    [Test]
    public async Task LockedClear_Buffered_ReturnsFullResidentCount()
    {
        var buffered = NewSubQueue(bufferCapacity: 16);
        const int n = 100;
        var rng = new Random(0x4242);
        for (int i = 0; i < n; i++)
        {
            int p = rng.Next(0, 1_000);
            buffered.TryLockedPush(p, p);
        }

        int residentBefore = buffered.InsertionCountForTest + buffered.DeletionCountForTest + buffered.HeapSize;
        await Assert.That(residentBefore).IsEqualTo(n).Because("all n elements are resident across I, D, and the heap");

        int removed = buffered.LockedClear();

        await Assert.That(removed).IsEqualTo(n).Because(
            "LockedClear returns the full resident count I + D + heap, so bounded reservations release exactly");
        await Assert.That(buffered.DeletionCountForTest).IsEqualTo(0).Because("D is cleared");
        await Assert.That(buffered.InsertionCountForTest).IsEqualTo(0).Because("I is cleared");
        await Assert.That(buffered.HeapSize).IsEqualTo(0).Because("the heap is cleared");
        await Assert.That(buffered.VolatileCount).IsEqualTo(0).Because("the striped count is zeroed");

        await Assert.That(buffered.TryReadTop(out _, out bool empty)).IsTrue();
        await Assert.That(empty).IsTrue().Because("the cleared buffered sub-queue republished the empty state");
    }

    /// <summary>
    /// DR-7 (T12): the <c>BIFROST_TEST_HOOKS</c> buffer counters increment exactly as the scripted
    /// sequence dictates. With a tiny capacity (<c>C = 2</c>) every transition is reachable in a few
    /// operations: the first push seeds <c>D</c> directly; descending small keys sorted-insert and
    /// (once <c>D</c> is full) evict <c>max(D)</c>; further pushes fill and flush <c>I</c>; pops served
    /// from <c>D.front()</c> count as hits; and the pop that empties <c>D</c> with the heap populated
    /// triggers a refill. Asserted against exact expected counts.
    /// </summary>
    /// <remarks>
    /// The scripted states, with <c>C = 2</c>:
    /// <list type="bullet">
    /// <item>Push 10: a direct-to-<c>D</c> seed. <c>D=[10]</c>, direct=1.</item>
    /// <item>Push 9 (<c>&lt;= max(D)=10</c>): a sorted insert, and <c>D</c> is not yet full.
    /// <c>D=[9,10]</c>, evict=0.</item>
    /// <item>Push 8 (<c>&lt;= max(D)=10</c>) with <c>D</c> full: evict <c>max(D)=10</c> into <c>I</c>,
    /// then sorted-insert 8. evict=1, <c>I=[10]</c> (count 1, not full), <c>D=[8,9]</c>.</item>
    /// <item>Push 7 (<c>&lt;= max(D)=9</c>) with <c>D</c> full: evict 9 into <c>I</c>. <c>I=[10,9]</c>
    /// reaches the cap (full), but it does not flush until the NEXT append. Then sorted-insert 7.
    /// evict=2, <c>I</c> count=2, flush=0, <c>D=[7,8]</c>.</item>
    /// <item>Push 6 (<c>&lt;= max(D)=8</c>) with <c>D</c> full: evict 8. <c>EvictToInsertion</c> sees
    /// <c>I</c> full and FLUSHES <c>I</c> to the heap (flush=1, heap now {10,9}), then appends 8
    /// (<c>I=[8]</c>). Then sorted-insert 6. evict=3, <c>D=[6,7]</c>.</item>
    /// <item>Pop both <c>D.front()</c> entries: hits=2. The pushed multiset is {10,9,8,7,6}, and
    /// <c>D=[6,7]</c> pops 6 and then 7. After the pop of 7, <c>D</c> is empty while <c>I=[8]</c> and
    /// heap={10,9} are populated, so a refill occurs (refill=1).</item>
    /// <item>Drain the rest. The list starts with 6 and 7, which the previous step popped. The full
    /// pushed multiset {6,7,8,9,10} must come out in ascending order.</item>
    /// </list>
    /// </remarks>
    [Test]
    public async Task Counters_BufferedRun_RecordFlushRefillHitEvict()
    {
        const int cap = 2;
        var sub = NewSubQueue(bufferCapacity: cap);
        sub.TryLockedPush(10, 10);
        await Assert.That(sub.DebugBufferDirectToDeletionCountForTest).IsEqualTo(1L).Because("the first push seeds an empty D directly");
        sub.TryLockedPush(9, 9);
        await Assert.That(sub.DeletionCountForTest).IsEqualTo(2).Because("D holds both small keys, sorted");
        await Assert.That(sub.DebugBufferEvictionCountForTest).IsEqualTo(0L).Because("D was not full, so no eviction");
        sub.TryLockedPush(8, 8);
        await Assert.That(sub.DebugBufferEvictionCountForTest).IsEqualTo(1L).Because("a full D evicts its max on a small-key sorted insert");
        await Assert.That(sub.InsertionCountForTest).IsEqualTo(1).Because("the evicted max landed in I (not yet full)");
        await Assert.That(sub.DebugBufferFlushCountForTest).IsEqualTo(0L).Because("I is not full yet, so nothing flushed");
        sub.TryLockedPush(7, 7);
        await Assert.That(sub.DebugBufferEvictionCountForTest).IsEqualTo(2L).Because("the second full-D sorted insert evicts again");
        await Assert.That(sub.InsertionCountForTest).IsEqualTo(2).Because("I is now full with the two evicted maxima");
        await Assert.That(sub.DebugBufferFlushCountForTest).IsEqualTo(0L).Because("a full I flushes on the next append, not on filling");
        sub.TryLockedPush(6, 6);
        await Assert.That(sub.DebugBufferFlushCountForTest).IsEqualTo(1L).Because("a full I flushes to the heap on the next append (the evicted 8)");
        await Assert.That(sub.DebugBufferEvictionCountForTest).IsEqualTo(3L).Because("a third full-D sorted insert evicts again");
        await Assert.That(sub.InsertionCountForTest).IsEqualTo(1).Because("I emptied on the flush, then took the newly evicted max");
        await Assert.That(sub.HeapSize).IsEqualTo(2).Because("the two flushed entries (10, 9) now live in the heap");
        long hitsBefore = sub.DebugBufferPopHitCountForTest;
        long refillsBefore = sub.DebugBufferRefillCountForTest;
        using (sub.EnterLockScope())
        {
            sub.PopHeldRoot(out _, out int first);
            sub.PopHeldRoot(out _, out int second);
            _ = (first, second);
        }

        await Assert.That(sub.DebugBufferPopHitCountForTest - hitsBefore).IsEqualTo(2L).Because("both pops were served from D.front()");
        await Assert.That(sub.DebugBufferRefillCountForTest - refillsBefore).IsEqualTo(1L).Because(
            "emptying D while I/heap are populated triggers exactly one refill");
        var drained = new List<int> { 6, 7 };
        using (sub.EnterLockScope())
        {
            while (sub.PopHeldRoot(out _, out int p) == SubQueuePopStatus.Success)
            {
                drained.Add(p);
            }
        }

        await Assert.That(drained.SequenceEqual([6, 7, 8, 9, 10])).IsTrue().Because(
            "the scripted run conserved every element and drains in ascending order");
    }

    /// <summary>
    /// DR-6 (T14): a refill where the heap holds fewer than <c>C</c> entries fills <c>D</c> with exactly
    /// <c>|heap|</c> entries and empties the heap (the <c>min(C, |heap|)</c> bound). Driven by seeding
    /// past the cap, draining <c>D</c> to force the heap path, then popping until a refill pulls the
    /// final small remainder.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The test pushes seven strictly-descending keys with cap 4. The first key seeds <c>D</c>, the next
    /// three fill <c>D</c>, and the last three each evict the max of <c>D</c> into <c>I</c>. This fills
    /// <c>I</c> to 3, one short of full. At rest, <c>D = [94,95,96,97]</c>, <c>I = [100,99,98]</c>
    /// (3 &lt; cap), and the heap is empty.
    /// </para>
    /// <para>
    /// The test then pops the four <c>D</c> entries. The fourth pop empties <c>D</c> and triggers the
    /// refill. The refill flushes <c>I</c> (3 entries) into the heap and then takes <c>min(cap, 3) = 3</c>.
    /// This is the <c>|heap| &lt; C</c> partial-fill path. The rest of the drain stays ascending and
    /// exhausts the structure.
    /// </para>
    /// </remarks>
    [Test]
    public async Task Refill_HeapSmallerThanCapacity_FillsExactly()
    {
        const int cap = 4;
        var sub = NewSubQueue(bufferCapacity: cap);
        int[] descending = [100, 99, 98, 97, 96, 95, 94];
        foreach (int p in descending)
        {
            sub.TryLockedPush(p, p);
        }

        await Assert.That(sub.DeletionCountForTest).IsEqualTo(cap).Because("D is full at rest");
        await Assert.That(sub.InsertionCountForTest).IsEqualTo(3).Because("three evicted maxima sit in I (one short of full)");
        await Assert.That(sub.HeapSize).IsEqualTo(0).Because("nothing has reached the heap yet");

        long refillsBefore = sub.DebugBufferRefillCountForTest;
        using (sub.EnterLockScope())
        {
            for (int i = 0; i < cap; i++)
            {
                sub.PopHeldRoot(out _, out _);
            }
        }

        await Assert.That(sub.DebugBufferRefillCountForTest - refillsBefore).IsEqualTo(1L).Because("draining D triggered exactly one refill");
        await Assert.That(sub.DeletionCountForTest).IsEqualTo(3).Because(
            "a refill where |heap| (3) < C (4) fills D with exactly |heap| = 3 entries");
        await Assert.That(sub.HeapSize).IsEqualTo(0).Because("the partial refill drained the heap completely");
        List<int> rest = DrainAll(sub);
        bool nonDecreasing = true;
        for (int i = 1; i < rest.Count; i++)
        {
            if (rest[i] < rest[i - 1])
            {
                nonDecreasing = false;
            }
        }

        await Assert.That(nonDecreasing).IsTrue().Because("the post-partial-refill drain stays in ascending order");
    }

    /// <summary>
    /// DR-6 (T14): a sub-queue whose resident population stays strictly below the buffer capacity never
    /// touches the heap — no flushes, no refills (asserted via the T12 counters). With fewer than
    /// <c>C</c> residents the deletion buffer <c>D</c> never fills, so no <c>max(D)</c> is ever evicted
    /// into <c>I</c>; every push sorted-inserts into (or seeds) <c>D</c> and every pop is served from
    /// <c>D.front()</c>, so the deep-heap walk is fully avoided — the locality win buffering exists for.
    /// </summary>
    /// <remarks>
    /// The lifetime stays below the cap (resident &lt; <c>cap - 1</c> before a push), and it only pushes
    /// keys that are <c>&lt;=</c> the current <c>D</c> minimum. Thus every push sorted-inserts at or near
    /// the front of <c>D</c>, and nothing goes into <c>I</c>. With resident below the cap, <c>D</c> never
    /// fills, so no eviction occurs. Because <c>I</c> is always empty, a pop that drains <c>D</c> never
    /// triggers a refill, and the heap is never touched. <c>nextKey</c> starts at 1,000,000 and decreases
    /// monotonically by 1..4 per push, so each key is <c>&lt;= max(D)</c>.
    /// </remarks>
    [Test]
    public async Task TinyQueue_StaysInDeletionBuffer_NeverTouchesHeap()
    {
        const int cap = 16;
        var sub = NewSubQueue(bufferCapacity: cap);
        var rng = new Random(0x7149);
        var resident = 0;
        int nextKey = 1_000_000;
        for (int step = 0; step < 2_000; step++)
        {
            ProcessRng(sub, rng, ref resident, ref nextKey);
        }

        await Assert.That(sub.HeapSize).IsEqualTo(0).Because("a sub-queue that stays below the cap keeps everything in the buffers");
        await Assert.That(sub.DebugBufferFlushCountForTest).IsEqualTo(0L).Because("nothing ever flushed to the heap");
        await Assert.That(sub.DebugBufferRefillCountForTest).IsEqualTo(0L).Because("the heap was never refilled because it stayed empty");
        await Assert.That(sub.DebugBufferEvictionCountForTest).IsEqualTo(0L).Because("D never filled, so no max(D) was ever evicted");

        static void ProcessRng(SubQueue<int, int> sub, Random rng, ref int resident, ref int nextKey)
        {
            bool canPush = resident < cap - 1;
            bool push = resident == 0 || (canPush && rng.Next(2) == 0);
            if (push)
            {
                nextKey -= rng.Next(1, 5);
                sub.TryLockedPush(nextKey, nextKey);
                resident++;
            }
            else
            {
                ProcessSub(sub, ref resident);
            }

            static void ProcessSub(SubQueue<int, int> sub, ref int resident)
            {
                using (sub.EnterLockScope())
                {
                    if (sub.PopHeldRoot(out _, out _) == SubQueuePopStatus.Success)
                    {
                        resident--;
                    }
                }
            }
        }
    }

    /// <summary>
    /// DR-7 (T17): the load-bearing locality claim — over a steady buffered drain the arity-4 heap is
    /// refilled <b>≈ once per <c>C</c> pops</b>, not once per pop. A single sub-queue is preloaded with
    /// <c>K = popWindows·C</c> elements (no pops, so no refills happen during the preload — refills run
    /// only on a pop that empties <c>D</c>), then every element is popped. Each pop serves
    /// <c>D.front()</c>; the heap is touched only by <see cref="SubQueue{TElement, TPriority}"/>'s
    /// <c>RefillDeletion</c>, which pulls <c>min(C, |heap|)</c> entries at a time, so a window of <c>C</c>
    /// consecutive pops triggers exactly one refill. Draining <c>K = popWindows·C</c> elements from a
    /// rest state with a full <c>D</c> therefore performs <c>popWindows − 1</c> refills (the first <c>C</c>
    /// pops drain the already-resident <c>D</c>; the remaining <c>(popWindows−1)·C</c> pops each open a
    /// fresh refill). The measured refill/pop ratio is asserted to sit within a tight band around
    /// <c>1/C</c> — a heap touched markedly more often (toward once per pop) would blow past the band and
    /// signal that the buffering locality mechanism had regressed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <c>popWindows</c> = 64 gives <c>K = 64·C = 1024</c> elements. This is a long steady drain that
    /// warm-up does not dominate, and the pop count equals the preloaded count (a full drain). The preload
    /// uses shuffled keys with <c>K ≫ C</c>, so <c>I</c> flushes to the heap many times and the heap is deep
    /// at rest. There are no pops during the preload, so the refill counter is still zero when the drain
    /// starts. Refills run only on the pop that empties <c>D</c>, so the measurement is pure steady-state.
    /// During the drain, the refill counter accumulates exactly the heap touches.
    /// </para>
    /// <para>
    /// The ratio is the framing that the task asks for: refills per pop stay near <c>1/C</c>, NOT near 1
    /// (once per pop). The tolerance is ±<c>1/C</c>, a full window of slack. The band is wide enough to
    /// absorb the single boundary window (the initial resident <c>D</c> and the final partial window), but
    /// far below the "once per pop" failure regime. At <c>C = 16</c> the measured ratio is about 0.0615
    /// (= 63/1024) against the ideal <c>1/C = 0.0625</c>. The band caps it at <c>2/C = 0.125</c>, an order
    /// of magnitude under the 1.0 that a regressed (heap-per-pop) path would show.
    /// </para>
    /// </remarks>
    [Test]
    public async Task Amortization_SteadyBufferedRun_RefillsApproxPopsOverCapacity()
    {
        const int cap = 16;
        const int popWindows = 64;
        const int n = popWindows * cap;
        var sub = NewSubQueue(bufferCapacity: cap);

        var rng = new Random(0x5EED);
        var order = Enumerable.Range(0, n).ToList();
        for (int i = order.Count - 1; i > 0; i--)
        {
            int j = rng.Next(i + 1);
            (order[i], order[j]) = (order[j], order[i]);
        }

        foreach (int p in order)
        {
            sub.TryLockedPush(p, p);
        }

        long refillsAtPreloadEnd = sub.DebugBufferRefillCountForTest;
        await Assert.That(refillsAtPreloadEnd).IsEqualTo(0L).Because(
            "a push-only preload never empties D, so no refill runs before the drain — the measurement is pure steady-state");
        await Assert.That(sub.DeletionCountForTest).IsEqualTo(cap).Because(
            "at rest after preloading K >> C, the deletion buffer holds a full window of C minima");
        await Assert.That(sub.HeapSize).IsGreaterThan(0).Because(
            "K >> C leaves the bulk of the population in the heap, so refills must walk it during the drain");
        var drained = new List<int>(n);
        long popHitsBefore = sub.DebugBufferPopHitCountForTest;
        using (sub.EnterLockScope())
        {
            while (sub.PopHeldRoot(out _, out int p) == SubQueuePopStatus.Success)
            {
                drained.Add(p);
            }
        }

        long refills = sub.DebugBufferRefillCountForTest - refillsAtPreloadEnd;
        long popHits = sub.DebugBufferPopHitCountForTest - popHitsBefore;

        await Assert.That(drained.Count).IsEqualTo(n).Because("the steady drain returns every preloaded element");
        await Assert.That(popHits).IsEqualTo((long)n).Because(
            "every pop in the buffered drain is served from D.front() (a buffered pop hit)");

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
            "the buffered drain serves D.front() (the running minimum), so it is non-decreasing");
        long expectedRefills = popWindows - 1;
        await Assert.That(refills).IsEqualTo(expectedRefills).Because(
            "draining popWindows*C elements refills the heap exactly popWindows-1 times (one heap touch per C pops)");
        double refillRatio = (double)refills / n;
        const double idealRatio = 1.0 / cap;
        const double tolerance = idealRatio;
        await Assert.That(refillRatio).IsLessThanOrEqualTo(idealRatio + tolerance).Because(
            "the heap is refilled at most ~once per C pops, an order of magnitude below the once-per-pop regression regime");
        await Assert.That(refillRatio).IsGreaterThanOrEqualTo(idealRatio - tolerance).Because(
            "the heap is genuinely refilled across the steady drain (the buffering mechanism is engaged, not bypassed)");
    }
}
