// =============================================================================
// <copyright file="IndirectHeapStorage.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Compact handle-indexed arity-4 min-heap and <c>I</c>/<c>D</c> buffer engine parameterized solely by
/// <typeparamref name="TPriority"/>. Isolates fat value-type payloads (&gt;16 bytes) and managed object
/// references into an external per-stripe payload slab so heap sifts, buffer shifts, evictions, flushes,
/// refills, and rollback journals move only <c>(int Handle, TPriority Priority)</c> pairs with zero
/// payload copies, zero <c>__Canon</c> shared-generic lookups, and zero GC write barriers on value keys.
/// </summary>
/// <typeparam name="TPriority">The priority type ordered by the queue's comparer.</typeparam>
internal sealed class IndirectHeapStorage<TPriority>
{
    private const int InitialCapacity = 16;

    internal (int Handle, TPriority Priority)[] Nodes = [];
    internal SubQueueBuffer<int, TPriority> Insertion;
    internal SubQueueBuffer<int, TPriority> Deletion;
    internal (int Index, (int Handle, TPriority Priority) Entry)[] Journal = [];
    internal int JournalCount;
    internal bool JournalActive;
    internal bool RootChanged;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool HeapPush(
        int handle,
        TPriority priority,
        ref int size,
        IComparer<TPriority>? comparer,
        bool nonThrowing)
    {
        if (size == Nodes.Length)
        {
            int newCap = SubQueue<int, TPriority>.ComputeGrownCapacityForTest(Nodes.Length);
            Array.Resize(ref Nodes, newCap);
        }

        int index = size;
        bool becameRoot;
        if (nonThrowing)
        {
            becameRoot = FastMoveUpDefault(index, handle, priority);
        }
        else if (typeof(TPriority).IsValueType && comparer is null)
        {
            becameRoot = MoveUpDefault(index, handle, priority);
        }
        else
        {
            becameRoot = MoveUpCustom(index, handle, priority, comparer!);
        }

        size = index + 1;
        return becameRoot;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryHeapPop(
        out int handle,
        out TPriority priority,
        ref int size,
        IComparer<TPriority>? comparer,
        bool nonThrowing,
        bool trackRoot)
    {
        if (size == 0)
        {
            handle = default;
            priority = default!;
            return false;
        }

        (int Handle, TPriority Priority)[] nodes = Nodes;
        ref (int Handle, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(nodes);
        (handle, priority) = baseRef;

        int last = size - 1;
        if (last > 0)
        {
            (int Handle, TPriority Priority) moving = Unsafe.Add(ref baseRef, last);
            if (nonThrowing)
            {
                FastMoveDownDefault(0, moving.Handle, moving.Priority, last);
                if (trackRoot)
                {
                    RootChanged = CompareEffective(baseRef.Priority, priority, comparer) != 0;
                }
            }
            else if (typeof(TPriority).IsValueType && comparer is null)
            {
                MoveDownDefault(0, moving.Handle, moving.Priority, last, trackRoot);
            }
            else
            {
                MoveDownCustom(0, moving.Handle, moving.Priority, last, comparer!, trackRoot);
            }
        }

        if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
        {
            if (nonThrowing)
            {
                Unsafe.Add(ref baseRef, last) = default;
            }
            else
            {
                WriteNode(last, default);
            }
        }

        size = last;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool BufferedPush(
        int handle,
        TPriority priority,
        int bufferCapacity,
        ref int size,
        ref int insertionCount,
        ref int deletionCount,
        IComparer<TPriority>? comparer,
        bool nonThrowing,
        ref long debugFlushes,
        ref long debugDirectToDeletion,
        ref long debugEvictions)
    {
        if (deletionCount > 0)
        {
            TPriority maxD = SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, 1)[0].Priority;
            int cmpMax = CompareEffective(priority, maxD, comparer);
            if (cmpMax <= 0)
            {
                return SortedInsertIntoDeletion(
                    handle,
                    priority,
                    cmpMax < 0,
                    bufferCapacity,
                    ref size,
                    ref insertionCount,
                    ref deletionCount,
                    comparer,
                    nonThrowing,
                    ref debugFlushes,
                    ref debugEvictions);
            }

            AppendToInsertion(handle, priority, bufferCapacity, ref size, ref insertionCount, comparer, nonThrowing, ref debugFlushes);
            return false;
        }

        SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, 1)[0] = (handle, priority);
        deletionCount = 1;
#if BIFROST_TEST_HOOKS
        debugDirectToDeletion++;
#endif
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryBufferedPop(
        out int handle,
        out TPriority priority,
        int bufferCapacity,
        ref int size,
        ref int insertionCount,
        ref int deletionCount,
        IComparer<TPriority>? comparer,
        bool nonThrowing,
        ref long debugFlushes,
        ref long debugRefills,
        ref long debugPopHits)
    {
        int count = deletionCount;
        if (count == 0)
        {
            handle = default;
            priority = default!;
            return false;
        }

        if (count == 1)
        {
            EnsureHeapCapacity(checked(size + insertionCount));
        }

        int last = count - 1;
        Span<(int Handle, TPriority Priority)> d = SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, count);
        (handle, priority) = d[last];
#if BIFROST_TEST_HOOKS
        debugPopHits++;
#endif

        if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
        {
            d.Slice(last, 1).Clear();
        }

        deletionCount = last;

        if (last == 0 && (insertionCount > 0 || size > 0))
        {
            RefillDeletion(bufferCapacity, ref size, ref insertionCount, ref deletionCount, comparer, nonThrowing, ref debugFlushes, ref debugRefills);
        }

        return true;
    }

    internal bool BufferedTransaction(
        int handleIn,
        TPriority keyIn,
        bool pop,
        int bufferCapacity,
        ref int size,
        ref int insertionCount,
        ref int deletionCount,
        IComparer<TPriority>? comparer,
        ref long debugFlushes,
        ref long debugRefills,
        ref long debugPopHits,
        ref long debugDirectToDeletion,
        ref long debugEvictions,
        out int poppedHandle,
        out TPriority poppedPriority,
        out bool pushPublishedTop)
    {
        var savedInsertion = Insertion;
        var savedDeletion = Deletion;
        int savedInsCount = insertionCount;
        int savedDelCount = deletionCount;
        int savedSize = size;
        JournalActive = true;
        try
        {
            if (pop)
            {
                pushPublishedTop = false;
                return TryBufferedPop(
                    out poppedHandle,
                    out poppedPriority,
                    bufferCapacity,
                    ref size,
                    ref insertionCount,
                    ref deletionCount,
                    comparer,
                    nonThrowing: false,
                    ref debugFlushes,
                    ref debugRefills,
                    ref debugPopHits);
            }

            pushPublishedTop = BufferedPush(
                handleIn,
                keyIn,
                bufferCapacity,
                ref size,
                ref insertionCount,
                ref deletionCount,
                comparer,
                nonThrowing: false,
                ref debugFlushes,
                ref debugDirectToDeletion,
                ref debugEvictions);
            poppedHandle = default;
            poppedPriority = default!;
            return true;
        }
        catch
        {
            for (int i = JournalCount - 1; i >= 0; i--)
            {
                Nodes[Journal[i].Index] = Journal[i].Entry;
            }

            Insertion = savedInsertion;
            Deletion = savedDeletion;
            insertionCount = savedInsCount;
            deletionCount = savedDelCount;
            size = savedSize;
            throw;
        }
        finally
        {
            JournalActive = false;
            if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
            {
                Array.Clear(Journal, 0, JournalCount);
            }

            JournalCount = 0;
        }
    }

    internal void Clear(ref int size, ref int insertionCount, ref int deletionCount)
    {
        if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
        {
            if (size > 0)
            {
                Array.Clear(Nodes, 0, size);
            }

            if (insertionCount > 0)
            {
                SubQueueBuffer<int, TPriority>.AsSpan(ref Insertion, insertionCount).Clear();
            }

            if (deletionCount > 0)
            {
                SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, deletionCount).Clear();
            }
        }

        size = 0;
        insertionCount = 0;
        deletionCount = 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal TPriority PeekMinDeletionPriority(int deletionCount)
        => SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, deletionCount)[deletionCount - 1].Priority;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal (int Handle, TPriority Priority) PeekMinDeletionEntry(int deletionCount)
        => SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, deletionCount)[deletionCount - 1];

    private bool SortedInsertIntoDeletion(
        int handle,
        TPriority priority,
        bool strictlyBelowMax,
        int bufferCapacity,
        ref int size,
        ref int insertionCount,
        ref int deletionCount,
        IComparer<TPriority>? comparer,
        bool nonThrowing,
        ref long debugFlushes,
        ref long debugEvictions)
    {
        int count = deletionCount;
        Span<(int Handle, TPriority Priority)> original = SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, count);

        if (count == bufferCapacity)
        {
            int hole = 0;
            if (typeof(TPriority).IsValueType && comparer is null)
            {
                if (count == 16)
                {
                    ref (int Handle, TPriority Priority) dBase = ref MemoryMarshal.GetReference(original);
                    if (Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, 1).Priority) < 0)
                    {
                        int idx = Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, 8).Priority) < 0 ? 8 : 0;
                        idx += Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, idx + 4).Priority) < 0 ? 4 : 0;
                        idx += Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, idx + 2).Priority) < 0 ? 2 : 0;
                        idx += Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, idx + 1).Priority) < 0 ? 1 : 0;
                        hole = idx;
                    }
                }
                else if (count >= 6)
                {
                    ref (int Handle, TPriority Priority) dBase = ref MemoryMarshal.GetReference(original);
                    if (Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, 1).Priority) < 0)
                    {
                        int lo = 1;
                        int hi = count - 1;
                        while (lo < hi)
                        {
                            int mid = (lo + hi + 1) >> 1;
                            if (Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, mid).Priority) < 0)
                            {
                                lo = mid;
                            }
                            else
                            {
                                hi = mid - 1;
                            }
                        }

                        hole = lo;
                    }
                }
                else
                {
                    while (hole + 1 < count && Comparer<TPriority>.Default.Compare(priority, original[hole + 1].Priority) < 0)
                    {
                        hole++;
                    }
                }
            }
            else
            {
                var cmp = comparer!;
                while (hole + 1 < count && cmp.Compare(priority, original[hole + 1].Priority) < 0)
                {
                    hole++;
                }
            }

            (int Handle, TPriority Priority) evicted = original[0];
#if BIFROST_TEST_HOOKS
            debugEvictions++;
#endif
            AppendToInsertion(evicted.Handle, evicted.Priority, bufferCapacity, ref size, ref insertionCount, comparer, nonThrowing, ref debugFlushes);

            Span<(int Handle, TPriority Priority)> full = SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, count);
            if (hole > 0)
            {
                full.Slice(1, hole).CopyTo(full.Slice(0, hole));
            }

            full[hole] = (handle, priority);
            return count == 1 ? strictlyBelowMax : hole == count - 1;
        }
        else
        {
            if (nonThrowing && strictlyBelowMax &&
                Comparer<TPriority>.Default.Compare(priority, original[count - 1].Priority) < 0)
            {
                Deletion[count] = (handle, priority);
                deletionCount = count + 1;
                return true;
            }

            int hole = strictlyBelowMax ? 1 : 0;
            if (strictlyBelowMax)
            {
                if (typeof(TPriority).IsValueType && comparer is null)
                {
                    if (count >= 6)
                    {
                        ref (int Handle, TPriority Priority) dBase = ref MemoryMarshal.GetReference(original);
                        int lo = 1;
                        int hi = count;
                        while (lo < hi)
                        {
                            int mid = (lo + hi) >> 1;
                            if (Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, mid).Priority) < 0)
                            {
                                lo = mid + 1;
                            }
                            else
                            {
                                hi = mid;
                            }
                        }

                        hole = lo;
                    }
                    else
                    {
                        while (hole < count && Comparer<TPriority>.Default.Compare(priority, original[hole].Priority) < 0)
                        {
                            hole++;
                        }
                    }
                }
                else
                {
                    var cmp = comparer!;
                    while (hole < count && cmp.Compare(priority, original[hole].Priority) < 0)
                    {
                        hole++;
                    }
                }
            }

            Span<(int Handle, TPriority Priority)> d = SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, count + 1);
            int shift = count - hole;
            if (shift > 0)
            {
                d.Slice(hole, shift).CopyTo(d.Slice(hole + 1, shift));
            }

            d[hole] = (handle, priority);
            deletionCount = count + 1;
            return hole == count;
        }
    }

    private void AppendToInsertion(
        int handle,
        TPriority priority,
        int bufferCapacity,
        ref int size,
        ref int insertionCount,
        IComparer<TPriority>? comparer,
        bool nonThrowing,
        ref long debugFlushes)
    {
        if (insertionCount == bufferCapacity)
        {
            FlushInsertion(ref size, ref insertionCount, comparer, nonThrowing, ref debugFlushes);
        }

        SubQueueBuffer<int, TPriority>.AsSpan(ref Insertion, insertionCount + 1)[insertionCount] = (handle, priority);
        insertionCount++;
    }

    private void EnsureHeapCapacity(int needed)
    {
        while (Nodes.Length < needed)
        {
            int newCap = SubQueue<int, TPriority>.ComputeGrownCapacityForTest(Nodes.Length);
            Array.Resize(ref Nodes, newCap);
        }
    }

    private void FlushInsertion(
        ref int size,
        ref int insertionCount,
        IComparer<TPriority>? comparer,
        bool nonThrowing,
        ref long debugFlushes)
    {
        int insCount = insertionCount;
        Span<(int Handle, TPriority Priority)> ins = SubQueueBuffer<int, TPriority>.AsSpan(ref Insertion, insCount);
        if (nonThrowing)
        {
            EnsureHeapCapacity(checked(size + insCount));

            int curSize = size;
            for (int k = 0; k < ins.Length; k++)
            {
                FastMoveUpDefault(curSize++, ins[k].Handle, ins[k].Priority);
            }

            size = curSize;
        }
        else
        {
            for (int k = 0; k < ins.Length; k++)
            {
                HeapPush(ins[k].Handle, ins[k].Priority, ref size, comparer, nonThrowing: false);
            }
        }

        if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
        {
            ins.Clear();
        }

        insertionCount = 0;
#if BIFROST_TEST_HOOKS
        debugFlushes++;
#endif
    }

    private void RefillDeletion(
        int bufferCapacity,
        ref int size,
        ref int insertionCount,
        ref int deletionCount,
        IComparer<TPriority>? comparer,
        bool nonThrowing,
        ref long debugFlushes,
        ref long debugRefills)
    {
        if (insertionCount > 0)
        {
            FlushInsertion(ref size, ref insertionCount, comparer, nonThrowing, ref debugFlushes);
        }

        int take = Math.Min(bufferCapacity, size);
        Span<(int Handle, TPriority Priority)> d = SubQueueBuffer<int, TPriority>.AsSpan(ref Deletion, take);
        if (nonThrowing)
        {
            int curSize = size;
            (int Handle, TPriority Priority)[] nodes = Nodes;
            ref (int Handle, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(nodes);
            for (int k = take - 1; k >= 0; k--)
            {
                d[k] = baseRef;
                int last = --curSize;
                if (last > 0)
                {
                    (int Handle, TPriority Priority) moving = Unsafe.Add(ref baseRef, last);
                    FastMoveDownDefault(0, moving.Handle, moving.Priority, last);
                }
            }

            if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
            {
                Array.Clear(nodes, curSize, take);
            }

            size = curSize;
        }
        else
        {
            for (int k = take - 1; k >= 0; k--)
            {
                bool popped = TryHeapPop(out int h, out TPriority p, ref size, comparer, nonThrowing: false, trackRoot: false);
                Debug.Assert(popped, "RefillDeletion popped past the heap size.");
                d[k] = (h, p);
            }
        }

        deletionCount = take;
#if BIFROST_TEST_HOOKS
        debugRefills++;
#endif
    }

    private bool FastMoveUpDefault(int index, int handle, TPriority priority)
    {
        ref (int Handle, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(Nodes);
        while (index > 0)
        {
            int parent = (index - 1) >> 2;
            ref (int Handle, TPriority Priority) parentSlot = ref Unsafe.Add(ref baseRef, parent);
            if (Comparer<TPriority>.Default.Compare(priority, parentSlot.Priority) >= 0)
            {
                break;
            }

            Unsafe.Add(ref baseRef, index) = parentSlot;
            index = parent;
        }

        Unsafe.Add(ref baseRef, index) = (handle, priority);
        return index == 0;
    }

    private void FastMoveDownDefault(int index, int handle, TPriority priority, int count)
    {
        if (Unsafe.SizeOf<TPriority>() > 8)
        {
            FastMoveDownBounce(index, handle, priority, count);
            return;
        }

        ref (int Handle, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(Nodes);
        while (index <= ((count - 2) >> 2))
        {
            int firstChild = (index << 2) + 1;

            int minChild;
            TPriority minPriority;

            if (firstChild + 3 < count)
            {
                ref (int Handle, TPriority Priority) c0 = ref Unsafe.Add(ref baseRef, firstChild);
                minChild = firstChild;
                minPriority = c0.Priority;

                TPriority p1 = Unsafe.Add(ref c0, 1).Priority;
                if (Comparer<TPriority>.Default.Compare(p1, minPriority) < 0)
                {
                    minChild = firstChild + 1;
                    minPriority = p1;
                }

                TPriority p2 = Unsafe.Add(ref c0, 2).Priority;
                if (Comparer<TPriority>.Default.Compare(p2, minPriority) < 0)
                {
                    minChild = firstChild + 2;
                    minPriority = p2;
                }

                TPriority p3 = Unsafe.Add(ref c0, 3).Priority;
                if (Comparer<TPriority>.Default.Compare(p3, minPriority) < 0)
                {
                    minChild = firstChild + 3;
                    minPriority = p3;
                }
            }
            else
            {
                minChild = firstChild;
                minPriority = Unsafe.Add(ref baseRef, firstChild).Priority;
                for (int child = firstChild + 1; child < count; child++)
                {
                    TPriority candidate = Unsafe.Add(ref baseRef, child).Priority;
                    if (Comparer<TPriority>.Default.Compare(candidate, minPriority) < 0)
                    {
                        minChild = child;
                        minPriority = candidate;
                    }
                }
            }

            if (Comparer<TPriority>.Default.Compare(minPriority, priority) >= 0)
            {
                break;
            }

            Unsafe.Add(ref baseRef, index) = Unsafe.Add(ref baseRef, minChild);
            index = minChild;
        }

        Unsafe.Add(ref baseRef, index) = (handle, priority);
    }

    private void FastMoveDownBounce(int startIndex, int handle, TPriority priority, int count)
    {
        ref (int Handle, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(Nodes);
        int index = startIndex;

        while (index <= ((count - 2) >> 2))
        {
            int firstChild = (index << 2) + 1;

            int minChild;
            if (firstChild + 3 < count)
            {
                ref (int Handle, TPriority Priority) c0 = ref Unsafe.Add(ref baseRef, firstChild);
                minChild = firstChild;
                TPriority minPriority = c0.Priority;

                TPriority p1 = Unsafe.Add(ref c0, 1).Priority;
                if (Comparer<TPriority>.Default.Compare(p1, minPriority) < 0)
                {
                    minChild = firstChild + 1;
                    minPriority = p1;
                }

                TPriority p2 = Unsafe.Add(ref c0, 2).Priority;
                if (Comparer<TPriority>.Default.Compare(p2, minPriority) < 0)
                {
                    minChild = firstChild + 2;
                    minPriority = p2;
                }

                TPriority p3 = Unsafe.Add(ref c0, 3).Priority;
                if (Comparer<TPriority>.Default.Compare(p3, minPriority) < 0)
                {
                    minChild = firstChild + 3;
                }
            }
            else
            {
                minChild = firstChild;
                TPriority minPriority = Unsafe.Add(ref baseRef, firstChild).Priority;
                for (int child = firstChild + 1; child < count; child++)
                {
                    TPriority candidate = Unsafe.Add(ref baseRef, child).Priority;
                    if (Comparer<TPriority>.Default.Compare(candidate, minPriority) < 0)
                    {
                        minChild = child;
                        minPriority = candidate;
                    }
                }
            }

            Unsafe.Add(ref baseRef, index) = Unsafe.Add(ref baseRef, minChild);
            index = minChild;
        }

        while (index > startIndex)
        {
            int parent = (index - 1) >> 2;
            ref (int Handle, TPriority Priority) parentSlot = ref Unsafe.Add(ref baseRef, parent);
            if (Comparer<TPriority>.Default.Compare(priority, parentSlot.Priority) >= 0)
            {
                break;
            }

            Unsafe.Add(ref baseRef, index) = parentSlot;
            index = parent;
        }

        Unsafe.Add(ref baseRef, index) = (handle, priority);
    }

    private bool MoveUpDefault(int index, int handle, TPriority priority)
    {
        var nodes = Nodes;
        int target = index;
        while (target > 0)
        {
            int parent = (target - 1) >> 2;
            if (Comparer<TPriority>.Default.Compare(priority, nodes[parent].Priority) >= 0)
            {
                break;
            }

            target = parent;
        }

        CommitAscent(index, target, handle, priority);
        return target == 0;
    }

    private bool MoveUpCustom(int index, int handle, TPriority priority, IComparer<TPriority> comparer)
    {
        var nodes = Nodes;
        int target = index;
        while (target > 0)
        {
            int parent = (target - 1) >> 2;
            if (comparer.Compare(priority, nodes[parent].Priority) >= 0)
            {
                break;
            }

            target = parent;
        }

        CommitAscent(index, target, handle, priority);
        return target == 0;
    }

    private void CommitAscent(int index, int target, int handle, TPriority priority)
    {
        var nodes = Nodes;
        if (JournalActive)
        {
            while (index > target)
            {
                int parent = (index - 1) >> 2;
                WriteNode(index, nodes[parent]);
                index = parent;
            }

            WriteNode(index, (handle, priority));
        }
        else
        {
            while (index > target)
            {
                int parent = (index - 1) >> 2;
                nodes[index] = nodes[parent];
                index = parent;
            }

            nodes[index] = (handle, priority);
        }
    }

    private void MoveDownDefault(int index, int handle, TPriority priority, int count, bool trackRoot)
    {
        var nodes = Nodes;
        Span<int> path = stackalloc int[16];
        int length = 0;
        int start = index;
        int lastParent = (count - 2) >> 2;
        while (index <= lastParent)
        {
            int firstChild = (index << 2) + 1;
            int minChild = firstChild;
            TPriority minPriority = nodes[firstChild].Priority;
            int lastChild = Math.Min(firstChild + 3, count - 1);
            for (int child = firstChild + 1; child <= lastChild; child++)
            {
                TPriority candidate = nodes[child].Priority;
                if (Comparer<TPriority>.Default.Compare(candidate, minPriority) >= 0)
                {
                    continue;
                }

                minChild = child;
                minPriority = candidate;
            }

            if (Comparer<TPriority>.Default.Compare(minPriority, priority) >= 0)
            {
                break;
            }

            path[length++] = minChild;
            index = minChild;
        }

        if (trackRoot)
        {
            TPriority nextRoot = length == 0 ? priority : nodes[path[0]].Priority;
            RootChanged = Comparer<TPriority>.Default.Compare(nextRoot, nodes[start].Priority) != 0;
        }

        CommitDescent(start, length, path, handle, priority);
    }

    private void MoveDownCustom(int index, int handle, TPriority priority, int count, IComparer<TPriority> comparer, bool trackRoot)
    {
        var nodes = Nodes;
        Span<int> path = stackalloc int[16];
        int length = 0;
        int start = index;
        int lastParent = (count - 2) >> 2;
        while (index <= lastParent)
        {
            int firstChild = (index << 2) + 1;
            int minChild = firstChild;
            TPriority minPriority = nodes[firstChild].Priority;
            int lastChild = Math.Min(firstChild + 3, count - 1);
            for (int child = firstChild + 1; child <= lastChild; child++)
            {
                TPriority candidate = nodes[child].Priority;
                if (comparer.Compare(candidate, minPriority) >= 0)
                {
                    continue;
                }

                minChild = child;
                minPriority = candidate;
            }

            if (comparer.Compare(minPriority, priority) >= 0)
            {
                break;
            }

            path[length++] = minChild;
            index = minChild;
        }

        if (trackRoot)
        {
            TPriority nextRoot = length == 0 ? priority : nodes[path[0]].Priority;
            RootChanged = comparer.Compare(nextRoot, nodes[start].Priority) != 0;
        }

        CommitDescent(start, length, path, handle, priority);
    }

    private void CommitDescent(int index, int length, ReadOnlySpan<int> path, int handle, TPriority priority)
    {
        var nodes = Nodes;
        if (JournalActive)
        {
            for (int i = 0; i < length; i++)
            {
                WriteNode(index, nodes[path[i]]);
                index = path[i];
            }

            WriteNode(index, (handle, priority));
        }
        else
        {
            for (int i = 0; i < length; i++)
            {
                nodes[index] = nodes[path[i]];
                index = path[i];
            }

            nodes[index] = (handle, priority);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void WriteNode(int index, (int Handle, TPriority Priority) entry)
    {
        if (JournalActive)
        {
            RecordOverwrite(index);
        }

        Nodes[index] = entry;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RecordOverwrite(int index)
    {
        if (JournalCount == Journal.Length)
        {
            Array.Resize(ref Journal, Math.Max(InitialCapacity * 2, JournalCount * 2));
        }

        Journal[JournalCount++] = (index, Nodes[index]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int CompareEffective(TPriority x, TPriority y, IComparer<TPriority>? comparer)
        => typeof(TPriority).IsValueType && comparer is null
            ? Comparer<TPriority>.Default.Compare(x, y)
            : comparer!.Compare(x, y);
}
