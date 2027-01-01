// =============================================================================
// <copyright file="StripeStorage.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Core single-stripe MultiQueue engine storing compact <c>(TPayload, TPriority)</c> entries inline in
/// <see cref="SubQueueBuffer{TElement, TPriority}"/> <c>I</c>/<c>D</c> buffers and an arity-4 min-heap.
/// Direct queues instantiate <c>StripeStorage&lt;TElement, TPriority&gt;</c>; indirect queues instantiate
/// <c>StripeStorage&lt;int, TPriority&gt;</c> paired with a per-stripe <see cref="StripePayloadSlab{TElement}"/>
/// so indirect stripes carry zero inline managed payload references and execute unshared value-type sift and
/// batch paths.
/// </summary>
/// <typeparam name="TPayload">The compact inline payload or integer slab handle.</typeparam>
/// <typeparam name="TPriority">The priority type ordered by the queue's comparer.</typeparam>
internal sealed class StripeStorage<TPayload, TPriority>
{
    internal const int BufferCapacityMax = 16;
    internal const int BoundedCounterSlot = 32;
    internal const int AdaptiveBufferHeapThreshold = 2048;
    internal const int LockFree = 0;
    internal const int LockHeldFast = -1;
    internal const int LockHeldHeavy = -2;
    internal const int PoliteFastReadLimit = 6;
    internal const int PoliteFastSpinLimit = 0;

    private const int ReadRetryLimit = 8;
    private const int InitialCapacity = 16;
    private const int GrowInitialCapacity = InitialCapacity;
    private const ulong TopWriterBit = 1UL;
    private const ulong TopEmptyBit = 2UL;
    private const ulong TopStatusMask = 3UL;
    private const ulong TopVersionStep = 4UL;

    private readonly IComparer<TPriority>? _comparer;
    private readonly int _index;
    private readonly ulong[] _occupancy;
    private readonly int _occupancyWordOffset;
    private readonly ulong _occupancyMask;
    private readonly int[]? _boundedCounter;
    private readonly BoundedSlotCache? _returns;
    private readonly ulong[] _topArena;
    private readonly int _topSlotOffset;
    private readonly PaddedTopSlot<TPriority> _cachedTop;
    private readonly int _bufferCapacity;
    private readonly int _maxBufferCapacity;
    private readonly bool _enableJointRefill;

#pragma warning disable CS0649
    private long _debugOccupancyWriteCount;
    private long _debugBufferFlushCount;
    private long _debugBufferRefillCount;
    private long _debugBufferPopHitCount;
    private long _debugBufferDirectToDeletionCount;
    private long _debugBufferEvictionCount;
#pragma warning restore CS0649

    private uint _emptyEpoch;
    private SubQueueHeader _header;
    private (TPayload Element, TPriority Priority)[] _nodes;
    private SubQueueBuffer<TPayload, TPriority> _insertion;
    private int _insertionCount;
    private SubQueueBuffer<TPayload, TPriority> _deletion;
    private int _deletionCount;
    private bool _rootChanged;
    private bool _journalActive;
    private int _journalCount;
    private (int Index, (TPayload Element, TPriority Priority) Entry)[] _journal = [];

    internal StripeStorage(
        IComparer<TPriority>? comparer,
        int index,
        ulong[] occupancy,
        int bufferCapacity = 0,
        int[]? boundedCounter = null,
        ulong[]? topArena = null,
        int topSlotOffset = -1,
        int occupancyStrideShift = 0,
        BoundedSlotCache? returns = null,
        bool adaptiveBufferCapacity = false,
        bool enableJointRefill = false)
    {
        Debug.Assert(
            bufferCapacity is >= 0 and <= BufferCapacityMax,
            "bufferCapacity must be in [0, BufferCapacityMax].");
        _comparer = PriorityComparerHelpers.InitializeComparer(comparer);
        _index = index;
        _occupancy = occupancy;
        _occupancyWordOffset = (index >> 6) << occupancyStrideShift;
        _occupancyMask = 1UL << (index & 63);
        _bufferCapacity = bufferCapacity;
        _maxBufferCapacity = adaptiveBufferCapacity && bufferCapacity > 0 && !UsesBounceSift && _comparer is null && IsTrustedNonThrowingPriority
            ? BufferCapacityMax
            : bufferCapacity;
        _enableJointRefill = enableJointRefill && bufferCapacity > 0 && _comparer is null && IsTrustedNonThrowingPriority;
        _boundedCounter = boundedCounter;
        _returns = returns;
        _nodes = [];

        if (!UsesInlineCachedTop)
        {
#pragma warning disable SA1129
            _cachedTop = new PaddedTopSlot<TPriority>();
#pragma warning restore SA1129
        }

        if (topArena is not null)
        {
            _topArena = topArena;
            _topSlotOffset = topSlotOffset;
        }
        else
        {
            _topArena = TopSlotArena.Allocate(1, out int alignedOffset);
            _topSlotOffset = alignedOffset;
        }
    }

    internal static bool UseIndirectPayload
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => Unsafe.SizeOf<TPayload>() > 16 || RuntimeHelpers.IsReferenceOrContainsReferences<TPayload>();
    }

    internal static bool IsTrustedNonThrowingPriority
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => typeof(TPriority).IsEnum ||
               typeof(ITrustedNonThrowingComparable).IsAssignableFrom(typeof(TPriority)) ||
               typeof(TPriority) == typeof(int) || typeof(TPriority) == typeof(long) ||
               typeof(TPriority) == typeof(uint) || typeof(TPriority) == typeof(ulong) ||
               typeof(TPriority) == typeof(short) || typeof(TPriority) == typeof(ushort) ||
               typeof(TPriority) == typeof(byte) || typeof(TPriority) == typeof(sbyte) ||
               typeof(TPriority) == typeof(float) || typeof(TPriority) == typeof(double) ||
               typeof(TPriority) == typeof(decimal) || typeof(TPriority) == typeof(char) ||
               typeof(TPriority) == typeof(bool) || typeof(TPriority) == typeof(Half) ||
               typeof(TPriority) == typeof(nint) || typeof(TPriority) == typeof(nuint) ||
               typeof(TPriority) == typeof(Int128) || typeof(TPriority) == typeof(UInt128) ||
               typeof(TPriority) == typeof(DateTime) || typeof(TPriority) == typeof(DateTimeOffset) ||
               typeof(TPriority) == typeof(TimeSpan) || typeof(TPriority) == typeof(DateOnly) ||
               typeof(TPriority) == typeof(TimeOnly) || typeof(TPriority) == typeof(Guid);
    }

    internal bool HasNonThrowingComparer
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _comparer is null && IsTrustedNonThrowingPriority;
    }

    internal bool UsesDefaultComparerPath => _comparer is null;

    internal int VolatileCount => Volatile.Read(ref _header.Count);

    internal int HeapSize => _header.HeapSize;

    internal int BufferCapacityForTest => _bufferCapacity;

    internal int InsertionCountForTest => _insertionCount;

    internal int DeletionCountForTest => _deletionCount;

    internal uint DebugTopVersionForTest => (uint)Volatile.Read(ref _topArena[_topSlotOffset]);

    internal long DebugOccupancyWriteCountForTest => Volatile.Read(ref _debugOccupancyWriteCount);

    internal long DebugBufferFlushCountForTest => Volatile.Read(ref _debugBufferFlushCount);

    internal long DebugBufferRefillCountForTest => Volatile.Read(ref _debugBufferRefillCount);

    internal long DebugBufferPopHitCountForTest => Volatile.Read(ref _debugBufferPopHitCount);

    internal long DebugBufferDirectToDeletionCountForTest => Volatile.Read(ref _debugBufferDirectToDeletionCount);

    internal long DebugBufferEvictionCountForTest => Volatile.Read(ref _debugBufferEvictionCount);

    internal int EffectiveBufferCapacityForTest => CurrentBufferTarget;

    internal bool IsHeapAllocatedForTest => _nodes.Length > 0;

    internal int DebugLockStateForTest => Volatile.Read(ref _header.LockState);

    internal bool IsHeavyLockHeldForTest
    {
        get
        {
            int state = Volatile.Read(ref _header.LockState);
            return state == LockHeldHeavy || (state < 0 && state != LockHeldFast);
        }
    }

#if DEBUG
    internal bool IsLockHeldByCurrentThread
    {
        get
        {
            int state = _header.LockState;
            return state != LockHeldFast && state != LockHeldHeavy && (state & int.MaxValue) == Environment.CurrentManagedThreadId;
        }
    }
#endif

    private static bool UsesInlineCachedTop
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => TopSlot<TPriority>.UsesInline;
    }

    private static bool UsesBounceSift
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => Unsafe.SizeOf<TPriority>() > 8;
    }

    private int CurrentBufferTarget
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _header.HeapSize >= AdaptiveBufferHeapThreshold ? _maxBufferCapacity : _bufferCapacity;
    }

    private TPriority DeletionMax => DeletionSpan(1)[0].Priority;

    internal static int ComputeGrownCapacityForTest(int currentLength) => ComputeGrownCapacity(currentLength);

    internal void DebugForceLockStateForTest(int lockState) => Volatile.Write(ref _header.LockState, lockState);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool IsSettledNonEmptyTop() => (Volatile.Read(ref _topArena[_topSlotOffset]) & TopStatusMask) == 0UL;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryEnterLock()
    {
#if !DEBUG
        if (HasNonThrowingComparer)
        {
            return Volatile.Read(ref _header.LockState) == 0 &&
                Interlocked.CompareExchange(ref _header.LockState, LockHeldFast, 0) == 0;
        }
#endif
        return TryEnterOwnedLock();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryEnterLockPolite()
    {
#if !DEBUG
        if (HasNonThrowingComparer)
        {
            int state = Volatile.Read(ref _header.LockState);
            if (state == 0 && Interlocked.CompareExchange(ref _header.LockState, LockHeldFast, 0) == 0)
            {
                return true;
            }

            return state == LockHeldFast && TryEnterLockPoliteSpin();
        }
#endif
        return TryEnterOwnedLockPolite();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryEnterLockPoliteRetry()
    {
#if !DEBUG
        if (HasNonThrowingComparer)
        {
            if (Volatile.Read(ref _header.LockState) != LockHeldFast)
            {
                return Volatile.Read(ref _header.LockState) == 0 &&
                    Interlocked.CompareExchange(ref _header.LockState, LockHeldFast, 0) == 0;
            }

            return TryEnterLockPoliteSpin();
        }
#endif
        return TryEnterOwnedLockPoliteRetry();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void MarkHeavyLockHeld()
    {
#if !DEBUG
        if (HasNonThrowingComparer)
        {
            Volatile.Write(ref _header.LockState, LockHeldHeavy);
        }
#else
        if (HasNonThrowingComparer)
        {
            Volatile.Write(ref _header.LockState, _header.LockState | int.MinValue);
        }
#endif
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ExitLock()
    {
#if DEBUG
        Debug.Assert(IsLockHeldByCurrentThread, "ExitLock requires the current thread to own the stripe.");
#endif
        if (_header.RecursionDepth > 0)
        {
            _header.RecursionDepth--;
            return;
        }

        Volatile.Write(ref _header.LockState, 0);
    }

    internal LockScope EnterLockScope()
    {
        SpinWait spinner = default;
        while (!TryEnterLock())
        {
            spinner.SpinOnce();
        }

        return new LockScope(this);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ulong ReadRawTopSlotWordHeld() => _topArena[_topSlotOffset];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void PublishTop(in TPriority top, bool empty)
    {
#if DEBUG
        Debug.Assert(IsLockHeldByCurrentThread, "PublishTop requires the sub-queue lock.");
#endif
        ref ulong slot = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_topArena), _topSlotOffset);
        if (UsesInlineCachedTop)
        {
            TopSlot<TPriority>.PublishInline(ref slot, ref _emptyEpoch, in top, empty);
            return;
        }

        ulong version = slot;
        Volatile.Write(ref slot, version | TopWriterBit);
        Volatile.WriteBarrier();

        if (!empty)
        {
            _cachedTop.Set(top);
        }
        else if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
        {
            _cachedTop.Set(default!);
        }

        ulong next = ((version & ~TopStatusMask) + TopVersionStep) | (empty ? TopEmptyBit : 0UL);
        Volatile.Write(ref slot, next);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryReadTop(out TPriority top, out bool empty)
    {
        ref ulong slot = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_topArena), _topSlotOffset);
        if (UsesInlineCachedTop)
        {
            return TopSlot<TPriority>.TryReadInline(ref slot, out top, out empty);
        }

        return TryReadTopFallback(ref slot, out top, out empty);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryReadStableObservation(out ulong version, out bool empty)
    {
        ref ulong slot = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_topArena), _topSlotOffset);
        return TopSlot<TPriority>.TryReadStableObservation(ref slot, out version, out empty);
    }

    internal void DebugForceOddVersionForTest()
        => Volatile.Write(ref _topArena[_topSlotOffset], Volatile.Read(ref _topArena[_topSlotOffset]) | TopWriterBit);

    internal (nint LockOffset, nint CountOffset, nint HeapSizeOffset, nint TopSlotByteOffset, nint InlineTopOffsetDelta, bool UsesInlineTop) GetLayoutOffsetsForTest()
    {
        ref byte baseRef = ref Unsafe.As<SubQueueHeader, byte>(ref _header);
        ref byte arenaStart = ref Unsafe.As<ulong, byte>(ref MemoryMarshal.GetArrayDataReference(_topArena));
        ref byte slotRef = ref Unsafe.As<ulong, byte>(ref _topArena[_topSlotOffset]);
        ref byte inlineRef = ref Unsafe.As<ulong, byte>(ref _topArena[_topSlotOffset + 1]);
        return (
            Unsafe.ByteOffset(ref baseRef, ref Unsafe.As<int, byte>(ref _header.LockState)),
            Unsafe.ByteOffset(ref baseRef, ref Unsafe.As<int, byte>(ref _header.Count)),
            Unsafe.ByteOffset(ref baseRef, ref Unsafe.As<int, byte>(ref _header.HeapSize)),
            Unsafe.ByteOffset(ref arenaStart, ref slotRef),
            Unsafe.ByteOffset(ref slotRef, ref inlineRef),
            UsesInlineCachedTop);
    }

    internal bool HeapPush(TPayload element, TPriority priority)
    {
        if (_header.HeapSize == _nodes.Length)
        {
            Grow();
        }

        int index = _header.HeapSize;
        bool becameRoot;
        if (HasNonThrowingComparer)
        {
            becameRoot = FastMoveUpDefaultComparer(index, element, priority);
        }
        else if (typeof(TPriority).IsValueType && _comparer is null)
        {
            becameRoot = MoveUpDefaultComparer(index, element, priority);
        }
        else
        {
            becameRoot = MoveUpCustomComparer(index, element, priority);
        }

        _header.HeapSize = index + 1;
        return becameRoot;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal bool TryHeapPop(out TPayload element, out TPriority priority, bool trackRoot = false)
        => TryHeapPopCore(out element, out priority, knownNonThrowing: false, trackRoot);

    internal bool TryHeapPeekRoot(out TPayload element, out TPriority priority)
    {
        if (_header.HeapSize == 0)
        {
            element = default!;
            priority = default!;
            return false;
        }

        (element, priority) = _nodes[0];
        return true;
    }

    internal bool TryPeekLiveMin(out TPayload element, out TPriority priority)
    {
        if (_bufferCapacity > 0)
        {
            if (_deletionCount == 0)
            {
                element = default!;
                priority = default!;
                return false;
            }

            (element, priority) = DeletionSpan(_deletionCount)[_deletionCount - 1];
            return true;
        }

        return TryHeapPeekRoot(out element, out priority);
    }

    /// <summary>Ensures that pushing <paramref name="additionalCount"/> items under the lock will not need to reallocate the heap array.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void EnsurePushCapacityHeld(int additionalCount)
    {
        if (_bufferCapacity > 0)
        {
            int targetCap = CurrentBufferTarget;
            int freeWithoutFlush = targetCap - _insertionCount;
            if (HasNonThrowingComparer && _insertionCount == 0 && _header.HeapSize == 0 && _deletionCount < targetCap)
            {
                freeWithoutFlush += targetCap - _deletionCount;
            }

            if (additionalCount > freeWithoutFlush)
            {
                EnsureHeapCapacity(checked(_header.HeapSize + _insertionCount + additionalCount));
            }
        }
        else if (_header.HeapSize + additionalCount > _nodes.Length)
        {
            EnsureHeapCapacity(checked(_header.HeapSize + additionalCount));
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void PushHeld(TPayload element, TPriority priority)
    {
        if (_bufferCapacity > 0)
        {
            if (!HasNonThrowingComparer && _insertionCount == _bufferCapacity)
            {
                BufferedTransaction(element, priority, pop: false, out _, out _);
            }
            else
            {
                BufferedPush(element, priority);
            }
        }
        else
        {
            UnbufferedPush(element, priority);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void PushHeldTrusted(TPayload element, TPriority priority)
    {
        if (_bufferCapacity > 0)
        {
            BufferedPush(element, priority);
        }
        else
        {
            UnbufferedPush(element, priority);
        }
    }

    internal bool TryLockedPush(TPayload element, TPriority priority)
    {
        if (!TryEnterLock())
        {
            return false;
        }

        using var lockScope = new LockScope(this);
        PushHeld(element, priority);
        return true;
    }

    internal bool TryLockedPushBatch(ReadOnlySpan<(TPayload Element, TPriority Priority)> batch, out int pushedCount)
    {
        if (!TryEnterLock())
        {
            pushedCount = 0;
            return false;
        }

        using var lockScope = new LockScope(this);
        PushBatchHeld(batch, out pushedCount);
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void PushBatchHeld(ReadOnlySpan<(TPayload Element, TPriority Priority)> batch, out int pushedCount)
    {
        pushedCount = 0;
        if (HasNonThrowingComparer)
        {
            PushBatchHeldTrusted(batch);
            pushedCount = batch.Length;
            return;
        }

        for (int k = 0; k < batch.Length; k++)
        {
            PushHeld(batch[k].Element, batch[k].Priority);
            pushedCount = k + 1;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void PushBatchHeldTrusted(ReadOnlySpan<(TPayload Element, TPriority Priority)> batch)
    {
        if (batch.Length > BufferCapacityMax)
        {
            MarkHeavyLockHeld();
        }

        if (_bufferCapacity > 0)
        {
            PushBatchBufferedTrusted(batch);
            return;
        }

        bool unbufferedWasEmpty = _header.HeapSize == 0;
        bool unbufferedMinChanged = unbufferedWasEmpty;
        EnsureHeapCapacity(checked(_header.HeapSize + batch.Length));

        int curSize = _header.HeapSize;
        for (int k = 0; k < batch.Length; k++)
        {
            if (FastMoveUpDefaultComparer(curSize++, batch[k].Element, batch[k].Priority))
            {
                unbufferedMinChanged = true;
            }
        }

        _header.HeapSize = curSize;
        if (unbufferedMinChanged)
        {
            PublishTop(MemoryMarshal.GetArrayDataReference(_nodes).Priority, empty: false);
        }

        if (unbufferedWasEmpty)
        {
            SetOccupancyBit();
        }

        Volatile.Write(ref _header.Count, curSize);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void PushBatchBufferedTrusted(ReadOnlySpan<(TPayload Element, TPriority Priority)> batch)
    {
        int initialTargetCap = CurrentBufferTarget;
        int freeWithoutFlush = initialTargetCap - _insertionCount;
        if (_insertionCount == 0 && _header.HeapSize == 0 && _deletionCount < initialTargetCap)
        {
            freeWithoutFlush += initialTargetCap - _deletionCount;
        }

        if (batch.Length > freeWithoutFlush)
        {
            EnsureHeapCapacity(checked(_header.HeapSize + _insertionCount + batch.Length));
        }

        bool wasEmpty = _deletionCount == 0;
        bool minChanged = wasEmpty;
        int startIndex = wasEmpty && batch.Length > 1
            ? SeedEmptyDeletionFromAscendingPrefix(batch, initialTargetCap)
            : 0;

        for (int k = startIndex; k < batch.Length; k++)
        {
            (TPayload elem, TPriority prio) = batch[k];
            if (PushBufferedBatchEntry(elem, prio))
            {
                minChanged = true;
            }
        }

        if (minChanged)
        {
            PublishTop(DeletionSpan(_deletionCount)[_deletionCount - 1].Priority, empty: false);
        }

        if (wasEmpty)
        {
            SetOccupancyBit();
        }

        WriteBufferedCount();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int SeedEmptyDeletionFromAscendingPrefix(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> batch,
        int initialTargetCap)
    {
        int seedLimit = Math.Min(initialTargetCap, batch.Length);
        int asc = 1;
        while (asc < seedLimit && Comparer<TPriority>.Default.Compare(batch[asc].Priority, batch[asc - 1].Priority) >= 0)
        {
            asc++;
        }

        if (asc <= 1)
        {
            return 0;
        }

        Span<(TPayload Element, TPriority Priority)> dSeed = DeletionSpan(asc);
        for (int r = 0; r < asc; r++)
        {
            dSeed[r] = batch[asc - 1 - r];
        }

        _deletionCount = asc;
        CountDirectToDeletion();
        return asc;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool PushBufferedBatchEntry(TPayload elem, TPriority prio)
    {
        if (_deletionCount == 0)
        {
            DirectInsertIntoDeletion(elem, prio);
            return true;
        }

        int targetCap = CurrentBufferTarget;
        int cmpMax = CompareEffective(prio, DeletionMax);
        if (cmpMax <= 0)
        {
            return SortedInsertIntoDeletion(elem, prio, cmpMax < 0, targetCap);
        }

        if (_deletionCount < targetCap && _insertionCount == 0 && _header.HeapSize == 0)
        {
            SortedInsertIntoDeletion(elem, prio, strictlyBelowMax: false, targetCap);
            return false;
        }

        AppendToInsertion(elem, prio);
        return false;
    }

    internal SubQueuePopStatus TryLockedPopBatch(
        Span<(TPayload Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        ref int totalPopped)
    {
        if (!TryEnterLock())
        {
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new LockScope(this);
        return PopBatchHeld(destination, hasUpperBound, upperBound, ref totalPopped);
    }

    internal SubQueuePopStatus TryLockedPopBatchPoliteRetry(
        Span<(TPayload Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        ref int totalPopped)
    {
        if (!TryEnterLockPoliteRetry())
        {
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new LockScope(this);
        return PopBatchHeld(destination, hasUpperBound, upperBound, ref totalPopped);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal SubQueuePopStatus PopBatchHeld(
        Span<(TPayload Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        ref int totalPopped)
    {
        if (destination.Length > BufferCapacityMax)
        {
            MarkHeavyLockHeld();
        }

        if (HasNonThrowingComparer && _bufferCapacity > 0)
        {
            return PopBatchBufferedTrusted(destination, hasUpperBound, upperBound, ref totalPopped);
        }

        if (PopHeldRoot(out TPayload firstElem, out TPriority firstPrio) != SubQueuePopStatus.Success)
        {
            return SubQueuePopStatus.Empty;
        }

        destination[0] = (firstElem, firstPrio);
        totalPopped++;
        int total = 1;
        while (total < destination.Length)
        {
            if (hasUpperBound && TryPeekLiveMin(out _, out TPriority nextMin) && CompareEffective(nextMin, upperBound) > 0)
            {
                break;
            }

            if (PopHeldRoot(out TPayload nextElem, out TPriority nextPrio) != SubQueuePopStatus.Success)
            {
                break;
            }

            destination[total++] = (nextElem, nextPrio);
            totalPopped++;
        }

        return SubQueuePopStatus.Success;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SubQueuePopStatus PopBatchBufferedTrusted(
        Span<(TPayload Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        ref int totalPopped)
    {
        int initialCount = _deletionCount;
        if (initialCount == 0)
        {
            return SubQueuePopStatus.Empty;
        }

        TPriority initialMin = DeletionSpan(initialCount)[initialCount - 1].Priority;
        int popped = 0;
        while (popped < destination.Length)
        {
            int count = _deletionCount;
            if (count == 0)
            {
                break;
            }

            int last = count - 1;
            Span<(TPayload Element, TPriority Priority)> d = DeletionSpan(count);
            (TPayload elem, TPriority prio) = d[last];
            if (popped > 0 && hasUpperBound && CompareEffective(prio, upperBound) > 0)
            {
                break;
            }

            destination[popped++] = (elem, prio);
            CountBufferedPopHit();
            ClearDeletionSlot(last);
            _deletionCount = last;

            if (last == 0 && (_insertionCount > 0 || _header.HeapSize > 0))
            {
                RefillDeletion();
            }
        }

        int remaining = _deletionCount;
        if (remaining == 0)
        {
            PublishTop(initialMin, empty: true);
            Volatile.Write(ref _header.Count, 0);
            ClearOccupancyBit();
        }
        else
        {
            TPriority newMin = DeletionSpan(remaining)[remaining - 1].Priority;
            if (CompareEffective(newMin, initialMin) != 0)
            {
                PublishTop(newMin, empty: false);
            }

            WriteBufferedCount();
        }

        ReleaseBoundedSlotsUnderLock(popped);
        totalPopped += popped;
        return SubQueuePopStatus.Success;
    }

    internal SubQueuePopStatus TryLockedPop(out TPayload element, out TPriority priority)
    {
        if (!TryEnterLock())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new LockScope(this);
        return PopHeldRoot(out element, out priority);
    }

    internal SubQueuePopStatus TryLockedPopPolite(out TPayload element, out TPriority priority)
    {
        if (!TryEnterLockPolite())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new LockScope(this);
        return PopHeldRoot(out element, out priority);
    }

    internal SubQueuePopStatus TryLockedPopPoliteRetry(out TPayload element, out TPriority priority)
    {
        if (!TryEnterLockPoliteRetry())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new LockScope(this);
        return PopHeldRoot(out element, out priority);
    }

    internal SubQueuePopStatus TryLockedPop(out TPayload element, out TPriority priority, out ulong emptyVersion)
    {
        if (!TryEnterLock())
        {
            element = default!;
            priority = default!;
            emptyVersion = 0;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new LockScope(this);
        SubQueuePopStatus status = PopHeldRoot(out element, out priority);
        emptyVersion = status == SubQueuePopStatus.Empty ? _topArena[_topSlotOffset] : 0;
        return status;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal SubQueuePopStatus PopHeldRoot(out TPayload element, out TPriority priority)
    {
#if DEBUG
        Debug.Assert(IsLockHeldByCurrentThread, "PopHeldRoot requires the sub-queue lock held by the caller.");
#endif
        if (_bufferCapacity == 0)
        {
            return UnbufferedPopHeldRoot(out element, out priority);
        }

        if (!HasNonThrowingComparer && _header.Count > 2 && _deletionCount == 1)
        {
            return BufferedTransaction(default!, default!, pop: true, out element, out priority);
        }

        return BufferedPopHeldRoot(out element, out priority);
    }

    internal int LockedClear()
    {
        using (EnterLockScope())
        {
            return ClearHeld();
        }
    }

    internal int ClearHeld()
    {
        int removed = _insertionCount + _deletionCount + _header.HeapSize;
        if (removed > 0)
        {
            MarkHeavyLockHeld();
            if (RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
            {
                Array.Clear(_nodes, 0, _header.HeapSize);
            }

            ClearInsertion(_insertionCount);
            if (_deletionCount > 0)
            {
                ClearDeletionRange(_deletionCount);
            }

            _header.HeapSize = 0;
            _insertionCount = 0;
            _deletionCount = 0;

            PublishTop(default!, empty: true);
            Volatile.Write(ref _header.Count, 0);
            ClearOccupancyBit();
        }

        ReleaseBoundedSlotsUnderLock(removed);
        return removed;
    }

    internal void SnapshotTo(List<(TPayload Element, TPriority Priority)> buffer)
    {
        using (EnterLockScope())
        {
            SnapshotHeldTo(buffer);
        }
    }

    internal void SnapshotHeldTo(List<(TPayload Element, TPriority Priority)> buffer)
    {
        MarkHeavyLockHeld();
        Span<(TPayload Element, TPriority Priority)> ins = InsertionSpan(_insertionCount);
        for (int i = 0; i < ins.Length; i++)
        {
            buffer.Add(ins[i]);
        }

        Span<(TPayload Element, TPriority Priority)> del = DeletionSpan(_deletionCount);
        for (int i = del.Length - 1; i >= 0; i--)
        {
            buffer.Add(del[i]);
        }

        for (int i = 0; i < _header.HeapSize; i++)
        {
            buffer.Add(_nodes[i]);
        }
    }

    internal void SnapshotIndirectHeldTo<TElement>(
        in StripePayloadSlab<TElement> slab,
        List<(TElement Element, TPriority Priority)> buffer)
    {
        MarkHeavyLockHeld();
        Span<(TPayload Element, TPriority Priority)> ins = InsertionSpan(_insertionCount);
        for (int i = 0; i < ins.Length; i++)
        {
            int handle = Unsafe.As<TPayload, int>(ref ins[i].Element);
            buffer.Add((slab.Read(handle), ins[i].Priority));
        }

        Span<(TPayload Element, TPriority Priority)> del = DeletionSpan(_deletionCount);
        for (int i = del.Length - 1; i >= 0; i--)
        {
            int handle = Unsafe.As<TPayload, int>(ref del[i].Element);
            buffer.Add((slab.Read(handle), del[i].Priority));
        }

        for (int i = 0; i < _header.HeapSize; i++)
        {
            int handle = Unsafe.As<TPayload, int>(ref _nodes[i].Element);
            buffer.Add((slab.Read(handle), _nodes[i].Priority));
        }
    }

#if !DEBUG
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryEnterLockPoliteSpin()
    {
        for (int poll = 0; poll < PoliteFastReadLimit; poll++)
        {
            int state = Volatile.Read(ref _header.LockState);
            if (state == 0)
            {
                return Interlocked.CompareExchange(ref _header.LockState, LockHeldFast, 0) == 0;
            }

            if (state != LockHeldFast)
            {
                return false;
            }
        }

        for (int spin = 0; spin < PoliteFastSpinLimit; spin++)
        {
            Thread.SpinWait(1);
            int state = Volatile.Read(ref _header.LockState);
            if (state == 0)
            {
                return Interlocked.CompareExchange(ref _header.LockState, LockHeldFast, 0) == 0;
            }

            if (state != LockHeldFast)
            {
                return false;
            }
        }

        return false;
    }
#endif

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryEnterOwnedLock()
    {
        int owner = Volatile.Read(ref _header.LockState);
        int current = Environment.CurrentManagedThreadId;
        if (owner != LockHeldFast && owner != LockHeldHeavy && (owner & int.MaxValue) == current)
        {
            _header.RecursionDepth++;
            return true;
        }

        return owner == 0 && Interlocked.CompareExchange(ref _header.LockState, current, 0) == 0;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryEnterOwnedLockPolite()
    {
        if (TryEnterOwnedLock())
        {
            return true;
        }

        return TryEnterOwnedLockPoliteRetry();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryEnterOwnedLockPoliteRetry()
    {
        if (!HasNonThrowingComparer)
        {
            return false;
        }

        int current = Environment.CurrentManagedThreadId;
        int totalPolls = Math.Max(1, PoliteFastReadLimit);
        for (int poll = 0; poll < totalPolls; poll++)
        {
            int state = Volatile.Read(ref _header.LockState);
            if (state == 0)
            {
                return Interlocked.CompareExchange(ref _header.LockState, current, 0) == 0;
            }

            if (state != LockHeldFast && state <= 0)
            {
                return false;
            }
        }

        for (int spin = 0; spin < PoliteFastSpinLimit; spin++)
        {
            Thread.SpinWait(1);
            int state = Volatile.Read(ref _header.LockState);
            if (state == 0)
            {
                return Interlocked.CompareExchange(ref _header.LockState, current, 0) == 0;
            }

            if (state != LockHeldFast && state <= 0)
            {
                return false;
            }
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryReadTopFallback(ref ulong slot, out TPriority top, out bool empty)
    {
        SpinWait spinner = default;
        for (int attempt = 0; attempt < ReadRetryLimit; attempt++)
        {
            ulong before = Volatile.Read(ref slot);
            if ((before & TopStatusMask) == TopEmptyBit)
            {
                top = default!;
                empty = true;
                return true;
            }

            if ((before & TopWriterBit) == 0UL && TryReadCachedTopSnapshot(ref slot, before, out top))
            {
                empty = false;
                return true;
            }

            spinner.SpinOnce();
        }

        top = default!;
        empty = false;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryReadCachedTopSnapshot(ref ulong slot, ulong before, out TPriority top)
    {
        TPriority candidate = _cachedTop.Get();
        Volatile.ReadBarrier();
        ulong after = Volatile.Read(ref slot);
        if (before == after)
        {
            top = candidate;
            return true;
        }

        top = default!;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryHeapPopCore(out TPayload element, out TPriority priority, bool knownNonThrowing, bool trackRoot)
    {
        if (_header.HeapSize == 0)
        {
            element = default!;
            priority = default!;
            return false;
        }

        (TPayload Element, TPriority Priority)[] nodes = _nodes;
        ref (TPayload Element, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(nodes);
        (element, priority) = baseRef;

        int last = _header.HeapSize - 1;
        if (last > 0)
        {
            SiftDownPoppedLastNode(ref baseRef, priority, last, knownNonThrowing, trackRoot);
        }

        if (RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
        {
            if (knownNonThrowing || HasNonThrowingComparer)
            {
                Unsafe.Add(ref baseRef, last) = default;
            }
            else
            {
                WriteNode(last, default);
            }
        }

        _header.HeapSize = last;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SiftDownPoppedLastNode(
        ref (TPayload Element, TPriority Priority) baseRef,
        TPriority previousRootPriority,
        int last,
        bool knownNonThrowing,
        bool trackRoot)
    {
        (TPayload Element, TPriority Priority) moving = Unsafe.Add(ref baseRef, last);
        if (knownNonThrowing || HasNonThrowingComparer)
        {
            FastMoveDownDefaultComparer(0, moving.Element, moving.Priority, last);
            if (trackRoot)
            {
                _rootChanged = CompareEffective(baseRef.Priority, previousRootPriority) != 0;
            }

            return;
        }

        if (typeof(TPriority).IsValueType && _comparer is null)
        {
            MoveDownDefaultComparer(0, moving.Element, moving.Priority, last, trackRoot);
            return;
        }

        MoveDownCustomComparer(0, moving.Element, moving.Priority, last, trackRoot);
    }

    private void UnbufferedPush(TPayload element, TPriority priority)
    {
        bool wasEmpty = _header.HeapSize == 0;
        bool publish = HeapPush(element, priority);

        if (publish)
        {
            PublishTop(priority, empty: false);
        }

        if (wasEmpty)
        {
            SetOccupancyBit();
        }

        Volatile.Write(ref _header.Count, _header.HeapSize);
    }

    private SubQueuePopStatus UnbufferedPopHeldRoot(out TPayload element, out TPriority priority)
    {
        bool popped = UsesBounceSift && HasNonThrowingComparer
            ? TryHeapPopCore(out element, out priority, knownNonThrowing: true, trackRoot: false)
            : TryHeapPop(out element, out priority, trackRoot: !HasNonThrowingComparer);
        if (!popped)
        {
            return SubQueuePopStatus.Empty;
        }

        if (_header.HeapSize == 0)
        {
            PublishTop(priority, empty: true);
            Volatile.Write(ref _header.Count, 0);
            ClearOccupancyBit();
        }
        else
        {
            TPriority newRoot = MemoryMarshal.GetArrayDataReference(_nodes).Priority;
            if (HasNonThrowingComparer ? CompareEffective(newRoot, priority) != 0 : _rootChanged)
            {
                PublishTop(newRoot, empty: false);
            }

            Volatile.Write(ref _header.Count, _header.HeapSize);
        }

        ReleaseBoundedSlotsUnderLock(1);
        return SubQueuePopStatus.Success;
    }

    private void BufferedPush(TPayload element, TPriority priority)
    {
        bool wasEmpty = _deletionCount == 0;
        bool publishTop;
        int targetCap = CurrentBufferTarget;

        if (!wasEmpty)
        {
            int cmpMax = CompareEffective(priority, DeletionMax);
            if (cmpMax <= 0)
            {
                publishTop = SortedInsertIntoDeletion(element, priority, cmpMax < 0, targetCap);
            }
            else if (HasNonThrowingComparer && _deletionCount < targetCap && _insertionCount == 0 && _header.HeapSize == 0)
            {
                publishTop = SortedInsertIntoDeletion(element, priority, strictlyBelowMax: false, targetCap);
            }
            else
            {
                AppendToInsertion(element, priority);
                publishTop = false;
            }
        }
        else
        {
            Debug.Assert(
                _insertionCount == 0 && _header.HeapSize == 0,
                "Buffered invariant violated: D is empty on a push but I or the heap still hold entries.");
            DirectInsertIntoDeletion(element, priority);
            publishTop = true;
        }

        if (publishTop)
        {
            PublishTop(priority, empty: false);
        }

        if (wasEmpty)
        {
            SetOccupancyBit();
        }

        WriteBufferedCount();
    }

    private SubQueuePopStatus BufferedPopHeldRoot(out TPayload element, out TPriority priority)
    {
        int count = _deletionCount;
        if (count == 0)
        {
            Debug.Assert(
                _insertionCount == 0 && _header.HeapSize == 0,
                "Buffered invariant violated: D is empty but I or the heap still hold entries.");
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Empty;
        }

        if (!HasNonThrowingComparer && count == 1)
        {
            EnsureHeapCapacity(checked(_header.HeapSize + _insertionCount));
        }

        int last = count - 1;
        Span<(TPayload Element, TPriority Priority)> d = DeletionSpan(count);
        (element, priority) = d[last];
        CountBufferedPopHit();

        ClearDeletionSlot(last);
        _deletionCount = last;

        if (last == 0 && (_insertionCount > 0 || _header.HeapSize > 0))
        {
            RefillDeletion();
        }

        int remaining = _deletionCount;
        if (remaining == 0)
        {
            Debug.Assert(
                _insertionCount == 0 && _header.HeapSize == 0,
                "Buffered invariant violated: D drained to empty but I or the heap still hold entries.");
            PublishTop(priority, empty: true);
            Volatile.Write(ref _header.Count, 0);
            ClearOccupancyBit();
        }
        else
        {
            TPriority newMin = DeletionSpan(remaining)[remaining - 1].Priority;
            if (!HasNonThrowingComparer || CompareEffective(newMin, priority) != 0)
            {
                PublishTop(newMin, empty: false);
            }

            WriteBufferedCount();
        }

        ReleaseBoundedSlotsUnderLock(1);
        return SubQueuePopStatus.Success;
    }

    private void Grow()
    {
        MarkHeavyLockHeld();
        int newCapacity = ComputeGrownCapacity(_nodes.Length);
        Array.Resize(ref _nodes, newCapacity);
    }

    private static int ComputeGrownCapacity(int currentLength)
    {
        const int GrowFactor = 2;
        const int MinimumGrow = 4;

        int newCapacity = GrowFactor * currentLength;
        if ((uint)newCapacity > Array.MaxLength)
        {
            newCapacity = Array.MaxLength;
        }

        int minCapacity = currentLength == 0 ? GrowInitialCapacity : currentLength + MinimumGrow;
        if ((uint)minCapacity > Array.MaxLength)
        {
            minCapacity = Array.MaxLength;
        }

        newCapacity = Math.Max(newCapacity, minCapacity);
        if (newCapacity <= currentLength)
        {
            throw new InvalidOperationException("Sub-queue reached its maximum capacity and cannot grow further.");
        }

        return newCapacity;
    }

    private bool MoveUpDefaultComparer(int index, TPayload element, TPriority priority)
    {
        var nodes = _nodes;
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

        CommitAscent(index, target, element, priority);
        return target == 0;
    }

    private bool MoveUpCustomComparer(int index, TPayload element, TPriority priority)
    {
        var nodes = _nodes;
        var comparer = _comparer!;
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

        CommitAscent(index, target, element, priority);
        return target == 0;
    }

    private void MoveDownDefaultComparer(int index, TPayload element, TPriority priority, int count, bool trackRoot)
    {
        var nodes = _nodes;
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
            _rootChanged = Comparer<TPriority>.Default.Compare(nextRoot, nodes[start].Priority) != 0;
        }

        index = start;
        if (_journalActive)
        {
            for (int i = 0; i < length; i++)
            {
                WriteNode(index, nodes[path[i]]);
                index = path[i];
            }

            WriteNode(index, (element, priority));
        }
        else
        {
            for (int i = 0; i < length; i++)
            {
                nodes[index] = nodes[path[i]];
                index = path[i];
            }

            nodes[index] = (element, priority);
        }
    }

    private void MoveDownCustomComparer(int index, TPayload element, TPriority priority, int count, bool trackRoot)
    {
        var nodes = _nodes;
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
                if (_comparer!.Compare(candidate, minPriority) >= 0)
                {
                    continue;
                }

                minChild = child;
                minPriority = candidate;
            }

            if (_comparer!.Compare(minPriority, priority) >= 0)
            {
                break;
            }

            path[length++] = minChild;
            index = minChild;
        }

        if (trackRoot)
        {
            TPriority nextRoot = length == 0 ? priority : nodes[path[0]].Priority;
            _rootChanged = _comparer!.Compare(nextRoot, nodes[start].Priority) != 0;
        }

        index = start;
        if (_journalActive)
        {
            for (int i = 0; i < length; i++)
            {
                WriteNode(index, nodes[path[i]]);
                index = path[i];
            }

            WriteNode(index, (element, priority));
        }
        else
        {
            for (int i = 0; i < length; i++)
            {
                nodes[index] = nodes[path[i]];
                index = path[i];
            }

            nodes[index] = (element, priority);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CommitAscent(int index, int target, TPayload element, TPriority priority)
    {
        var nodes = _nodes;
        if (_journalActive)
        {
            while (index > target)
            {
                int parent = (index - 1) >> 2;
                WriteNode(index, nodes[parent]);
                index = parent;
            }

            WriteNode(index, (element, priority));
        }
        else
        {
            while (index > target)
            {
                int parent = (index - 1) >> 2;
                nodes[index] = nodes[parent];
                index = parent;
            }

            nodes[index] = (element, priority);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ReleaseBoundedSlotsUnderLock(int releasedCount)
    {
        if (_boundedCounter is { } counter && releasedCount > 0)
        {
            ReleaseBoundedSlotsCore(counter, releasedCount);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ReleaseBoundedSlotsCore(int[] counter, int releasedCount)
    {
        if (_returns is null || !_returns.TryReturn(releasedCount))
        {
            Interlocked.Add(ref counter[BoundedCounterSlot], -releasedCount);
        }
    }

    private bool FastMoveUpDefaultComparer(int index, TPayload element, TPriority priority)
    {
        ref (TPayload Element, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(_nodes);
        while (index > 0)
        {
            int parent = (index - 1) >> 2;
            ref (TPayload Element, TPriority Priority) parentSlot = ref Unsafe.Add(ref baseRef, parent);
            if (Comparer<TPriority>.Default.Compare(priority, parentSlot.Priority) >= 0)
            {
                break;
            }

            Unsafe.Add(ref baseRef, index) = parentSlot;
            index = parent;
        }

        Unsafe.Add(ref baseRef, index) = (element, priority);
        return index == 0;
    }

    private void FastMoveDownDefaultComparer(int index, TPayload element, TPriority priority, int count)
    {
        if (UsesBounceSift)
        {
            FastMoveDownBounce(index, element, priority, count);
            return;
        }

        ref (TPayload Element, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(_nodes);
        while (index <= ((count - 2) >> 2))
        {
            int firstChild = (index << 2) + 1;
            int minChild = firstChild + 3 < count
                ? SelectMinOfFourChildren(ref baseRef, firstChild, out TPriority minPriority)
                : SelectMinOfPartialChildren(ref baseRef, firstChild, count, out minPriority);

            if (Comparer<TPriority>.Default.Compare(minPriority, priority) >= 0)
            {
                break;
            }

            Unsafe.Add(ref baseRef, index) = Unsafe.Add(ref baseRef, minChild);
            index = minChild;
        }

        Unsafe.Add(ref baseRef, index) = (element, priority);
    }

    private void FastMoveDownBounce(int startIndex, TPayload element, TPriority priority, int count)
    {
        ref (TPayload Element, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(_nodes);
        int index = startIndex;

        int fullParents = (count - 1) >> 2;
        while (index < fullParents)
        {
            int firstChild = (index << 2) + 1;
            int minChild = SelectMinOfFourChildren(ref baseRef, firstChild, out _);
            Unsafe.Add(ref baseRef, index) = Unsafe.Add(ref baseRef, minChild);
            index = minChild;
        }

        if (index == fullParents && ((count - 1) & 3) != 0)
        {
            int firstChild = (index << 2) + 1;
            int minChild = SelectMinOfPartialChildren(ref baseRef, firstChild, count, out _);
            Unsafe.Add(ref baseRef, index) = Unsafe.Add(ref baseRef, minChild);
            index = minChild;
        }

        while (index > startIndex)
        {
            int parent = (index - 1) >> 2;
            ref (TPayload Element, TPriority Priority) parentSlot = ref Unsafe.Add(ref baseRef, parent);
            if (Comparer<TPriority>.Default.Compare(priority, parentSlot.Priority) >= 0)
            {
                break;
            }

            Unsafe.Add(ref baseRef, index) = parentSlot;
            index = parent;
        }

        Unsafe.Add(ref baseRef, index) = (element, priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SelectMinOfFourChildren(
        ref (TPayload Element, TPriority Priority) baseRef,
        int firstChild,
        out TPriority minPriority)
    {
        ref (TPayload Element, TPriority Priority) c0 = ref Unsafe.Add(ref baseRef, firstChild);
        int minChild = firstChild;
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

        return minChild;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SelectMinOfPartialChildren(
        ref (TPayload Element, TPriority Priority) baseRef,
        int firstChild,
        int count,
        out TPriority minPriority)
    {
        int minChild = firstChild;
        minPriority = Unsafe.Add(ref baseRef, firstChild).Priority;
        for (int child = firstChild + 1; child < count; child++)
        {
            TPriority candidate = Unsafe.Add(ref baseRef, child).Priority;
            if (Comparer<TPriority>.Default.Compare(candidate, minPriority) >= 0)
            {
                continue;
            }

            minChild = child;
            minPriority = candidate;
        }

        return minChild;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void WriteNode(int index, (TPayload Element, TPriority Priority) entry)
    {
        if (_journalActive)
        {
            RecordOverwrite(index);
        }

        _nodes[index] = entry;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RecordOverwrite(int index)
    {
        if (_journalCount == _journal.Length)
        {
            Array.Resize(ref _journal, Math.Max(32, _journalCount * 2));
        }

        _journal[_journalCount++] = (index, _nodes[index]);
    }

    private SubQueuePopStatus BufferedTransaction(
        TPayload value,
        TPriority key,
        bool pop,
        out TPayload element,
        out TPriority priority)
    {
        var insertion = _insertion;
        var deletion = _deletion;
        int insertionCount = _insertionCount;
        int deletionCount = _deletionCount;
        int size = _header.HeapSize;
        _journalActive = true;
        using var journal = new JournalScope(this);
        try
        {
            if (pop)
            {
                return BufferedPopHeldRoot(out element, out priority);
            }

            BufferedPush(value, key);
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Success;
        }
        catch
        {
            for (int i = _journalCount - 1; i >= 0; i--)
            {
                _nodes[_journal[i].Index] = _journal[i].Entry;
            }

            _insertion = insertion;
            _deletion = deletion;
            _insertionCount = insertionCount;
            _deletionCount = deletionCount;
            _header.HeapSize = size;
            throw;
        }
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct JournalScope(StripeStorage<TPayload, TPriority> stripe) : IDisposable
    {
        public void Dispose()
        {
            stripe._journalActive = false;
            if (RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
            {
                Array.Clear(stripe._journal, 0, stripe._journalCount);
            }

            stripe._journalCount = 0;
        }
    }

    private Span<(TPayload Element, TPriority Priority)> DeletionSpan(int length)
        => SubQueueBuffer<TPayload, TPriority>.AsSpan(ref _deletion, length);

    private Span<(TPayload Element, TPriority Priority)> InsertionSpan(int length)
        => SubQueueBuffer<TPayload, TPriority>.AsSpan(ref _insertion, length);

    private void DirectInsertIntoDeletion(TPayload element, TPriority priority)
    {
        DeletionSpan(1)[0] = (element, priority);
        _deletionCount = 1;
        CountDirectToDeletion();
    }

    private bool SortedInsertIntoDeletion(TPayload element, TPriority priority, bool strictlyBelowMax, int targetCap)
    {
        int count = _deletionCount;
        var original = DeletionSpan(count);

        if (count >= targetCap)
        {
            return SortedInsertWithEviction(original, count, element, priority, strictlyBelowMax);
        }

        return SortedInsertExpanding(original, count, element, priority, strictlyBelowMax);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool SortedInsertWithEviction(
        Span<(TPayload Element, TPriority Priority)> original,
        int count,
        TPayload element,
        TPriority priority,
        bool strictlyBelowMax)
    {
        int hole = FindEvictionInsertionHole(original, count, priority);
        (TPayload Element, TPriority Priority) evicted = original[0];
        CountEviction();
        EvictToInsertion(evicted.Element, evicted.Priority);

        Span<(TPayload Element, TPriority Priority)> full = DeletionSpan(count);
        for (int s = 0; s < hole; s++)
        {
            full[s] = full[s + 1];
        }

        full[hole] = (element, priority);
        return count == 1 ? strictlyBelowMax : hole == count - 1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int FindEvictionInsertionHole(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> original,
        int count,
        TPriority priority)
    {
        if (typeof(TPriority).IsValueType && _comparer is null)
        {
            return FindDefaultValueTypeEvictionHole(original, count, priority);
        }

        var comparer = _comparer!;
        int hole = 0;
        while (hole + 1 < count && comparer.Compare(priority, original[hole + 1].Priority) < 0)
        {
            hole++;
        }

        return hole;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int FindDefaultValueTypeEvictionHole(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> original,
        int count,
        TPriority priority)
    {
        if (count == 16)
        {
            ref (TPayload Element, TPriority Priority) dBase = ref MemoryMarshal.GetReference(original);
            if (Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, 1).Priority) >= 0)
            {
                return 0;
            }

            int idx = Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, 8).Priority) < 0 ? 8 : 0;
            idx += Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, idx + 4).Priority) < 0 ? 4 : 0;
            idx += Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, idx + 2).Priority) < 0 ? 2 : 0;
            idx += Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, idx + 1).Priority) < 0 ? 1 : 0;
            return idx;
        }

        if (count >= 6)
        {
            return BinarySearchEvictionHole(original, count, priority);
        }

        int hole = 0;
        while (hole + 1 < count && Comparer<TPriority>.Default.Compare(priority, original[hole + 1].Priority) < 0)
        {
            hole++;
        }

        return hole;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int BinarySearchEvictionHole(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> original,
        int count,
        TPriority priority)
    {
        ref (TPayload Element, TPriority Priority) dBase = ref MemoryMarshal.GetReference(original);
        if (Comparer<TPriority>.Default.Compare(priority, Unsafe.Add(ref dBase, 1).Priority) >= 0)
        {
            return 0;
        }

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

        return lo;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool SortedInsertExpanding(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> original,
        int count,
        TPayload element,
        TPriority priority,
        bool strictlyBelowMax)
    {
        if (HasNonThrowingComparer && strictlyBelowMax &&
            Comparer<TPriority>.Default.Compare(priority, original[count - 1].Priority) < 0)
        {
            _deletion[count] = (element, priority);
            _deletionCount = count + 1;
            return true;
        }

        int hole = strictlyBelowMax ? FindExpandingInsertionHole(original, count, priority) : 0;
        Span<(TPayload Element, TPriority Priority)> d = DeletionSpan(count + 1);
        for (int s = count; s > hole; s--)
        {
            d[s] = d[s - 1];
        }

        d[hole] = (element, priority);
        _deletionCount = count + 1;
        return hole == count;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int FindExpandingInsertionHole(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> original,
        int count,
        TPriority priority)
    {
        if (typeof(TPriority).IsValueType && _comparer is null)
        {
            return count >= 6
                ? BinarySearchExpandingHole(original, count, priority)
                : LinearScanExpandingDefaultHole(original, count, priority);
        }

        var comparer = _comparer!;
        int hole = 1;
        while (hole < count && comparer.Compare(priority, original[hole].Priority) < 0)
        {
            hole++;
        }

        return hole;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int BinarySearchExpandingHole(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> original,
        int count,
        TPriority priority)
    {
        ref (TPayload Element, TPriority Priority) dBase = ref MemoryMarshal.GetReference(original);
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

        return lo;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int LinearScanExpandingDefaultHole(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> original,
        int count,
        TPriority priority)
    {
        int hole = 1;
        while (hole < count && Comparer<TPriority>.Default.Compare(priority, original[hole].Priority) < 0)
        {
            hole++;
        }

        return hole;
    }

    private void AppendToInsertion(TPayload element, TPriority priority)
    {
        if (_insertionCount >= CurrentBufferTarget)
        {
            FlushInsertion();
        }

        InsertionSpan(_insertionCount + 1)[_insertionCount] = (element, priority);
        _insertionCount++;
    }

    private void EvictToInsertion(TPayload element, TPriority priority) => AppendToInsertion(element, priority);

    private void FlushInsertion()
    {
        MarkHeavyLockHeld();
        int insCount = _insertionCount;
        Span<(TPayload Element, TPriority Priority)> i = InsertionSpan(insCount);
        if (HasNonThrowingComparer)
        {
            EnsureHeapCapacity(checked(_header.HeapSize + insCount));

            int curSize = _header.HeapSize;
            for (int k = 0; k < i.Length; k++)
            {
                FastMoveUpDefaultComparer(curSize++, i[k].Element, i[k].Priority);
            }

            _header.HeapSize = curSize;
        }
        else
        {
            for (int k = 0; k < i.Length; k++)
            {
                HeapPush(i[k].Element, i[k].Priority);
            }
        }

        ClearInsertion(insCount);
        _insertionCount = 0;
        CountFlush();
    }

    private void EnsureHeapCapacity(int needed)
    {
        while (_nodes.Length < needed)
        {
            Grow();
        }
    }

    private void RefillDeletion()
    {
        Debug.Assert(_deletionCount == 0, "RefillDeletion requires an empty deletion buffer.");
        MarkHeavyLockHeld();

        if (_enableJointRefill && _insertionCount > 0)
        {
            RefillDeletionJoint();
            return;
        }

        if (_insertionCount > 0)
        {
            FlushInsertion();
        }

        int take = Math.Min(CurrentBufferTarget, _header.HeapSize);
        Span<(TPayload Element, TPriority Priority)> d = DeletionSpan(take);
        if (HasNonThrowingComparer)
        {
            RefillDeletionTrustedHeap(d, take);
        }
        else
        {
            for (int k = take - 1; k >= 0; k--)
            {
                bool popped = TryHeapPop(out TPayload e, out TPriority p);
                Debug.Assert(popped, "RefillDeletion popped past the heap size.");
                d[k] = (e, p);
            }
        }

        _deletionCount = take;
        CountRefill();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void RefillDeletionTrustedHeap(Span<(TPayload Element, TPriority Priority)> d, int take)
    {
        int curSize = _header.HeapSize;
        (TPayload Element, TPriority Priority)[] nodes = _nodes;
        ref (TPayload Element, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(nodes);
        for (int k = take - 1; k >= 0; k--)
        {
            d[k] = baseRef;
            int last = --curSize;
            if (last <= 0)
            {
                continue;
            }

            (TPayload Element, TPriority Priority) moving = Unsafe.Add(ref baseRef, last);
            FastMoveDownDefaultComparer(0, moving.Element, moving.Priority, last);
        }

        if (RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
        {
            Array.Clear(nodes, curSize, take);
        }

        _header.HeapSize = curSize;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void SortBufferDescending(
        ReadOnlySpan<(TPayload Element, TPriority Priority)> src,
        Span<(TPayload Element, TPriority Priority)> dst)
    {
        int len = src.Length;
        int asc = 1;
        while (asc < len && Comparer<TPriority>.Default.Compare(src[asc].Priority, src[asc - 1].Priority) >= 0)
        {
            asc++;
        }

        for (int r = 0; r < asc; r++)
        {
            dst[r] = src[asc - 1 - r];
        }

        for (int m = asc; m < len; m++)
        {
            (TPayload elem, TPriority prio) = src[m];
            int pos = m;
            while (pos > 0 && Comparer<TPriority>.Default.Compare(prio, dst[pos - 1].Priority) >= 0)
            {
                dst[pos] = dst[pos - 1];
                pos--;
            }

            dst[pos] = (elem, prio);
        }
    }

    private void RefillDeletionJoint()
    {
        int insCount = _insertionCount;
        int initialHeapSize = _header.HeapSize;
        int targetCap = CurrentBufferTarget;
        if (initialHeapSize == 0 && insCount <= targetCap)
        {
            SortBufferDescending(InsertionSpan(insCount), DeletionSpan(insCount));
            ClearInsertion(insCount);
            _insertionCount = 0;
            _deletionCount = insCount;
            CountRefill();
            return;
        }

        SubQueueBuffer<TPayload, TPriority> sortedBuf;
        if (!RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
        {
            Unsafe.SkipInit(out sortedBuf);
        }
        else
        {
            sortedBuf = default;
        }

        Span<(TPayload Element, TPriority Priority)> sortedI = SubQueueBuffer<TPayload, TPriority>.AsSpan(ref sortedBuf, insCount);
        SortBufferDescending(InsertionSpan(insCount), sortedI);

        int curHeapSize = initialHeapSize;
        int take = Math.Min(targetCap, curHeapSize + insCount);
        int iLarge = 0;
        int iSmall = insCount - 1;
        int minRemaining = Math.Max(0, insCount - take);
        if (minRemaining > 0)
        {
            EnsureHeapCapacity(checked(curHeapSize + minRemaining));
        }

        Span<(TPayload Element, TPriority Priority)> d = DeletionSpan(take);
        (TPayload Element, TPriority Priority)[] nodes = _nodes;
        for (int k = take - 1; k >= 0; k--)
        {
            d[k] = TakeNextJointRefillEntry(nodes, sortedI, k, ref curHeapSize, ref iLarge, ref iSmall);
        }

        int leftover = iSmall - iLarge + 1;
        if (leftover > 0)
        {
            EnsureHeapCapacity(checked(curHeapSize + leftover));
            for (int m = iLarge; m <= iSmall; m++)
            {
                FastMoveUpDefaultComparer(curHeapSize++, sortedI[m].Element, sortedI[m].Priority);
            }

            nodes = _nodes;
        }

        if (curHeapSize < initialHeapSize && RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
        {
            Array.Clear(nodes, curHeapSize, initialHeapSize - curHeapSize);
        }

        _header.HeapSize = curHeapSize;
        ClearInsertion(insCount);
        _insertionCount = 0;
        _deletionCount = take;
        CountRefill();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private (TPayload Element, TPriority Priority) TakeNextJointRefillEntry(
        (TPayload Element, TPriority Priority)[] nodes,
        ReadOnlySpan<(TPayload Element, TPriority Priority)> sortedI,
        int k,
        ref int curHeapSize,
        ref int iLarge,
        ref int iSmall)
    {
        int remI = iSmall - iLarge + 1;
        if (curHeapSize == 0 ||
            (remI > 0 && Comparer<TPriority>.Default.Compare(sortedI[iSmall].Priority, MemoryMarshal.GetArrayDataReference(nodes).Priority) <= 0))
        {
            return sortedI[iSmall--];
        }

        ref (TPayload Element, TPriority Priority) baseRef = ref MemoryMarshal.GetArrayDataReference(nodes);
        (TPayload Element, TPriority Priority) entry = baseRef;
        if (remI > k)
        {
            (TPayload repElem, TPriority repPrio) = sortedI[iLarge++];
            FastMoveDownDefaultComparer(0, repElem, repPrio, curHeapSize);
            return entry;
        }

        int last = --curHeapSize;
        if (last > 0)
        {
            (TPayload Element, TPriority Priority) moving = Unsafe.Add(ref baseRef, last);
            FastMoveDownDefaultComparer(0, moving.Element, moving.Priority, last);
        }

        return entry;
    }

    private void WriteBufferedCount()
        => Volatile.Write(ref _header.Count, _insertionCount + _deletionCount + _header.HeapSize);

    private void ClearDeletionSlot(int index)
    {
        if (RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
        {
            DeletionSpan(index + 1).Slice(index, 1).Clear();
        }
    }

    private void ClearDeletionRange(int length)
    {
        if (RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
        {
            DeletionSpan(length).Clear();
        }
    }

    private void ClearInsertion(int length)
    {
        if (RuntimeHelpers.IsReferenceOrContainsReferences<(TPayload, TPriority)>())
        {
            InsertionSpan(length).Clear();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int CompareEffective(TPriority x, TPriority y)
        => typeof(TPriority).IsValueType && _comparer is null
            ? Comparer<TPriority>.Default.Compare(x, y)
            : _comparer!.Compare(x, y);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SetOccupancyBit()
    {
#if DEBUG
        Debug.Assert(IsLockHeldByCurrentThread, "SetOccupancyBit requires the sub-queue lock.");
#endif
        ref ulong word = ref _occupancy[_occupancyWordOffset];
        ulong mask = _occupancyMask;
        if ((Volatile.Read(ref word) & mask) == 0UL)
        {
            Interlocked.Or(ref word, mask);
        }

        CountOccupancyWrite();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ClearOccupancyBit()
    {
#if DEBUG
        Debug.Assert(IsLockHeldByCurrentThread, "ClearOccupancyBit requires the sub-queue lock.");
#endif
        ref ulong word = ref _occupancy[_occupancyWordOffset];
        ulong mask = _occupancyMask;
        if ((Volatile.Read(ref word) & mask) != 0UL)
        {
            Interlocked.And(ref word, ~mask);
        }

        CountOccupancyWrite();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CountOccupancyWrite()
    {
#if BIFROST_TEST_HOOKS
        _debugOccupancyWriteCount++;
#endif
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CountFlush()
    {
#if BIFROST_TEST_HOOKS
        _debugBufferFlushCount++;
#endif
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CountRefill()
    {
#if BIFROST_TEST_HOOKS
        _debugBufferRefillCount++;
#endif
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CountBufferedPopHit()
    {
#if BIFROST_TEST_HOOKS
        _debugBufferPopHitCount++;
#endif
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CountDirectToDeletion()
    {
#if BIFROST_TEST_HOOKS
        _debugBufferDirectToDeletionCount++;
#endif
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CountEviction()
    {
#if BIFROST_TEST_HOOKS
        _debugBufferEvictionCount++;
#endif
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    internal readonly ref struct LockScope(StripeStorage<TPayload, TPriority> owner)
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => owner.ExitLock();
    }
}
