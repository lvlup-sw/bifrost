// =============================================================================
// <copyright file="SubQueue.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Typed facade over <see cref="StripeStorage{TPayload, TPriority}"/> and an optional per-stripe
/// <see cref="StripePayloadSlab{TElement}"/>. Production <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>
/// instances dispatch directly to <see cref="StripeStorage{TPayload, TPriority}"/> arrays without allocating
/// this wrapper; unit tests construct or inspect <see cref="SubQueue{TElement, TPriority}"/> to verify stripe
/// behavior uniformly across direct and indirect payload types.
/// </summary>
/// <typeparam name="TElement">The element type stored alongside each priority.</typeparam>
/// <typeparam name="TPriority">The priority type ordered by the queue's comparer.</typeparam>
internal sealed class SubQueue<TElement, TPriority>
{
    internal const int BufferCapacityMax = StripeStorage<int, TPriority>.BufferCapacityMax;
    internal const int BoundedCounterSlot = StripeStorage<int, TPriority>.BoundedCounterSlot;

    private readonly StripeStorage<TElement, TPriority>? _direct;
    private readonly StripeStorage<int, TPriority>? _indirect;
    private readonly StripePayloadSlab<TElement>[]? _slabs;
    private readonly int _slabIndex;

    internal SubQueue(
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
        if (UseIndirectPayload)
        {
            _indirect = new StripeStorage<int, TPriority>(
                comparer,
                index,
                occupancy,
                bufferCapacity,
                boundedCounter,
                topArena,
                topSlotOffset,
                occupancyStrideShift,
                returns,
                adaptiveBufferCapacity,
                enableJointRefill);
            _slabs = new StripePayloadSlab<TElement>[1];
            _slabIndex = 0;
        }
        else
        {
            _direct = new StripeStorage<TElement, TPriority>(
                comparer,
                index,
                occupancy,
                bufferCapacity,
                boundedCounter,
                topArena,
                topSlotOffset,
                occupancyStrideShift,
                returns,
                adaptiveBufferCapacity,
                enableJointRefill);
        }
    }

    internal SubQueue(StripeStorage<TElement, TPriority> direct)
    {
        _direct = direct;
    }

    internal SubQueue(StripeStorage<int, TPriority> indirect, StripePayloadSlab<TElement>[] slabs, int slabIndex)
    {
        _indirect = indirect;
        _slabs = slabs;
        _slabIndex = slabIndex;
    }

    internal static bool UseIndirectPayload
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => Unsafe.SizeOf<TElement>() > 16 || RuntimeHelpers.IsReferenceOrContainsReferences<TElement>();
    }

    internal bool UsesDefaultComparerPath => UseIndirectPayload ? _indirect!.UsesDefaultComparerPath : _direct!.UsesDefaultComparerPath;

    internal int VolatileCount => UseIndirectPayload ? _indirect!.VolatileCount : _direct!.VolatileCount;

    internal int HeapSize => UseIndirectPayload ? _indirect!.HeapSize : _direct!.HeapSize;

    internal int BufferCapacityForTest => UseIndirectPayload ? _indirect!.BufferCapacityForTest : _direct!.BufferCapacityForTest;

    internal int EffectiveBufferCapacityForTest => UseIndirectPayload ? _indirect!.EffectiveBufferCapacityForTest : _direct!.EffectiveBufferCapacityForTest;

    internal bool IsHeapAllocatedForTest => UseIndirectPayload ? _indirect!.IsHeapAllocatedForTest : _direct!.IsHeapAllocatedForTest;

    internal int InsertionCountForTest => UseIndirectPayload ? _indirect!.InsertionCountForTest : _direct!.InsertionCountForTest;

    internal int DeletionCountForTest => UseIndirectPayload ? _indirect!.DeletionCountForTest : _direct!.DeletionCountForTest;

    internal uint DebugTopVersionForTest => UseIndirectPayload ? _indirect!.DebugTopVersionForTest : _direct!.DebugTopVersionForTest;

    internal long DebugOccupancyWriteCountForTest => UseIndirectPayload ? _indirect!.DebugOccupancyWriteCountForTest : _direct!.DebugOccupancyWriteCountForTest;

    internal long DebugBufferFlushCountForTest => UseIndirectPayload ? _indirect!.DebugBufferFlushCountForTest : _direct!.DebugBufferFlushCountForTest;

    internal long DebugBufferRefillCountForTest => UseIndirectPayload ? _indirect!.DebugBufferRefillCountForTest : _direct!.DebugBufferRefillCountForTest;

    internal long DebugBufferPopHitCountForTest => UseIndirectPayload ? _indirect!.DebugBufferPopHitCountForTest : _direct!.DebugBufferPopHitCountForTest;

    internal long DebugBufferDirectToDeletionCountForTest => UseIndirectPayload ? _indirect!.DebugBufferDirectToDeletionCountForTest : _direct!.DebugBufferDirectToDeletionCountForTest;

    internal long DebugBufferEvictionCountForTest => UseIndirectPayload ? _indirect!.DebugBufferEvictionCountForTest : _direct!.DebugBufferEvictionCountForTest;

    internal int DebugLockStateForTest => UseIndirectPayload ? _indirect!.DebugLockStateForTest : _direct!.DebugLockStateForTest;

    internal bool IsHeavyLockHeldForTest => UseIndirectPayload ? _indirect!.IsHeavyLockHeldForTest : _direct!.IsHeavyLockHeldForTest;

    internal static int ComputeGrownCapacityForTest(int currentLength)
        => StripeStorage<int, TPriority>.ComputeGrownCapacityForTest(currentLength);

    internal void DebugForceLockStateForTest(int lockState)
    {
        if (UseIndirectPayload)
        {
            _indirect!.DebugForceLockStateForTest(lockState);
        }
        else
        {
            _direct!.DebugForceLockStateForTest(lockState);
        }
    }

    internal void MarkHeavyLockHeldForTest()
    {
        if (UseIndirectPayload)
        {
            _indirect!.MarkHeavyLockHeld();
        }
        else
        {
            _direct!.MarkHeavyLockHeld();
        }
    }

    internal bool TryEnterLock() => UseIndirectPayload ? _indirect!.TryEnterLock() : _direct!.TryEnterLock();

    internal bool TryEnterLockPolite() => UseIndirectPayload ? _indirect!.TryEnterLockPolite() : _direct!.TryEnterLockPolite();

    internal void ExitLock()
    {
        if (UseIndirectPayload)
        {
            _indirect!.ExitLock();
        }
        else
        {
            _direct!.ExitLock();
        }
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

    internal void PublishTop(in TPriority top, bool empty)
    {
        if (UseIndirectPayload)
        {
            _indirect!.PublishTop(in top, empty);
        }
        else
        {
            _direct!.PublishTop(in top, empty);
        }
    }

    internal bool TryReadTop(out TPriority top, out bool empty)
        => UseIndirectPayload ? _indirect!.TryReadTop(out top, out empty) : _direct!.TryReadTop(out top, out empty);

    internal bool TryReadStableObservation(out ulong version, out bool empty)
        => UseIndirectPayload ? _indirect!.TryReadStableObservation(out version, out empty) : _direct!.TryReadStableObservation(out version, out empty);

    internal void DebugForceOddVersionForTest()
    {
        if (UseIndirectPayload)
        {
            _indirect!.DebugForceOddVersionForTest();
        }
        else
        {
            _direct!.DebugForceOddVersionForTest();
        }
    }

    internal (nint LockOffset, nint CountOffset, nint HeapSizeOffset, nint TopSlotByteOffset, nint InlineTopOffsetDelta, bool UsesInlineTop) GetLayoutOffsetsForTest()
        => UseIndirectPayload ? _indirect!.GetLayoutOffsetsForTest() : _direct!.GetLayoutOffsetsForTest();

    internal bool HeapPush(TElement element, TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.HeapPush(element, priority);
        }

        ref StripePayloadSlab<TElement> slab = ref _slabs![_slabIndex];
        int handle = slab.Allocate(in element);
        try
        {
            return _indirect!.HeapPush(handle, priority);
        }
        catch
        {
            slab.Rollback(handle);
            throw;
        }
    }

    internal bool TryHeapPop(out TElement element, out TPriority priority, bool trackRoot = false)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryHeapPop(out element, out priority, trackRoot);
        }

        if (!_indirect!.TryHeapPop(out int handle, out priority, trackRoot))
        {
            element = default!;
            return false;
        }

        element = _slabs![_slabIndex].Consume(handle);
        return true;
    }

    internal bool TryHeapPeekRoot(out TElement element, out TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryHeapPeekRoot(out element, out priority);
        }

        if (!_indirect!.TryHeapPeekRoot(out int handle, out priority))
        {
            element = default!;
            return false;
        }

        element = _slabs![_slabIndex].Read(handle);
        return true;
    }

    internal bool TryPeekLiveMin(out TElement element, out TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryPeekLiveMin(out element, out priority);
        }

        if (!_indirect!.TryPeekLiveMin(out int handle, out priority))
        {
            element = default!;
            return false;
        }

        element = _slabs![_slabIndex].Read(handle);
        return true;
    }

    internal bool TryLockedPush(TElement element, TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryLockedPush(element, priority);
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        if (!stripe.TryEnterLock())
        {
            return false;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        ref StripePayloadSlab<TElement> slab = ref _slabs![_slabIndex];
        if (stripe.HasNonThrowingComparer)
        {
            stripe.EnsurePushCapacityHeld(1);
            int handle = slab.Allocate(in element);
            stripe.PushHeldTrusted(handle, priority);
            return true;
        }

        PushIndirectWithRollback(stripe, ref slab, in element, priority);
        return true;
    }

    internal bool TryLockedPushBatch(ReadOnlySpan<(TElement Element, TPriority Priority)> batch, out int pushedCount)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryLockedPushBatch(batch, out pushedCount);
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        if (!stripe.TryEnterLock())
        {
            pushedCount = 0;
            return false;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        ref StripePayloadSlab<TElement> slab = ref _slabs![_slabIndex];
        if (stripe.HasNonThrowingComparer)
        {
            PushIndirectBatchTrusted(stripe, ref slab, batch);
            pushedCount = batch.Length;
            return true;
        }

        pushedCount = 0;
        for (int k = 0; k < batch.Length; k++)
        {
            PushIndirectWithRollback(stripe, ref slab, in batch[k].Element, batch[k].Priority);
            pushedCount = k + 1;
        }

        return true;
    }

    private static void PushIndirectBatchTrusted(
        StripeStorage<int, TPriority> stripe,
        ref StripePayloadSlab<TElement> slab,
        ReadOnlySpan<(TElement Element, TPriority Priority)> batch)
    {
        stripe.EnsurePushCapacityHeld(batch.Length);
        slab.EnsureCapacity(batch.Length);
        var handles = new (int Handle, TPriority Priority)[batch.Length];
        for (int k = 0; k < batch.Length; k++)
        {
            handles[k] = (slab.Allocate(in batch[k].Element), batch[k].Priority);
        }

        stripe.PushBatchHeldTrusted(handles);
    }

    private static void PushIndirectWithRollback(
        StripeStorage<int, TPriority> stripe,
        ref StripePayloadSlab<TElement> slab,
        in TElement element,
        TPriority priority)
    {
        int handle = slab.Allocate(in element);
        try
        {
            stripe.PushHeld(handle, priority);
        }
        catch
        {
            slab.Rollback(handle);
            throw;
        }
    }

    internal SubQueuePopStatus TryLockedPopBatch(
        Span<(TElement Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        ref int totalPopped)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryLockedPopBatch(destination, hasUpperBound, upperBound, ref totalPopped);
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        if (!stripe.TryEnterLock())
        {
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        ref StripePayloadSlab<TElement> slab = ref _slabs![_slabIndex];
        var handles = new (int Handle, TPriority Priority)[destination.Length];
        int popped = 0;
        SubQueuePopStatus status = stripe.PopBatchHeld(handles, hasUpperBound, upperBound, ref popped);
        if (status != SubQueuePopStatus.Success)
        {
            return status;
        }

        for (int k = 0; k < popped; k++)
        {
            destination[k] = (slab.Consume(handles[k].Handle), handles[k].Priority);
        }

        totalPopped += popped;
        return SubQueuePopStatus.Success;
    }

    internal SubQueuePopStatus TryLockedPop(out TElement element, out TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryLockedPop(out element, out priority);
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        if (!stripe.TryEnterLock())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        return PopHeldRoot(out element, out priority);
    }

    internal SubQueuePopStatus TryLockedPopPolite(out TElement element, out TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryLockedPopPolite(out element, out priority);
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        if (!stripe.TryEnterLockPolite())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        return PopHeldRoot(out element, out priority);
    }

    internal SubQueuePopStatus TryLockedPopPoliteRetry(out TElement element, out TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.TryLockedPopPoliteRetry(out element, out priority);
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        if (!stripe.TryEnterLockPoliteRetry())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        return PopHeldRoot(out element, out priority);
    }

    internal SubQueuePopStatus PopHeldRoot(out TElement element, out TPriority priority)
    {
        if (!UseIndirectPayload)
        {
            return _direct!.PopHeldRoot(out element, out priority);
        }

        SubQueuePopStatus status = _indirect!.PopHeldRoot(out int handle, out priority);
        if (status == SubQueuePopStatus.Success)
        {
            element = _slabs![_slabIndex].Consume(handle);
            return SubQueuePopStatus.Success;
        }

        element = default!;
        return status;
    }

    internal int LockedClear()
    {
        if (!UseIndirectPayload)
        {
            return _direct!.LockedClear();
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        using var lockScope = stripe.EnterLockScope();
        int removed = stripe.ClearHeld();
        if (removed > 0)
        {
            _slabs![_slabIndex].Clear();
        }

        return removed;
    }

    internal void SnapshotTo(List<(TElement Element, TPriority Priority)> buffer)
    {
        if (!UseIndirectPayload)
        {
            _direct!.SnapshotTo(buffer);
            return;
        }

        StripeStorage<int, TPriority> stripe = _indirect!;
        using var lockScope = stripe.EnterLockScope();
        stripe.SnapshotIndirectHeldTo(in _slabs![_slabIndex], buffer);
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    internal readonly ref struct LockScope(SubQueue<TElement, TPriority> owner)
    {
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public void Dispose() => owner.ExitLock();
    }
}
