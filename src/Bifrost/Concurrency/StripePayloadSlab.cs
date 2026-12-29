// =============================================================================
// <copyright file="StripePayloadSlab.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Per-stripe fixed-chunk union-slot payload storage for indirect <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>
/// instantiations (reference types and value types larger than 16 bytes). Mutated exclusively under the owning stripe's
/// writer lock so slot allocation and release require zero additional synchronization, zero array-doubling payload copies,
/// and zero parallel free-handle arrays.
/// </summary>
/// <typeparam name="TElement">The payload element type.</typeparam>
internal struct StripePayloadSlab<TElement>
{
    private const int ChunkShift = 6;
    private const int ChunkSize = 1 << ChunkShift;
    private const int ChunkMask = ChunkSize - 1;
    private const int InitialDirectoryLength = 4;

    private struct PayloadSlot
    {
        internal int NextFree;
        internal TElement Value;
    }

    private PayloadSlot[][]? _chunks;
    private int _chunkCount;
    private int _highWater;
    private int _freeHead;
    private bool _initialized;

    /// <summary>Ensures that at least <paramref name="additionalSlots"/> handles can be allocated without throwing.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void EnsureCapacity(int additionalSlots)
    {
        if (!_initialized)
        {
            _freeHead = -1;
            _initialized = true;
        }

        int requiredHighWater = _highWater + additionalSlots;
        int requiredChunks = (requiredHighWater + ChunkMask) >> ChunkShift;
        if (requiredChunks > _chunkCount)
        {
            GrowChunksTo(requiredChunks);
        }
    }

    /// <summary>Allocates a handle and stores <paramref name="element"/> under the owning stripe lock.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int Allocate(in TElement element)
    {
        if (_initialized && _freeHead >= 0)
        {
            int reused = _freeHead;
            PayloadSlot[] chunk = _chunks![reused >> ChunkShift];
            ref PayloadSlot slot = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(chunk), reused & ChunkMask);
            _freeHead = slot.NextFree;
            slot.Value = element;
            return reused;
        }

        return AllocateBump(in element);
    }

    /// <summary>Reads the live payload at <paramref name="handle"/> without consuming it.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal readonly TElement Read(int handle)
    {
        PayloadSlot[] chunk = _chunks![handle >> ChunkShift];
        return Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(chunk), handle & ChunkMask).Value;
    }

    /// <summary>Extracts the payload at <paramref name="handle"/>, clears managed references, and pushes the handle onto the intrusive free list.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal TElement Consume(int handle)
    {
        PayloadSlot[] chunk = _chunks![handle >> ChunkShift];
        ref PayloadSlot slot = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(chunk), handle & ChunkMask);
        TElement element = slot.Value;
        if (RuntimeHelpers.IsReferenceOrContainsReferences<TElement>())
        {
            slot.Value = default!;
        }

        slot.NextFree = _freeHead;
        _freeHead = handle;
        return element;
    }

    /// <summary>Reverts a handle allocated immediately prior to a throwing comparer failure.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    internal void Rollback(int handle)
    {
        PayloadSlot[] chunk = _chunks![handle >> ChunkShift];
        ref PayloadSlot slot = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(chunk), handle & ChunkMask);
        if (RuntimeHelpers.IsReferenceOrContainsReferences<TElement>())
        {
            slot.Value = default!;
        }

        if (handle == _highWater - 1)
        {
            _highWater = handle;
        }
        else
        {
            slot.NextFree = _freeHead;
            _freeHead = handle;
        }
    }

    /// <summary>Clears all occupied chunks for GC hygiene and resets allocation cursors under the owning stripe lock.</summary>
    internal void Clear()
    {
        if (_chunks is null || _highWater <= 0)
        {
            return;
        }

        if (RuntimeHelpers.IsReferenceOrContainsReferences<TElement>())
        {
            ClearOccupiedReferenceSlots(_chunks, _highWater);
        }

        _highWater = 0;
        _freeHead = -1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ClearOccupiedReferenceSlots(PayloadSlot[][] chunks, int highWater)
    {
        int fullChunks = highWater >> ChunkShift;
        for (int c = 0; c < fullChunks; c++)
        {
            Array.Clear(chunks[c], 0, ChunkSize);
        }

        int tail = highWater & ChunkMask;
        if (tail > 0)
        {
            Array.Clear(chunks[fullChunks], 0, tail);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private int AllocateBump(in TElement element)
    {
        if (!_initialized)
        {
            _freeHead = -1;
            _initialized = true;
        }

        int handle = _highWater;
        int chunkIdx = handle >> ChunkShift;
        if (chunkIdx == _chunkCount)
        {
            GrowChunksTo(chunkIdx + 1);
        }

        _highWater = handle + 1;
        PayloadSlot[] chunk = _chunks![chunkIdx];
        Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(chunk), handle & ChunkMask).Value = element;
        return handle;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void GrowChunksTo(int targetChunkCount)
    {
        PayloadSlot[][]? dir = _chunks;
        if (dir is null)
        {
            int initialLen = Math.Max(InitialDirectoryLength, targetChunkCount);
            dir = new PayloadSlot[initialLen][];
            _chunks = dir;
        }
        else if (targetChunkCount > dir.Length)
        {
            int newLen = dir.Length;
            while (newLen < targetChunkCount)
            {
                newLen *= 2;
            }

            Array.Resize(ref dir, newLen);
            _chunks = dir;
        }

        while (_chunkCount < targetChunkCount)
        {
            dir[_chunkCount] = new PayloadSlot[ChunkSize];
            _chunkCount++;
        }
    }
}
