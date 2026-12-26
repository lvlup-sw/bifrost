// =============================================================================
// <copyright file="TopSlotArena.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Allocates 64-byte cache-line-phased, 128-byte-strided contiguous top-publication slabs in standard
/// GC-collectible memory so two-choice sampling and empty-verification scans index a single flat array
/// without chasing per-stripe <see cref="SubQueue{TElement, TPriority}"/> object references or leaking
/// short-lived queues onto the Pinned Object Heap.
/// </summary>
internal static class TopSlotArena
{
    /// <summary>Number of <see cref="ulong"/> words per stripe slot (16 × 8 = 128 bytes).</summary>
    internal const int StrideWords = 16;

    /// <summary>Bit shift corresponding to <see cref="StrideWords"/> (<c>index &lt;&lt; 4</c>).</summary>
    internal const int StrideShift = 4;

    /// <summary>
    /// Offset in <see cref="ulong"/> words (40 bytes, inside the same 64-byte hardware cache line as word 0)
    /// holding an atomic 64-bit order-preserving surrogate key for <see cref="ITopSurrogateEncoder{TPriority}"/> priorities.
    /// </summary>
    internal const int SurrogateWordOffset = 5;

    internal const ulong TopWriterBit = 1UL;
    internal const ulong TopEmptyBit = 2UL;
    internal const ulong TopStatusMask = 3UL;
    internal const ulong TopVersionStep = 4UL;

    /// <summary>
    /// Allocates a contiguous <see cref="ulong"/> slab for <paramref name="stripeCount"/> stripes,
    /// phased to a 64-byte hardware cache-line boundary at allocation and pre-initialized to
    /// <see cref="TopEmptyBit"/>. All subsequent accesses use managed interior refs so the GC remains
    /// free to collect or relocate the array without pinning.
    /// </summary>
    internal static ulong[] Allocate(int stripeCount, out int alignedBaseOffset)
    {
        ulong[] arena = new ulong[(stripeCount * StrideWords) + 8];
        GCHandle pin = GCHandle.Alloc(arena, GCHandleType.Pinned);
        int padWords;
        try
        {
            nint addr0 = pin.AddrOfPinnedObject();
            padWords = (int)(((64 - (addr0 & 63)) & 63) >> 3);
        }
        finally
        {
            pin.Free();
        }

        alignedBaseOffset = padWords;
        for (int i = 0; i < stripeCount; i++)
        {
            arena[padWords + (i << StrideShift)] = TopEmptyBit;
        }

        return arena;
    }
}

/// <summary>
/// Type-specialized lock-free top publication and reading over a 128-byte-strided <see cref="TopSlotArena"/>
/// slot. Parameterized solely by <typeparamref name="TPriority"/> so reference <c>TElement</c> types never
/// incur shared-generic dictionary lookups on hot two-choice reads.
/// </summary>
/// <typeparam name="TPriority">The priority type ordered by the queue.</typeparam>
internal static class TopSlot<TPriority>
{
    private const int ReadRetryLimit = 8;
    private static readonly TopSurrogateFunc<TPriority>? s_surrogateFunc = CreateSurrogateFunc();

    internal static bool UsesInline
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => !RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>()
            && Unsafe.SizeOf<TPriority>() <= 32;
    }

    internal static bool UsesPacked32
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => IntPtr.Size == 8
            && !RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>()
            && (Unsafe.SizeOf<TPriority>() == 4 || Unsafe.SizeOf<TPriority>() == 2 || Unsafe.SizeOf<TPriority>() == 1);
    }

    internal static bool UsesAtomic64
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => IntPtr.Size == 8
            && !RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>()
            && Unsafe.SizeOf<TPriority>() == 8;
    }

    internal static bool UsesSurrogate64
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => IntPtr.Size == 8
            && !RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>()
            && Unsafe.SizeOf<TPriority>() > 8
            && Unsafe.SizeOf<TPriority>() <= 32
            && typeof(ITopSurrogateEncoder<TPriority>).IsAssignableFrom(typeof(TPriority));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void PublishInline(ref ulong slot, ref uint emptyEpoch, in TPriority top, bool empty)
    {
        if (UsesPacked32)
        {
            uint nextVer = ((uint)slot & ~3u) + 4u;
            ulong packed;
            if (empty)
            {
                uint epoch = ++emptyEpoch;
                packed = ((ulong)epoch << 32) | nextVer | (uint)TopSlotArena.TopEmptyBit;
            }
            else
            {
                packed = ((ulong)Pack32(in top) << 32) | nextVer;
            }

            Volatile.Write(ref slot, packed);
            return;
        }

        if (UsesAtomic64)
        {
            ulong next = ((slot & ~TopSlotArena.TopStatusMask) + TopSlotArena.TopVersionStep)
                | (empty ? TopSlotArena.TopEmptyBit : 0UL);
            if (!empty)
            {
                Volatile.Write(ref Unsafe.Add(ref slot, 1), Unsafe.BitCast<TPriority, ulong>(top));
            }

            Volatile.Write(ref slot, next);
            return;
        }

        ulong version = slot;
        Volatile.Write(ref slot, version | TopSlotArena.TopWriterBit);
        Volatile.WriteBarrier();

        if (!empty)
        {
            Unsafe.As<ulong, TPriority>(ref Unsafe.Add(ref slot, 1)) = top;
            if (UsesSurrogate64)
            {
                Volatile.Write(
                    ref Unsafe.Add(ref slot, TopSlotArena.SurrogateWordOffset),
                    s_surrogateFunc!(in top));
            }
        }

        ulong settled = ((version & ~TopSlotArena.TopStatusMask) + TopSlotArena.TopVersionStep)
            | (empty ? TopSlotArena.TopEmptyBit : 0UL);
        Volatile.Write(ref slot, settled);
    }

    private static TopSurrogateFunc<TPriority>? CreateSurrogateFunc()
    {
        if (IntPtr.Size == 8
            && typeof(TPriority).IsValueType
            && !RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>()
            && Unsafe.SizeOf<TPriority>() > 8
            && Unsafe.SizeOf<TPriority>() <= 32
            && default(TPriority) is ITopSurrogateEncoder<TPriority> provider)
        {
            return provider.SurrogateEncoder;
        }

        return null;
    }

    /// <summary>Return the priority and status in one word. Exhausted retries report only the writer bit.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong ReadPackedSample(ref ulong slot)
    {
        ulong word = Volatile.Read(ref slot);
        if ((word & TopSlotArena.TopWriterBit) == 0)
        {
            return word;
        }

        return TryReadStableObservationSpin(ref slot, out word, out _) ? word : TopSlotArena.TopWriterBit;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static TPriority DecodePacked(ulong word) => Unpack32((uint)(word >> 32));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool TryReadInline(ref ulong slot, out TPriority top, out bool empty)
    {
        if (UsesPacked32)
        {
            ulong word = Volatile.Read(ref slot);
            if ((word & TopSlotArena.TopWriterBit) == 0UL)
            {
                if ((word & TopSlotArena.TopEmptyBit) != 0UL)
                {
                    top = default!;
                    empty = true;
                    return true;
                }

                top = Unpack32((uint)(word >> 32));
                empty = false;
                return true;
            }

            return TryReadInlineSpin(ref slot, out top, out empty);
        }

        if (UsesAtomic64)
        {
            ulong word = Volatile.Read(ref slot);
            if ((word & TopSlotArena.TopWriterBit) == 0UL)
            {
                if ((word & TopSlotArena.TopEmptyBit) != 0UL)
                {
                    top = default!;
                    empty = true;
                    return true;
                }

                top = Unsafe.BitCast<ulong, TPriority>(Volatile.Read(ref Unsafe.Add(ref slot, 1)));
                empty = false;
                return true;
            }

            return TryReadInlineSpin(ref slot, out top, out empty);
        }

        return TryReadSeqlockInline(ref slot, out top, out empty) ||
            RetrySeqlockInline(ref slot, out top, out empty);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool TryReadInlineFast(ref ulong slot, out TPriority top, out bool empty)
    {
        if (UsesPacked32)
        {
            ulong word = Volatile.Read(ref slot);
            if ((word & TopSlotArena.TopWriterBit) == 0UL)
            {
                if ((word & TopSlotArena.TopEmptyBit) != 0UL)
                {
                    top = default!;
                    empty = true;
                    return true;
                }

                top = Unpack32((uint)(word >> 32));
                empty = false;
                return true;
            }

            top = default!;
            empty = false;
            return false;
        }

        if (UsesAtomic64)
        {
            ulong word = Volatile.Read(ref slot);
            if ((word & TopSlotArena.TopWriterBit) == 0UL)
            {
                if ((word & TopSlotArena.TopEmptyBit) != 0UL)
                {
                    top = default!;
                    empty = true;
                    return true;
                }

                top = Unsafe.BitCast<ulong, TPriority>(Volatile.Read(ref Unsafe.Add(ref slot, 1)));
                empty = false;
                return true;
            }

            top = default!;
            empty = false;
            return false;
        }

        return TryReadSeqlockInline(ref slot, out top, out empty);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool TryReadStableObservation(ref ulong slot, out ulong version, out bool empty)
    {
        ulong obs = Volatile.Read(ref slot);
        if ((obs & TopSlotArena.TopWriterBit) == 0UL)
        {
            version = obs;
            empty = (obs & TopSlotArena.TopEmptyBit) != 0UL;
            return true;
        }

        return TryReadStableObservationSpin(ref slot, out version, out empty);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool TryReadStableObservationSpin(ref ulong slot, out ulong version, out bool empty)
    {
        SpinWait spinner = default;
        for (int attempt = 1; attempt < ReadRetryLimit; attempt++)
        {
            spinner.SpinOnce();
            ulong obs = Volatile.Read(ref slot);
            if ((obs & TopSlotArena.TopWriterBit) == 0UL)
            {
                version = obs;
                empty = (obs & TopSlotArena.TopEmptyBit) != 0UL;
                return true;
            }
        }

        version = 0;
        empty = false;
        return false;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool TryReadInlineSpin(ref ulong slot, out TPriority top, out bool empty)
    {
        SpinWait spinner = default;
        for (int attempt = 1; attempt < ReadRetryLimit; attempt++)
        {
            spinner.SpinOnce();
            ulong word = Volatile.Read(ref slot);
            if ((word & TopSlotArena.TopWriterBit) == 0UL)
            {
                if ((word & TopSlotArena.TopEmptyBit) != 0UL)
                {
                    top = default!;
                    empty = true;
                    return true;
                }

                top = UsesPacked32
                    ? Unpack32((uint)(word >> 32))
                    : Unsafe.BitCast<ulong, TPriority>(Volatile.Read(ref Unsafe.Add(ref slot, 1)));
                empty = false;
                return true;
            }
        }

        top = default!;
        empty = false;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryReadSeqlockInline(ref ulong slot, out TPriority top, out bool empty)
    {
        ulong before = Volatile.Read(ref slot);
        if ((before & TopSlotArena.TopStatusMask) == TopSlotArena.TopEmptyBit)
        {
            top = default!;
            empty = true;
            return true;
        }

        if ((before & TopSlotArena.TopWriterBit) == 0UL)
        {
            TPriority candidate = Unsafe.As<ulong, TPriority>(ref Unsafe.Add(ref slot, 1));
            Volatile.ReadBarrier();
            ulong after = Volatile.Read(ref slot);
            if (before == after)
            {
                top = candidate;
                empty = false;
                return true;
            }
        }

        top = default!;
        empty = false;
        return false;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool RetrySeqlockInline(ref ulong slot, out TPriority top, out bool empty)
    {
        SpinWait spinner = default;
        for (int attempt = 1; attempt < ReadRetryLimit; attempt++)
        {
            spinner.SpinOnce();
            if (TryReadSeqlockInline(ref slot, out top, out empty))
            {
                return true;
            }
        }

        top = default!;
        empty = false;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static uint Pack32(in TPriority value)
    {
        if (Unsafe.SizeOf<TPriority>() == 4)
        {
            return Unsafe.BitCast<TPriority, uint>(value);
        }

        if (Unsafe.SizeOf<TPriority>() == 2)
        {
            return Unsafe.BitCast<TPriority, ushort>(value);
        }

        return Unsafe.BitCast<TPriority, byte>(value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static TPriority Unpack32(uint raw)
    {
        if (Unsafe.SizeOf<TPriority>() == 4)
        {
            return Unsafe.BitCast<uint, TPriority>(raw);
        }

        if (Unsafe.SizeOf<TPriority>() == 2)
        {
            return Unsafe.BitCast<ushort, TPriority>((ushort)raw);
        }

        return Unsafe.BitCast<byte, TPriority>((byte)raw);
    }
}
