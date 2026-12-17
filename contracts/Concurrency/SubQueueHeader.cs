// =============================================================================
// <copyright file="SubQueueHeader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// The 128-byte-padded hot header for a single MultiQueue sub-queue, isolating the stripe writer
/// lock and the striped element count onto independent 128-byte cache-line pairs while top
/// publication lives in the queue-wide 64-byte-aligned <see cref="TopSlotArena"/>.
/// </summary>
[StructLayout(LayoutKind.Explicit, Size = 384)]
internal struct SubQueueHeader
{
    /// <summary>Non-reentrant TTAS writer lock state (0 = unlocked, 1 = locked), isolated at offset 128.</summary>
    [FieldOffset(128)]
    internal int LockState;

#if DEBUG
    /// <summary>DEBUG-only managed thread ID of the current lock holder for ownership assertions.</summary>
    [FieldOffset(132)]
    internal int LockOwnerThreadId;
#endif

    /// <summary>Striped element count for this sub-queue, isolated at offset 256.</summary>
    [FieldOffset(256)]
    internal int Count;
}
