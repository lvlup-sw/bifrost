// =============================================================================
// <copyright file="SubQueueHeader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// The 128-byte-padded hot header for a single MultiQueue sub-queue, isolating the stripe writer
/// lock and the published count on independent 128-byte cache-line pairs while top
/// publication lives in the queue-wide 64-byte-aligned <see cref="TopSlotArena"/>.
/// </summary>
[StructLayout(LayoutKind.Explicit, Size = 384)]
internal struct SubQueueHeader
{
    /// <summary>TTAS writer lock owner (0 = unlocked, -1 = trusted path, otherwise managed thread ID), isolated at offset 128.</summary>
    [FieldOffset(128)]
    internal int LockState;

    [FieldOffset(132)]
    internal int RecursionDepth;

    /// <summary>
    /// Entries in the heap alone. Writers read and update this under the stripe lock.
    /// Keep it beside the lock so acquiring the stripe also brings in the heap size.
    /// Readers of Count see only the published total, which includes buffered entries.
    /// </summary>
    [FieldOffset(136)]
    internal int HeapSize;

    /// <summary>Striped element count for this sub-queue, isolated at offset 256.</summary>
    [FieldOffset(256)]
    internal int Count;
}
