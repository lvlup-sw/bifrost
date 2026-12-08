using System.Buffers;
using System.Runtime.InteropServices;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>
/// Provides zero-copy <see cref="Stream"/> adapters over <see cref="ReadOnlySequence{T}"/> and
/// fixed-capacity <see cref="Memory{T}"/> buffers using .NET 11 native stream primitives where available.
/// </summary>
internal static class ZeroCopyStreams
{
    /// <summary>Opens a read-only <see cref="Stream"/> over <paramref name="sequence"/> without copying segments on .NET 11+.</summary>
    internal static Stream OpenReadOnlySequence(ReadOnlySequence<byte> sequence)
    {
#if NET11_0_OR_GREATER
        return new ReadOnlySequenceStream(sequence);
#else
        if (sequence.IsSingleSegment && MemoryMarshal.TryGetArray(sequence.First, out var segment))
        {
            return new MemoryStream(segment.Array!, segment.Offset, segment.Count, writable: false);
        }

        return new MemoryStream(sequence.ToArray(), writable: false);
#endif
    }

    /// <summary>Opens a fixed-capacity writable <see cref="Stream"/> over caller-owned <paramref name="destination"/>.</summary>
    internal static Stream OpenWritableBuffer(Memory<byte> destination)
    {
#if NET11_0_OR_GREATER
        return new WritableMemoryStream(destination);
#else
        if (MemoryMarshal.TryGetArray((ReadOnlyMemory<byte>)destination, out var segment))
        {
            return new MemoryStream(segment.Array!, segment.Offset, segment.Count, writable: true, publiclyVisible: true);
        }

        throw new NotSupportedException("Writing into non-array-backed Memory<byte> via Stream requires .NET 11 or later.");
#endif
    }
}
