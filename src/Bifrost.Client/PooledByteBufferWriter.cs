using System.Buffers;

namespace Bifrost.Client;

/// <summary>Bounded <see cref="IBufferWriter{T}"/> backed by <see cref="ArrayPool{T}.Shared"/> with no external package dependencies.</summary>
internal sealed class PooledByteBufferWriter : IBufferWriter<byte>, IDisposable
{
    private byte[] buffer;
    private int index;

    internal PooledByteBufferWriter(int initialCapacity = 256)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);
        this.buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
    }

    internal ReadOnlyMemory<byte> WrittenMemory => this.buffer.AsMemory(0, this.index);

    internal ReadOnlySpan<byte> WrittenSpan => this.buffer.AsSpan(0, this.index);

    public void Advance(int count)
    {
        ObjectDisposedException.ThrowIf(this.buffer.Length == 0, this);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (this.index + count > this.buffer.Length)
        {
            throw new InvalidOperationException("Cannot advance past the end of the rented buffer.");
        }

        this.index += count;
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        this.EnsureCapacity(sizeHint);
        return this.buffer.AsMemory(this.index);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        this.EnsureCapacity(sizeHint);
        return this.buffer.AsSpan(this.index);
    }

    public void Dispose()
    {
        byte[] toReturn = this.buffer;
        if (toReturn.Length == 0)
        {
            return;
        }

        this.buffer = [];
        this.index = 0;
        ArrayPool<byte>.Shared.Return(toReturn);
    }

    private void EnsureCapacity(int sizeHint)
    {
        ObjectDisposedException.ThrowIf(this.buffer.Length == 0, this);
        int required = Math.Max(sizeHint, 1);
        int available = this.buffer.Length - this.index;
        if (available >= required)
        {
            return;
        }

        int nextSize = Math.Max(this.buffer.Length * 2, this.index + required);
        byte[] next = ArrayPool<byte>.Shared.Rent(nextSize);
        this.buffer.AsSpan(0, this.index).CopyTo(next);
        ArrayPool<byte>.Shared.Return(this.buffer);
        this.buffer = next;
    }
}
