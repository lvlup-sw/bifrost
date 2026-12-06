// =============================================================================
// <copyright file="ReadOnlyListSlice.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections;
using System.Runtime.CompilerServices;

namespace Strategos.Infrastructure.Ledgers;

/// <summary>
/// Zero-copy read-only window view over a contiguous range of an <see cref="IReadOnlyList{T}"/>.
/// </summary>
/// <typeparam name="T">The element type.</typeparam>
internal sealed class ReadOnlyListSlice<T> : IReadOnlyList<T>
{
    private readonly IReadOnlyList<T> _source;
    private readonly int _offset;
    private readonly int _count;

    /// <summary>
    /// Initializes a new instance of the <see cref="ReadOnlyListSlice{T}"/> class.
    /// </summary>
    /// <param name="source">The underlying list.</param>
    /// <param name="offset">The starting index in <paramref name="source"/>.</param>
    /// <param name="count">The number of elements in the slice.</param>
    internal ReadOnlyListSlice(IReadOnlyList<T> source, int offset, int count)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (offset > source.Count || source.Count - offset < count)
        {
            throw new ArgumentException("Slice offset and count exceed source bounds.", nameof(count));
        }

        _source = source;
        _offset = offset;
        _count = count;
    }

    /// <inheritdoc/>
    public int Count => _count;

    /// <inheritdoc/>
    public T this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if ((uint)index >= (uint)_count)
            {
                ThrowIndexOutOfRange();
            }

            return _source[_offset + index];
        }
    }

    /// <summary>
    /// Returns a value-type enumerator over the slice.
    /// </summary>
    /// <returns>A struct enumerator.</returns>
    public Enumerator GetEnumerator() => new(_source, _offset, _count);

    /// <inheritdoc/>
    IEnumerator<T> IEnumerable<T>.GetEnumerator() => new Enumerator(_source, _offset, _count);

    /// <inheritdoc/>
    IEnumerator IEnumerable.GetEnumerator() => new Enumerator(_source, _offset, _count);

    private static void ThrowIndexOutOfRange()
    {
        throw new ArgumentOutOfRangeException("index");
    }

    /// <summary>
    /// Value-type enumerator over <see cref="ReadOnlyListSlice{T}"/>.
    /// </summary>
    public struct Enumerator : IEnumerator<T>
    {
        private readonly IReadOnlyList<T> _source;
        private readonly int _offset;
        private readonly int _count;
        private int _index;
        private T _current;

        internal Enumerator(IReadOnlyList<T> source, int offset, int count)
        {
            _source = source;
            _offset = offset;
            _count = count;
            _index = -1;
            _current = default!;
        }

        /// <inheritdoc/>
        public T Current => _current;

        /// <inheritdoc/>
        object? IEnumerator.Current => _current;

        /// <inheritdoc/>
        public bool MoveNext()
        {
            var next = _index + 1;
            if ((uint)next >= (uint)_count)
            {
                return false;
            }

            _index = next;
            _current = _source[_offset + next];
            return true;
        }

        /// <inheritdoc/>
        public void Reset()
        {
            _index = -1;
            _current = default!;
        }

        /// <inheritdoc/>
        public void Dispose()
        {
        }
    }
}
