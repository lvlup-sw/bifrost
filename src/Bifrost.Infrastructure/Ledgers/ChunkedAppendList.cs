// =============================================================================
// <copyright file="ChunkedAppendList.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections;
using System.Runtime.CompilerServices;

namespace Bifrost.Infrastructure.Ledgers;

/// <summary>
/// Persistent append-optimized read-only list backed by immutable 32-element chunks,
/// a compare-and-swap watermarked tail chunk, and a single-item fork overflow slot.
/// </summary>
/// <typeparam name="T">The reference element type.</typeparam>
internal sealed class ChunkedAppendList<T> : IReadOnlyList<T>, IList<T>
    where T : class
{
    /// <summary>
    /// Gets the shared empty instance.
    /// </summary>
    internal static readonly ChunkedAppendList<T> Empty = new([], null, 0, null, 0);

    private const int ChunkShift = 5;
    private const int ChunkSize = 1 << ChunkShift;
    private const int ChunkMask = ChunkSize - 1;

    private readonly T[][] _chunks;
    private readonly TailChunk? _tail;
    private readonly int _tailCount;
    private readonly T? _overflowItem;
    private readonly int _count;

    private ChunkedAppendList(
        T[][] chunks,
        TailChunk? tail,
        int tailCount,
        T? overflowItem,
        int count)
    {
        if ((uint)tailCount > ChunkSize
            || (tail is null) != (tailCount == 0)
            || count != (chunks.Length << ChunkShift) + tailCount + (overflowItem is not null ? 1 : 0))
        {
            ThrowInvalidChunkState();
        }

        _chunks = chunks;
        _tail = tail;
        _tailCount = tailCount;
        _overflowItem = overflowItem;
        _count = count;
    }

    /// <inheritdoc/>
    public int Count => _count;

    /// <inheritdoc/>
    public bool IsReadOnly => true;

    /// <summary>
    /// Gets the immutable full 32-item chunks.
    /// </summary>
    internal ReadOnlySpan<T[]> FullChunks => _chunks;

    /// <summary>
    /// Gets the active immutable prefix of the shared tail buffer.
    /// </summary>
    internal ReadOnlySpan<T> TailSpan => _tail is not null
        ? _tail.Items.AsSpan(0, _tailCount)
        : default;

    /// <summary>
    /// Gets the optional single trailing overflow element when present.
    /// </summary>
    internal T? OverflowItem => _overflowItem;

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

            if (_overflowItem is not null && index == _count - 1)
            {
                return _overflowItem;
            }

            var chunkIndex = index >> ChunkShift;
            return chunkIndex < _chunks.Length
                ? _chunks[chunkIndex][index & ChunkMask]
                : _tail!.Items[index & ChunkMask];
        }

        set => throw new NotSupportedException();
    }

    /// <summary>
    /// Wraps or converts an <see cref="IReadOnlyList{T}"/> into a <see cref="ChunkedAppendList{T}"/>.
    /// </summary>
    /// <param name="source">The source list.</param>
    /// <returns>A persistent chunked list containing the elements of <paramref name="source"/>.</returns>
    internal static ChunkedAppendList<T> FromReadOnlyList(IReadOnlyList<T> source)
    {
        if (source is ChunkedAppendList<T> existing)
        {
            return existing;
        }

        var total = source.Count;
        if (total == 0)
        {
            return Empty;
        }

        if (total == 1 && source[0] is not null)
        {
            return new ChunkedAppendList<T>([], null, 0, source[0], 1);
        }

        if (total <= ChunkSize)
        {
            var singleTail = new TailChunk(total);
            CopySlice(source, 0, singleTail.Items, 0, total);
            return new ChunkedAppendList<T>([], singleTail, total, null, total);
        }

        var fullChunks = total >> ChunkShift;
        var rem = total & ChunkMask;
        var newChunks = new T[fullChunks][];
        for (var c = 0; c < fullChunks; c++)
        {
            var block = new T[ChunkSize];
            CopySlice(source, c << ChunkShift, block, 0, ChunkSize);
            newChunks[c] = block;
        }

        TailChunk? remTail = null;
        if (rem > 0)
        {
            remTail = new TailChunk(rem);
            CopySlice(source, fullChunks << ChunkShift, remTail.Items, 0, rem);
        }

        return new ChunkedAppendList<T>(newChunks, remTail, rem, null, total);
    }

    /// <summary>
    /// Converts an <see cref="IEnumerable{T}"/> into a <see cref="ChunkedAppendList{T}"/>.
    /// </summary>
    /// <param name="source">The source sequence.</param>
    /// <returns>A persistent chunked list containing the elements of <paramref name="source"/>.</returns>
    internal static ChunkedAppendList<T> FromEnumerable(IEnumerable<T> source)
    {
        if (source is IReadOnlyList<T> readOnlyList)
        {
            return FromReadOnlyList(readOnlyList);
        }

        if (source is ICollection<T> collection)
        {
            var count = collection.Count;
            if (count == 0)
            {
                return Empty;
            }

            var array = new T[count];
            collection.CopyTo(array, 0);
            return FromReadOnlyList(array);
        }

        var current = Empty;
        foreach (var item in source)
        {
            current = current.AppendOne(item);
        }

        return current;
    }

    /// <summary>
    /// Returns a new persistent list with <paramref name="item"/> appended in O(1) time and space.
    /// </summary>
    /// <param name="item">The item to append.</param>
    /// <returns>A new <see cref="ChunkedAppendList{T}"/> containing the appended element.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ChunkedAppendList<T> AppendOne(T item)
    {
        ArgumentNullException.ThrowIfNull(item);

        if (_count == 0)
        {
            return new ChunkedAppendList<T>([], null, 0, item, 1);
        }

        if (_overflowItem is null)
        {
            if (_tail is not null
                && _tailCount < ChunkSize
                && Interlocked.CompareExchange(ref _tail.ClaimedLength, _tailCount + 1, _tailCount) == _tailCount)
            {
                _tail.Items[_tailCount] = item;
                return new ChunkedAppendList<T>(_chunks, _tail, _tailCount + 1, null, _count + 1);
            }

            return new ChunkedAppendList<T>(_chunks, _tail, _tailCount, item, _count + 1);
        }

        return AppendOneWithOverflow(item);
    }

    /// <summary>
    /// Returns a new persistent list with all items in <paramref name="entries"/> appended.
    /// </summary>
    /// <param name="entries">The items to append.</param>
    /// <returns>A new <see cref="ChunkedAppendList{T}"/> containing all appended elements.</returns>
    internal ChunkedAppendList<T> AppendRange(IEnumerable<T> entries)
    {
        if (entries is IReadOnlyList<T> readOnlyList)
        {
            return AppendReadOnlyList(readOnlyList);
        }

        var current = this;
        foreach (var item in entries)
        {
            current = current.AppendOne(item);
        }

        return current;
    }

    /// <summary>
    /// Returns a new persistent list replacing every element matching <paramref name="predicate"/> with <paramref name="replacement"/>.
    /// </summary>
    /// <typeparam name="TState">The state type passed to the predicate.</typeparam>
    /// <param name="state">The state value for the predicate.</param>
    /// <param name="predicate">Predicate identifying elements to replace.</param>
    /// <param name="replacement">The replacement element.</param>
    /// <param name="replacedAny">Set to <c>true</c> if at least one element matched.</param>
    /// <returns>A new persistent list with matching elements replaced.</returns>
    internal ChunkedAppendList<T> ReplaceMatching<TState>(
        TState state,
        Func<T, TState, bool> predicate,
        T replacement,
        out bool replacedAny)
    {
        return ReplaceMatching(
            state,
            predicate,
            replacement,
            preservesInvariant: null,
            out replacedAny,
            out _);
    }

    internal ChunkedAppendList<T> ReplaceMatching<TState>(
        TState state,
        Func<T, TState, bool> predicate,
        T replacement,
        Func<T, T, bool>? preservesInvariant,
        out bool replacedAny,
        out bool allPreservedInvariant)
    {
        replacedAny = false;
        allPreservedInvariant = true;
        T[][]? newChunks = null;

        for (var c = 0; c < _chunks.Length; c++)
        {
            var clonedChunk = ReplaceMatchingInChunk(
                _chunks[c],
                state,
                predicate,
                replacement,
                preservesInvariant,
                ref replacedAny,
                ref allPreservedInvariant);
            if (clonedChunk is null)
            {
                continue;
            }

            if (newChunks is null)
            {
                newChunks = new T[_chunks.Length][];
                Array.Copy(_chunks, 0, newChunks, 0, _chunks.Length);
            }

            newChunks[c] = clonedChunk;
        }

        TailChunk? newTail = _tail;
        if (_tail is not null && _tailCount > 0)
        {
            newTail = ReplaceMatchingInTail(
                _tail,
                _tailCount,
                state,
                predicate,
                replacement,
                preservesInvariant,
                ref replacedAny,
                ref allPreservedInvariant);
        }

        var newOverflow = _overflowItem;
        if (_overflowItem is not null && predicate(_overflowItem, state))
        {
            if (allPreservedInvariant && preservesInvariant is not null && !preservesInvariant(_overflowItem, replacement))
            {
                allPreservedInvariant = false;
            }

            newOverflow = replacement;
            replacedAny = true;
        }

        if (!replacedAny)
        {
            return this;
        }

        return new ChunkedAppendList<T>(
            newChunks ?? _chunks,
            newTail,
            _tailCount,
            newOverflow,
            _count);
    }

    private static T[]? ReplaceMatchingInChunk<TState>(
        T[] chunk,
        TState state,
        Func<T, TState, bool> predicate,
        T replacement,
        Func<T, T, bool>? preservesInvariant,
        ref bool replacedAny,
        ref bool allPreservedInvariant)
    {
        T[]? clonedChunk = null;
        for (var i = 0; i < ChunkSize; i++)
        {
            var existing = chunk[i];
            if (!predicate(existing, state))
            {
                continue;
            }

            if (clonedChunk is null)
            {
                clonedChunk = new T[ChunkSize];
                Array.Copy(chunk, 0, clonedChunk, 0, ChunkSize);
            }

            if (allPreservedInvariant && preservesInvariant is not null && !preservesInvariant(existing, replacement))
            {
                allPreservedInvariant = false;
            }

            clonedChunk[i] = replacement;
            replacedAny = true;
        }

        return clonedChunk;
    }

    private static TailChunk ReplaceMatchingInTail<TState>(
        TailChunk tail,
        int tailCount,
        TState state,
        Func<T, TState, bool> predicate,
        T replacement,
        Func<T, T, bool>? preservesInvariant,
        ref bool replacedAny,
        ref bool allPreservedInvariant)
    {
        TailChunk? clonedTail = null;
        var items = tail.Items;
        for (var i = 0; i < tailCount; i++)
        {
            var existing = items[i];
            if (!predicate(existing, state))
            {
                continue;
            }

            if (clonedTail is null)
            {
                clonedTail = new TailChunk(tailCount);
                Array.Copy(items, 0, clonedTail.Items, 0, tailCount);
            }

            if (allPreservedInvariant && preservesInvariant is not null && !preservesInvariant(existing, replacement))
            {
                allPreservedInvariant = false;
            }

            clonedTail.Items[i] = replacement;
            replacedAny = true;
        }

        return clonedTail ?? tail;
    }

    /// <inheritdoc/>
    public int IndexOf(T item)
    {
        var comparer = EqualityComparer<T>.Default;
        var globalIndex = 0;
        for (var c = 0; c < _chunks.Length; c++)
        {
            var block = _chunks[c];
            for (var i = 0; i < ChunkSize; i++)
            {
                if (comparer.Equals(block[i], item))
                {
                    return globalIndex + i;
                }
            }

            globalIndex += ChunkSize;
        }

        if (_tail is not null)
        {
            var items = _tail.Items;
            for (var i = 0; i < _tailCount; i++)
            {
                if (comparer.Equals(items[i], item))
                {
                    return globalIndex + i;
                }
            }

            globalIndex += _tailCount;
        }

        if (_overflowItem is not null && comparer.Equals(_overflowItem, item))
        {
            return globalIndex;
        }

        return -1;
    }

    /// <inheritdoc/>
    public bool Contains(T item) => IndexOf(item) >= 0;

    /// <inheritdoc/>
    public void CopyTo(T[] array, int arrayIndex)
    {
        ArgumentNullException.ThrowIfNull(array);
        ArgumentOutOfRangeException.ThrowIfNegative(arrayIndex);
        if (arrayIndex > array.Length || array.Length - arrayIndex < _count)
        {
            throw new ArgumentException(
                "Destination array is not long enough to copy all the items in the collection. Check array index and length.",
                nameof(array));
        }

        var offset = arrayIndex;
        for (var c = 0; c < _chunks.Length; c++)
        {
            Array.Copy(_chunks[c], 0, array, offset, ChunkSize);
            offset += ChunkSize;
        }

        if (_tailCount > 0)
        {
            Array.Copy(_tail!.Items, 0, array, offset, _tailCount);
            offset += _tailCount;
        }

        if (_overflowItem is not null)
        {
            array[offset] = _overflowItem;
        }
    }

    /// <summary>
    /// Returns a value-type enumerator over the list.
    /// </summary>
    /// <returns>A struct enumerator.</returns>
    public Enumerator GetEnumerator() => new(this);

    /// <inheritdoc/>
    IEnumerator<T> IEnumerable<T>.GetEnumerator() => new Enumerator(this);

    /// <inheritdoc/>
    IEnumerator IEnumerable.GetEnumerator() => new Enumerator(this);

    /// <inheritdoc/>
    public void Add(T item) => throw new NotSupportedException();

    /// <inheritdoc/>
    public void Clear() => throw new NotSupportedException();

    /// <inheritdoc/>
    public void Insert(int index, T item) => throw new NotSupportedException();

    /// <inheritdoc/>
    public bool Remove(T item) => throw new NotSupportedException();

    /// <inheritdoc/>
    public void RemoveAt(int index) => throw new NotSupportedException();

    private static void CopySlice(
        IReadOnlyList<T> source,
        int sourceIndex,
        T[] destination,
        int destinationIndex,
        int length)
    {
        if (source is T[] array)
        {
            Array.Copy(array, sourceIndex, destination, destinationIndex, length);
            return;
        }

        if (source is List<T> list)
        {
            list.CopyTo(sourceIndex, destination, destinationIndex, length);
            return;
        }

        for (var i = 0; i < length; i++)
        {
            destination[destinationIndex + i] = source[sourceIndex + i];
        }
    }

    private static void ThrowIndexOutOfRange()
    {
        throw new ArgumentOutOfRangeException("index");
    }

    private static void ThrowInvalidChunkState()
    {
        throw new InvalidOperationException("ChunkedAppendList representation invariant violated.");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private ChunkedAppendList<T> AppendOneWithOverflow(T item)
    {
        var newCount = _count + 1;
        var combinedTail = _tailCount + 2;

        if (combinedTail <= ChunkSize)
        {
            var freshTail = new TailChunk(combinedTail);
            if (_tailCount > 0)
            {
                Array.Copy(_tail!.Items, 0, freshTail.Items, 0, _tailCount);
            }

            freshTail.Items[_tailCount] = _overflowItem!;
            freshTail.Items[_tailCount + 1] = item;
            return new ChunkedAppendList<T>(_chunks, freshTail, combinedTail, null, newCount);
        }

        var existingChunks = _chunks.Length;
        var newChunks = new T[existingChunks + 1][];
        if (existingChunks > 0)
        {
            Array.Copy(_chunks, 0, newChunks, 0, existingChunks);
        }

        if (_tailCount == ChunkSize)
        {
            newChunks[existingChunks] = _tail!.Items;
            var freshTail = new TailChunk(2);
            freshTail.Items[0] = _overflowItem!;
            freshTail.Items[1] = item;
            return new ChunkedAppendList<T>(newChunks, freshTail, 2, null, newCount);
        }

        var completedBlock = new T[ChunkSize];
        Array.Copy(_tail!.Items, 0, completedBlock, 0, _tailCount);
        completedBlock[_tailCount] = _overflowItem!;
        newChunks[existingChunks] = completedBlock;
        var singleTail = new TailChunk(1);
        singleTail.Items[0] = item;
        return new ChunkedAppendList<T>(newChunks, singleTail, 1, null, newCount);
    }

    private ChunkedAppendList<T> AppendReadOnlyList(IReadOnlyList<T> delta)
    {
        var addCount = delta.Count;
        if (addCount == 0)
        {
            return this;
        }

        if (addCount == 1)
        {
            return AppendOne(delta[0]);
        }

        if (_count == 0)
        {
            return FromReadOnlyList(delta);
        }

        if (_overflowItem is null
            && _tail is not null
            && _tailCount + addCount <= ChunkSize
            && Interlocked.CompareExchange(ref _tail.ClaimedLength, _tailCount + addCount, _tailCount) == _tailCount)
        {
            CopySlice(delta, 0, _tail.Items, _tailCount, addCount);
            return new ChunkedAppendList<T>(_chunks, _tail, _tailCount + addCount, null, _count + addCount);
        }

        var baseWithoutOverflow = _overflowItem is not null
            ? AppendOneWithOverflow(delta[0])
            : this;
        var deltaStart = _overflowItem is not null ? 1 : 0;
        var remainingDelta = addCount - deltaStart;
        if (remainingDelta == 0)
        {
            return baseWithoutOverflow;
        }

        return baseWithoutOverflow.AppendNormalizedSlice(delta, deltaStart, remainingDelta);
    }

    private ChunkedAppendList<T> AppendNormalizedSlice(IReadOnlyList<T> delta, int deltaStart, int addCount)
    {
        if (_overflowItem is not null)
        {
            var normalized = AppendOneWithOverflow(delta[deltaStart]);
            return addCount == 1
                ? normalized
                : normalized.AppendNormalizedSlice(delta, deltaStart + 1, addCount - 1);
        }

        var newCount = _count + addCount;
        var combinedTail = _tailCount + addCount;
        if (combinedTail <= ChunkSize)
        {
            var freshTail = new TailChunk(combinedTail);
            if (_tailCount > 0)
            {
                Array.Copy(_tail!.Items, 0, freshTail.Items, 0, _tailCount);
            }

            CopySlice(delta, deltaStart, freshTail.Items, _tailCount, addCount);
            return new ChunkedAppendList<T>(_chunks, freshTail, combinedTail, null, newCount);
        }

        var existingChunks = _chunks.Length;
        var addedFullChunks = combinedTail >> ChunkShift;
        var rem = combinedTail & ChunkMask;
        var newChunks = new T[existingChunks + addedFullChunks][];
        if (existingChunks > 0)
        {
            Array.Copy(_chunks, 0, newChunks, 0, existingChunks);
        }

        var deltaOffset = deltaStart;
        var writeChunk = existingChunks;
        if (_tailCount == ChunkSize)
        {
            newChunks[writeChunk++] = _tail!.Items;
        }
        else if (_tailCount > 0)
        {
            var firstFull = new T[ChunkSize];
            Array.Copy(_tail!.Items, 0, firstFull, 0, _tailCount);
            var fill = ChunkSize - _tailCount;
            CopySlice(delta, deltaOffset, firstFull, _tailCount, fill);
            deltaOffset += fill;
            newChunks[writeChunk++] = firstFull;
        }

        while (writeChunk < newChunks.Length)
        {
            var block = new T[ChunkSize];
            CopySlice(delta, deltaOffset, block, 0, ChunkSize);
            deltaOffset += ChunkSize;
            newChunks[writeChunk++] = block;
        }

        TailChunk? finalTail = null;
        if (rem > 0)
        {
            finalTail = new TailChunk(rem);
            CopySlice(delta, deltaOffset, finalTail.Items, 0, rem);
        }

        return new ChunkedAppendList<T>(newChunks, finalTail, rem, null, newCount);
    }

    /// <summary>
    /// Value-type enumerator over <see cref="ChunkedAppendList{T}"/>.
    /// </summary>
    public struct Enumerator : IEnumerator<T>
    {
        private readonly ChunkedAppendList<T> _list;
        private int _index;
        private T _current;

        internal Enumerator(ChunkedAppendList<T> list)
        {
            _list = list;
            _index = -1;
            _current = default!;
        }

        /// <inheritdoc/>
        public T Current => _current;

        /// <inheritdoc/>
        object IEnumerator.Current => _current;

        /// <inheritdoc/>
        public bool MoveNext()
        {
            var next = _index + 1;
            if ((uint)next >= (uint)_list._count)
            {
                return false;
            }

            _index = next;
            _current = _list[next];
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

    private sealed class TailChunk(int claimedLength)
    {
        public readonly T[] Items = new T[ChunkSize];
        public int ClaimedLength = claimedLength;
    }
}
