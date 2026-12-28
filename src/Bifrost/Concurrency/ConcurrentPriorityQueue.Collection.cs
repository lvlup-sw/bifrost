// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Collection.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections;

namespace Bifrost.Concurrency;

/// <content>
/// The unordered collection surface: <see cref="ToArray"/>, <see cref="GetEnumerator"/>, and <see cref="Clear"/>.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
    : IEnumerable<(TElement Element, TPriority Priority)>,
      IReadOnlyCollection<(TElement Element, TPriority Priority)>
{
    /// <summary>Copies the queue's elements and their priorities to a new, unordered array.</summary>
    public (TElement Element, TPriority Priority)[] ToArray()
    {
        var buffer = new List<(TElement Element, TPriority Priority)>(ClampCapacityHint(Count));
        int limit = _isElastic ? Volatile.Read(ref _materializedStripeCount) : _maxStripeCount;
        bool readVolatile = _isLazy || _isElastic;

        if (!UsesIndirectStorage)
        {
            SnapshotDirectStripes(buffer, limit, readVolatile);
        }
        else
        {
            SnapshotIndirectStripes(buffer, limit, readVolatile);
        }

        return buffer.ToArray();
    }

    /// <summary>Removes all elements from the queue.</summary>
    public void Clear()
    {
        int limit = _isElastic ? Volatile.Read(ref _materializedStripeCount) : _maxStripeCount;
        bool readVolatile = _isLazy || _isElastic;

        if (!UsesIndirectStorage)
        {
            ClearDirectStripes(limit, readVolatile);
        }
        else
        {
            ClearIndirectStripes(limit, readVolatile);
        }

        ResetLocalityWindow();
        ResetElasticHorizon();
    }

    private static int ClampCapacityHint(long hint)
    {
        if (hint <= 0)
        {
            return 0;
        }

        return hint >= int.MaxValue ? int.MaxValue : (int)hint;
    }

    private void SnapshotDirectStripes(List<(TElement Element, TPriority Priority)> buffer, int limit, bool readVolatile)
    {
        StripeStorage<TElement, TPriority>[] direct = _directQueues!;
        StripeStorage<TElement, TPriority>? empty = _emptyDirectStripe;
        for (int i = 0; i < limit; i++)
        {
            StripeStorage<TElement, TPriority> t = readVolatile ? Volatile.Read(ref direct[i]) : direct[i];
            if (t is not null && t != empty)
            {
                t.SnapshotTo(buffer);
            }
        }
    }

    private void SnapshotIndirectStripes(List<(TElement Element, TPriority Priority)> buffer, int limit, bool readVolatile)
    {
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripePayloadSlab<TElement>[] slabs = _payloadSlabs!;
        StripeStorage<int, TPriority>? empty = _emptyIndirectStripe;
        for (int i = 0; i < limit; i++)
        {
            StripeStorage<int, TPriority> t = readVolatile ? Volatile.Read(ref indirect[i]) : indirect[i];
            if (t is null || t == empty)
            {
                continue;
            }

            using var lockScope = t.EnterLockScope();
            t.SnapshotIndirectHeldTo(in slabs[i], buffer);
        }
    }

    private void ClearDirectStripes(int limit, bool readVolatile)
    {
        StripeStorage<TElement, TPriority>[] direct = _directQueues!;
        StripeStorage<TElement, TPriority>? empty = _emptyDirectStripe;
        for (int i = 0; i < limit; i++)
        {
            StripeStorage<TElement, TPriority> t = readVolatile ? Volatile.Read(ref direct[i]) : direct[i];
            if (t is not null && t != empty)
            {
                t.LockedClear();
            }
        }
    }

    private void ClearIndirectStripes(int limit, bool readVolatile)
    {
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripePayloadSlab<TElement>[] slabs = _payloadSlabs!;
        StripeStorage<int, TPriority>? empty = _emptyIndirectStripe;
        for (int i = 0; i < limit; i++)
        {
            StripeStorage<int, TPriority> t = readVolatile ? Volatile.Read(ref indirect[i]) : indirect[i];
            if (t is null || t == empty)
            {
                continue;
            }

            using var lockScope = t.EnterLockScope();
            if (t.ClearHeld() > 0)
            {
                slabs[i].Clear();
            }
        }
    }

    /// <summary>Returns a value-type enumerator that iterates an unordered, weakly consistent snapshot of the queue.</summary>
    public Enumerator GetEnumerator() => new(ToArray());

    /// <inheritdoc/>
    IEnumerator<(TElement Element, TPriority Priority)> IEnumerable<(TElement Element, TPriority Priority)>.GetEnumerator()
        => GetEnumerator();

    /// <inheritdoc/>
    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <summary>
    /// A value-type enumerator over an unordered, weakly consistent <see cref="ToArray"/> snapshot
    /// of a <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>.
    /// </summary>
    public struct Enumerator : IEnumerator<(TElement Element, TPriority Priority)>
    {
        private readonly (TElement Element, TPriority Priority)[] _snapshot;
        private int _index;

        internal Enumerator((TElement Element, TPriority Priority)[] snapshot)
        {
            _snapshot = snapshot;
            _index = -1;
        }

        /// <summary>Gets the entry at the enumerator's current position.</summary>
        public readonly (TElement Element, TPriority Priority) Current => _snapshot[_index];

        /// <inheritdoc/>
        readonly object IEnumerator.Current => Current;

        /// <summary>Advances the enumerator to the next entry of the snapshot.</summary>
        public bool MoveNext()
        {
            int next = _index + 1;
            if (next >= _snapshot.Length)
            {
                return false;
            }

            _index = next;
            return true;
        }

        /// <summary>Resets the enumerator to its initial position, before the first entry of the snapshot.</summary>
        public void Reset() => _index = -1;

        /// <summary>Releases the resources used by the enumerator.</summary>
        public readonly void Dispose()
        {
        }
    }
}
