// =============================================================================
// <copyright file="EnumMap.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Bifrost.Collections;

/// <summary>
/// Immutable, fixed-array backed <see cref="IReadOnlyDictionary{TKey, TValue}"/> for dense closed enums
/// with at most 16 zero-based members. Lookups index directly into a compact <typeparamref name="TValue"/>[]
/// array with zero hashing or boxing, and copy-on-write mutations clone only the small value array.
/// </summary>
/// <typeparam name="TEnum">A dense zero-based enum type with at most 16 members.</typeparam>
/// <typeparam name="TValue">The value type stored per enum member.</typeparam>
internal sealed class EnumMap<TEnum, TValue> : IReadOnlyDictionary<TEnum, TValue>
    where TEnum : struct, Enum
{
    private const int MaxMembers = 16;

    private static readonly TEnum[] Members = ValidateMembers();

    /// <summary>Gets the shared empty map for <typeparamref name="TEnum"/>.</summary>
    public static readonly EnumMap<TEnum, TValue> Empty = new(new TValue[Members.Length], 0);

    private readonly TValue[] slots;
    private readonly ushort presentMask;

    private EnumMap(TValue[] slots, ushort presentMask)
    {
        this.slots = slots;
        this.presentMask = presentMask;
    }

    /// <inheritdoc />
    public int Count => BitOperations.PopCount(this.presentMask);

    /// <inheritdoc />
    public TValue this[TEnum key]
    {
        get
        {
            int ordinal = ToOrdinal(key);
            if ((uint)ordinal >= (uint)this.slots.Length || (this.presentMask & (1u << ordinal)) == 0)
            {
                throw new KeyNotFoundException($"Enum key '{key}' is not present in this EnumMap.");
            }

            return this.slots[ordinal];
        }
    }

    /// <inheritdoc />
    public IEnumerable<TEnum> Keys => this.EnumerateKeysCore();

    /// <inheritdoc />
    public IEnumerable<TValue> Values => this.EnumerateValuesCore();

    /// <summary>Normalizes any dictionary into an <see cref="EnumMap{TEnum, TValue}"/>, returning the input unchanged if it already is one.</summary>
    /// <param name="source">The source dictionary, or null for <see cref="Empty"/>.</param>
    /// <returns>An <see cref="EnumMap{TEnum, TValue}"/> containing the same entries.</returns>
    public static EnumMap<TEnum, TValue> From(IReadOnlyDictionary<TEnum, TValue>? source)
    {
        if (source is null || source.Count == 0)
        {
            return Empty;
        }

        if (source is EnumMap<TEnum, TValue> existing)
        {
            return existing;
        }

        var next = new TValue[Members.Length];
        ushort mask = 0;
        foreach (var entry in source)
        {
            int ordinal = RequireOrdinal(entry.Key);
            next[ordinal] = entry.Value;
            mask |= (ushort)(1u << ordinal);
        }

        return new EnumMap<TEnum, TValue>(next, mask);
    }

    /// <summary>Creates an <see cref="EnumMap{TEnum, TValue}"/> directly from a span of entries without allocating an intermediate dictionary.</summary>
    /// <param name="entries">The key-value pairs to store.</param>
    /// <returns>An immutable <see cref="EnumMap{TEnum, TValue}"/>.</returns>
    public static EnumMap<TEnum, TValue> Create(ReadOnlySpan<(TEnum Key, TValue Value)> entries)
    {
        if (entries.IsEmpty)
        {
            return Empty;
        }

        var next = new TValue[Members.Length];
        ushort mask = 0;
        for (int i = 0; i < entries.Length; i++)
        {
            int ordinal = RequireOrdinal(entries[i].Key);
            next[ordinal] = entries[i].Value;
            mask |= (ushort)(1u << ordinal);
        }

        return new EnumMap<TEnum, TValue>(next, mask);
    }

    /// <summary>Returns a new map with <paramref name="key"/> set to <paramref name="value"/>.</summary>
    /// <param name="key">The enum key.</param>
    /// <param name="value">The value to associate with <paramref name="key"/>.</param>
    /// <returns>A new <see cref="EnumMap{TEnum, TValue}"/> containing the updated entry.</returns>
    public EnumMap<TEnum, TValue> SetItem(TEnum key, TValue value)
    {
        int ordinal = RequireOrdinal(key);
        var next = new TValue[this.slots.Length];
        Array.Copy(this.slots, next, this.slots.Length);
        next[ordinal] = value;
        return new EnumMap<TEnum, TValue>(next, (ushort)(this.presentMask | (1u << ordinal)));
    }

    /// <summary>Returns a map with <paramref name="key"/> removed, or this instance when absent.</summary>
    /// <param name="key">The enum key to remove.</param>
    /// <returns>An <see cref="EnumMap{TEnum, TValue}"/> without <paramref name="key"/>.</returns>
    public EnumMap<TEnum, TValue> Remove(TEnum key)
    {
        int ordinal = ToOrdinal(key);
        if ((uint)ordinal >= (uint)this.slots.Length || (this.presentMask & (1u << ordinal)) == 0)
        {
            return this;
        }

        ushort nextMask = (ushort)(this.presentMask & ~(1u << ordinal));
        if (nextMask == 0)
        {
            return Empty;
        }

        var next = new TValue[this.slots.Length];
        Array.Copy(this.slots, next, this.slots.Length);
        next[ordinal] = default!;
        return new EnumMap<TEnum, TValue>(next, nextMask);
    }

    /// <inheritdoc />
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool ContainsKey(TEnum key)
    {
        int ordinal = ToOrdinal(key);
        return (uint)ordinal < (uint)this.slots.Length && (this.presentMask & (1u << ordinal)) != 0;
    }

    /// <inheritdoc />
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryGetValue(TEnum key, [MaybeNullWhen(false)] out TValue value)
    {
        int ordinal = ToOrdinal(key);
        if ((uint)ordinal < (uint)this.slots.Length && (this.presentMask & (1u << ordinal)) != 0)
        {
            value = this.slots[ordinal];
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>Returns a zero-allocation struct enumerator over the present values.</summary>
    /// <returns>A <see cref="ValueEnumerable"/>.</returns>
    public ValueEnumerable EnumerateValues() => new(this.slots, this.presentMask);

    /// <summary>Returns a zero-allocation struct enumerator over all present key-value pairs.</summary>
    /// <returns>An <see cref="Enumerator"/>.</returns>
    public Enumerator GetEnumerator() => new(this.slots, this.presentMask);

    /// <inheritdoc />
    IEnumerator<KeyValuePair<TEnum, TValue>> IEnumerable<KeyValuePair<TEnum, TValue>>.GetEnumerator() =>
        this.GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() => this.GetEnumerator();

    private IEnumerable<TEnum> EnumerateKeysCore()
    {
        for (int i = 0; i < this.slots.Length; i++)
        {
            if ((this.presentMask & (1u << i)) != 0)
            {
                yield return Members[i];
            }
        }
    }

    private IEnumerable<TValue> EnumerateValuesCore()
    {
        for (int i = 0; i < this.slots.Length; i++)
        {
            if ((this.presentMask & (1u << i)) != 0)
            {
                yield return this.slots[i];
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int RequireOrdinal(TEnum key)
    {
        int ordinal = ToOrdinal(key);
        if ((uint)ordinal >= (uint)Members.Length)
        {
            throw new ArgumentOutOfRangeException(nameof(key), key, $"Enum value '{key}' is outside the dense range 0..{Members.Length - 1}.");
        }

        return ordinal;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int ToOrdinal(TEnum key)
    {
        if (Unsafe.SizeOf<TEnum>() == sizeof(int))
        {
            return Unsafe.As<TEnum, int>(ref key);
        }

        if (Unsafe.SizeOf<TEnum>() == sizeof(byte))
        {
            return Unsafe.As<TEnum, byte>(ref key);
        }

        if (Unsafe.SizeOf<TEnum>() == sizeof(short))
        {
            return Unsafe.As<TEnum, short>(ref key);
        }

        return (int)Unsafe.As<TEnum, long>(ref key);
    }

    private static TEnum[] ValidateMembers()
    {
        var values = Enum.GetValues<TEnum>();
        if (values.Length is 0 or > MaxMembers)
        {
            throw new InvalidOperationException(
                $"EnumMap requires a closed enum with 1..{MaxMembers} dense members; '{typeof(TEnum).Name}' has {values.Length}.");
        }

        var ordered = new TEnum[values.Length];
        ushort seen = 0;
        for (int i = 0; i < values.Length; i++)
        {
            int ordinal = ToOrdinal(values[i]);
            if ((uint)ordinal >= (uint)values.Length || (seen & (1u << ordinal)) != 0)
            {
                throw new InvalidOperationException(
                    $"EnumMap requires dense unique zero-based ordinals 0..{values.Length - 1} for '{typeof(TEnum).Name}'.");
            }

            ordered[ordinal] = values[i];
            seen |= (ushort)(1u << ordinal);
        }

        return ordered;
    }

    /// <summary>Zero-allocation enumerable over the present values of an <see cref="EnumMap{TEnum, TValue}"/>.</summary>
    internal readonly struct ValueEnumerable
    {
        private readonly TValue[] slots;
        private readonly ushort presentMask;

        internal ValueEnumerable(TValue[] slots, ushort presentMask)
        {
            this.slots = slots;
            this.presentMask = presentMask;
        }

        /// <summary>Returns the struct enumerator.</summary>
        /// <returns>A <see cref="ValueEnumerator"/>.</returns>
        public ValueEnumerator GetEnumerator() => new(this.slots, this.presentMask);
    }

    /// <summary>Zero-allocation struct enumerator over present values.</summary>
    internal struct ValueEnumerator
    {
        private readonly TValue[] slots;
        private readonly ushort presentMask;
        private int index;

        internal ValueEnumerator(TValue[] slots, ushort presentMask)
        {
            this.slots = slots;
            this.presentMask = presentMask;
            this.index = -1;
        }

        /// <summary>Gets the current value.</summary>
        public readonly TValue Current => this.slots[this.index];

        /// <summary>Advances to the next present slot.</summary>
        /// <returns><see langword="true"/> when another value exists; otherwise <see langword="false"/>.</returns>
        public bool MoveNext()
        {
            while (++this.index < this.slots.Length)
            {
                if ((this.presentMask & (1u << this.index)) != 0)
                {
                    return true;
                }
            }

            return false;
        }
    }

    /// <summary>Zero-allocation struct enumerator over present key-value pairs.</summary>
    internal struct Enumerator : IEnumerator<KeyValuePair<TEnum, TValue>>
    {
        private readonly TValue[] slots;
        private readonly ushort presentMask;
        private int index;

        internal Enumerator(TValue[] slots, ushort presentMask)
        {
            this.slots = slots;
            this.presentMask = presentMask;
            this.index = -1;
        }

        /// <inheritdoc />
        public readonly KeyValuePair<TEnum, TValue> Current => new(Members[this.index], this.slots[this.index]);

        /// <inheritdoc />
        readonly object IEnumerator.Current => this.Current;

        /// <inheritdoc />
        public bool MoveNext()
        {
            while (++this.index < this.slots.Length)
            {
                if ((this.presentMask & (1u << this.index)) != 0)
                {
                    return true;
                }
            }

            return false;
        }

        /// <inheritdoc />
        public void Reset() => this.index = -1;

        /// <inheritdoc />
        public readonly void Dispose()
        {
        }
    }
}
