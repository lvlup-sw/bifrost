// =============================================================================
// <copyright file="BitMask64.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Numerics;
using System.Runtime.CompilerServices;
using Bifrost.Conventions;

namespace Bifrost.Collections;

/// <summary>
/// Zero-allocation bitset iterators over 64-bit masks and multi-word bitmask spans (BFI024).
/// Eliminates open-coded <c>while (mask != 0) { TrailingZeroCount; mask &amp;= mask - 1; }</c> loops
/// and collapses two-level word-plus-bit scans into a single <c>foreach</c> level.
/// </summary>
[ResourcePrimitive]
internal static class BitMask64
{
    /// <summary>Iterates the zero-based indices (<c>0..63</c>) of all set bits in <paramref name="mask"/> in ascending order.</summary>
    /// <param name="mask">The 64-bit bitmask.</param>
    /// <returns>A stack-only enumerator yielding set bit positions.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SetBitEnumerable SetBits(ulong mask) => new(mask);

    /// <summary>
    /// Iterates the zero-based indices (<c>0..63</c>) of all set bits in <paramref name="mask"/> starting
    /// at <paramref name="startBit"/> (modulo 64) and wrapping around.
    /// </summary>
    /// <param name="mask">The 64-bit bitmask.</param>
    /// <param name="startBit">The starting bit offset.</param>
    /// <returns>A stack-only enumerator yielding rotated set bit positions.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static RotatedSetBitEnumerable SetBitsRotated(ulong mask, int startBit) => new(mask, startBit);

    /// <summary>Iterates the flattened zero-based indices (<c>wordIndex * 64 + bitIndex</c>) of all set bits across <paramref name="words"/>.</summary>
    /// <param name="words">The 64-bit word span.</param>
    /// <returns>A stack-only enumerator yielding global set bit indices.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static SpanSetBitEnumerable SetBits(ReadOnlySpan<ulong> words) => new(words);

    /// <summary>
    /// Iterates the flattened zero-based indices (<c>wordIndex * 64 + bitIndex</c>) of all set bits across
    /// <paramref name="words"/> starting from <paramref name="startBitIndex"/> and wrapping modulo <c>words.Length * 64</c>.
    /// </summary>
    /// <param name="words">The 64-bit word span.</param>
    /// <param name="startBitIndex">The starting global bit index.</param>
    /// <returns>A stack-only enumerator yielding global set bit indices in fair round-robin order.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static RotatedSpanSetBitEnumerable SetBitsRotated(ReadOnlySpan<ulong> words, int startBitIndex) =>
        new(words, startBitIndex);

    /// <summary>Stack-only enumerable over set bits in a single 64-bit word.</summary>
    internal readonly ref struct SetBitEnumerable
    {
        private readonly ulong mask;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal SetBitEnumerable(ulong mask) => this.mask = mask;

        /// <summary>Returns the stack-only enumerator.</summary>
        /// <returns>A <see cref="SetBitEnumerator"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public SetBitEnumerator GetEnumerator() => new(this.mask);
    }

    /// <summary>Stack-only enumerator over set bits in a single 64-bit word.</summary>
    internal ref struct SetBitEnumerator
    {
        private ulong remaining;
        private int current;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal SetBitEnumerator(ulong mask)
        {
            this.remaining = mask;
            this.current = -1;
        }

        /// <summary>Gets the current zero-based set bit index.</summary>
        public readonly int Current
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => this.current;
        }

        /// <summary>Advances to the next set bit.</summary>
        /// <returns><see langword="true"/> when another set bit exists; otherwise <see langword="false"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool MoveNext()
        {
            ulong bits = this.remaining;
            if (bits == 0)
            {
                return false;
            }

            this.current = BitOperations.TrailingZeroCount(bits);
            this.remaining = bits & (bits - 1);
            return true;
        }
    }

    /// <summary>Stack-only enumerable over rotated set bits in a single 64-bit word.</summary>
    internal readonly ref struct RotatedSetBitEnumerable
    {
        private readonly ulong rotated;
        private readonly int shift;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal RotatedSetBitEnumerable(ulong mask, int startBit)
        {
            int offset = startBit & 63;
            this.shift = offset;
            this.rotated = BitOperations.RotateRight(mask, offset);
        }

        /// <summary>Returns the stack-only enumerator.</summary>
        /// <returns>A <see cref="RotatedSetBitEnumerator"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RotatedSetBitEnumerator GetEnumerator() => new(this.rotated, this.shift);
    }

    /// <summary>Stack-only enumerator over rotated set bits in a single 64-bit word.</summary>
    internal ref struct RotatedSetBitEnumerator
    {
        private readonly int shift;
        private ulong remaining;
        private int current;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal RotatedSetBitEnumerator(ulong rotated, int shift)
        {
            this.remaining = rotated;
            this.shift = shift;
            this.current = -1;
        }

        /// <summary>Gets the current zero-based set bit index (<c>0..63</c>).</summary>
        public readonly int Current
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => this.current;
        }

        /// <summary>Advances to the next rotated set bit.</summary>
        /// <returns><see langword="true"/> when another set bit exists; otherwise <see langword="false"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool MoveNext()
        {
            ulong bits = this.remaining;
            if (bits == 0)
            {
                return false;
            }

            int bit = BitOperations.TrailingZeroCount(bits);
            this.remaining = bits & (bits - 1);
            this.current = (bit + this.shift) & 63;
            return true;
        }
    }

    /// <summary>Stack-only enumerable over set bits across a span of 64-bit words.</summary>
    internal readonly ref struct SpanSetBitEnumerable
    {
        private readonly ReadOnlySpan<ulong> words;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal SpanSetBitEnumerable(ReadOnlySpan<ulong> words) => this.words = words;

        /// <summary>Returns the stack-only enumerator.</summary>
        /// <returns>A <see cref="SpanSetBitEnumerator"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public SpanSetBitEnumerator GetEnumerator() => new(this.words);
    }

    /// <summary>Stack-only enumerator over set bits across a span of 64-bit words.</summary>
    internal ref struct SpanSetBitEnumerator
    {
        private readonly ReadOnlySpan<ulong> words;
        private int wordIndex;
        private ulong remaining;
        private int current;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal SpanSetBitEnumerator(ReadOnlySpan<ulong> words)
        {
            this.words = words;
            this.wordIndex = -1;
            this.remaining = 0;
            this.current = -1;
        }

        /// <summary>Gets the current flattened zero-based bit index.</summary>
        public readonly int Current
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => this.current;
        }

        /// <summary>Advances to the next set bit across the word span.</summary>
        /// <returns><see langword="true"/> when another set bit exists; otherwise <see langword="false"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool MoveNext()
        {
            while (this.remaining == 0)
            {
                int nextWord = this.wordIndex + 1;
                if ((uint)nextWord >= (uint)this.words.Length)
                {
                    return false;
                }

                this.wordIndex = nextWord;
                this.remaining = this.words[nextWord];
            }

            ulong bits = this.remaining;
            int bit = BitOperations.TrailingZeroCount(bits);
            this.remaining = bits & (bits - 1);
            this.current = (this.wordIndex << 6) + bit;
            return true;
        }
    }

    /// <summary>Stack-only enumerable over rotated set bits across a span of 64-bit words.</summary>
    internal readonly ref struct RotatedSpanSetBitEnumerable
    {
        private readonly ReadOnlySpan<ulong> words;
        private readonly int startBitIndex;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal RotatedSpanSetBitEnumerable(ReadOnlySpan<ulong> words, int startBitIndex)
        {
            this.words = words;
            this.startBitIndex = startBitIndex;
        }

        /// <summary>Returns the stack-only enumerator.</summary>
        /// <returns>A <see cref="RotatedSpanSetBitEnumerator"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RotatedSpanSetBitEnumerator GetEnumerator() => new(this.words, this.startBitIndex);
    }

    /// <summary>Stack-only enumerator over rotated set bits across a span of 64-bit words.</summary>
    internal ref struct RotatedSpanSetBitEnumerator
    {
        private readonly ReadOnlySpan<ulong> words;
        private readonly int startWord;
        private readonly int startBitOffset;
        private int wordsVisited;
        private int activeWord;
        private int activeShift;
        private ulong remaining;
        private int current;

        internal RotatedSpanSetBitEnumerator(ReadOnlySpan<ulong> words, int startBitIndex)
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThan(words.Length, int.MaxValue >> 6, nameof(words));
            this.words = words;
            int totalBits = words.Length << 6;
            int remainder = totalBits > 0 ? startBitIndex % totalBits : 0;
            int normalized = remainder < 0 ? remainder + totalBits : remainder;
            this.startWord = normalized >> 6;
            this.startBitOffset = normalized & 63;
            this.wordsVisited = 0;
            this.activeWord = 0;
            this.activeShift = 0;
            this.remaining = 0;
            this.current = -1;
        }

        /// <summary>Gets the current global zero-based bit index.</summary>
        public readonly int Current
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => this.current;
        }

        /// <summary>Advances to the next set bit in rotated word order.</summary>
        /// <returns><see langword="true"/> when another set bit exists; otherwise <see langword="false"/>.</returns>
        public bool MoveNext()
        {
            if (this.remaining != 0)
            {
                return this.ConsumeCurrentBit();
            }

            int wordCount = this.words.Length;
            while (this.wordsVisited <= wordCount)
            {
                if (!this.LoadNextWordSegment(wordCount))
                {
                    return false;
                }

                if (this.remaining != 0)
                {
                    return this.ConsumeCurrentBit();
                }
            }

            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool ConsumeCurrentBit()
        {
            ulong bits = this.remaining;
            int bit = BitOperations.TrailingZeroCount(bits);
            this.remaining = bits & (bits - 1);
            this.current = (this.activeWord << 6) + ((bit + this.activeShift) & 63);
            return true;
        }

        private bool LoadNextWordSegment(int wordCount)
        {
            if (wordCount == 0 || this.wordsVisited > wordCount)
            {
                return false;
            }

            if (this.wordsVisited == 0)
            {
                this.wordsVisited = 1;
                this.activeWord = this.startWord;
                this.activeShift = this.startBitOffset;
                ulong highMask = this.words[this.startWord] >> this.startBitOffset;
                this.remaining = highMask;
                return true;
            }

            if (this.wordsVisited < wordCount)
            {
                int index = this.startWord + this.wordsVisited;
                if (index >= wordCount)
                {
                    index -= wordCount;
                }

                this.wordsVisited++;
                this.activeWord = index;
                this.activeShift = 0;
                this.remaining = this.words[index];
                return true;
            }

            this.wordsVisited++;
            if (this.startBitOffset == 0)
            {
                return false;
            }

            this.activeWord = this.startWord;
            this.activeShift = 0;
            ulong lowMask = (1UL << this.startBitOffset) - 1UL;
            this.remaining = this.words[this.startWord] & lowMask;
            return true;
        }
    }
}
